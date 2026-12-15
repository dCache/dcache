package org.dcache.pool.movers;

import static com.google.common.base.Strings.padStart;
import static com.google.common.collect.Maps.uniqueIndex;
import static diskCacheV111.util.ThirdPartyTransferFailedCacheException.checkThirdPartyTransferSuccessful;
import static dmg.util.Exceptions.getMessageWithCauses;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.dcache.namespace.FileAttribute.CHECKSUM;
import static org.dcache.util.ByteUnit.GiB;
import static org.dcache.util.ByteUnit.MiB;
import static org.dcache.util.Exceptions.genericCheck;
import static org.dcache.util.Exceptions.messageOrClassName;
import static org.dcache.util.Strings.describeSize;
import static org.dcache.util.Strings.toThreeSigFig;
import static org.dcache.util.TimeUtils.describeDuration;

import diskCacheV111.util.CacheException;
import diskCacheV111.util.ThirdPartyTransferFailedCacheException;
import diskCacheV111.vehicles.IpProtocolInfo;
import diskCacheV111.vehicles.ProtocolInfo;
import diskCacheV111.vehicles.RemoteHttpDataTransferProtocolInfo;
import java.io.IOException;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.nio.channels.Channels;
import java.nio.file.OpenOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import javax.annotation.concurrent.GuardedBy;
import javax.security.auth.Subject;
import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpInetConnection;
import org.apache.http.HttpRequest;
import org.apache.http.HttpResponse;
import org.apache.http.HttpStatus;
import org.apache.http.StatusLine;
import org.apache.http.client.ClientProtocolException;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpDelete;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpHead;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.client.protocol.HttpClientContext;
import org.apache.http.entity.HttpEntityWrapper;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.conn.ConnectionShutdownException;
import org.apache.http.protocol.HttpContext;
import org.apache.http.protocol.HttpCoreContext;
import org.dcache.auth.OpenIdCredentialRefreshable;
import org.dcache.pool.movers.TransferLifeCycle.DataDirection;
import org.dcache.pool.repository.RepositoryChannel;
import org.dcache.util.Checksum;
import org.dcache.util.ChecksumType;
import org.dcache.util.Checksums;
import org.dcache.util.HttpExtHeader;
import org.dcache.vehicles.FileAttributes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static java.util.Objects.requireNonNull;
import java.util.regex.Pattern;

/**
 * This class implements transfers of data between a pool and some remote HTTP server.  Both writing
 * data into dCache and reading from dCache are supported (HTTP GET and PUT respectively).
 * On-transfer checksum calculation is supported.  Support is also included for RFC-3230, which
 * allows the remote server to specify one or more checksums as part of a response to a GET or HEAD
 * request.
 * <p>
 * If the remote server supports RFC-3230 then this is used to discover the remote file's
 * checksum(s).  Using this, dCache will always try to verify the transfer was successful.  dCache
 * will be unable to do this only if the file is sent to a remote server that provides a set of
 * checksums that doesn't overlap with the set of checksums dCache knows for this file.
 * <p>
 * The mover supports a require-checksum-verification flag.
 * <p>
 * When enabled, the integrity of the transferred data must be verified by checking a remote
 * supplied checksum matches one known locally (either calculated as part of the transfer or already
 * know for this file).  If the flag is enabled and verification is impossible (e.g., the remote
 * server supplied no checksums) then the transfer will fail.
 * <p>
 * If require-checksum-verification flag is disabled then a transfer will not fail if the remote
 * server supplies no checksum; however, if checksums are supplied then they are checked against
 * locally known checksums (either calculated as part of the transfer or already known for this
 * file) and a mismatch will fail the transfer.
 * <p>
 * <p>
 * WRITE REQUESTS
 * <p>
 * The pool accepts only a single client-supplied (i.e., from the remote server) checksum value.
 * Therefore if the remote server supplies more than one checksum then one is selected: either
 * matching the pool's on-transfer checksum choice or a hard-coded preference list.
 * <p>
 * If require-checksum-verification is enabled and the remote server supplied no checksum that
 * dCache understands, or the server doesn't support RFC-3230, then the transfer fails.
 * <p>
 * <p>
 * READ REQUESTS
 * <p>
 * When the request is for reading data (an HTTP PUT request) then the mover will copy the file to
 * the remote server and try to verify that the file arrived OK using the HTTP HEAD command.  If the
 * HEAD request fails or the Content-Length value is wrong, or (if the remote server supports
 * RFC-3230) the supplied checksums indicate data corruption then the mover will fail the transfer.
 * <p>
 * If checksum-verification-required is enabled and the remote server does not support RFC-3230 or
 * none of the checksums provided by the remote server were calculated using the same algorithm as a
 * known checksum for this file then the mover will fail the transfer.
 * <p>
 * If checksum-verification-required is disabled then a lack of checksum verification does not fail
 * the transfer.
 * <p>
 * If the PUT request fails, for whatever reason, then the mover will attempt to clear up the
 * transfer by deleting the remote copy via the HTTP DELETE command.  If the cleanup is successful
 * then the error triggering the cleanup is reported.  If the cleanup is unsuccessful then an error
 * is reported containing both the error in removing the remote file and the error that triggered
 * the delete.
 */
public class RemoteHttpDataTransferProtocol implements MoverProtocol,
      ChecksumMover {

    private enum HeaderFlags {
        /**
         * Do not include any Authorization request header.
         */
        NO_AUTHORIZATION_HEADER
    }

    private static final Set<HeaderFlags> REDIRECTED_REQUEST
          = EnumSet.of(HeaderFlags.NO_AUTHORIZATION_HEADER);

    private static final Set<HeaderFlags> INITIAL_REQUEST
          = EnumSet.noneOf(HeaderFlags.class);

    private static final Logger LOGGER =
          LoggerFactory.getLogger(RemoteHttpDataTransferProtocol.class);
    private static final Logger SCITAGS_LOGGER = LoggerFactory.getLogger("org.dcache.scitags");

    /**
     * Maximum time to wait when establishing a connection.
     */
    private static final int CONNECTION_TIMEOUT = (int) TimeUnit.MINUTES.toMillis(1);

    /**
     * Minimum time to wait for next packet from remote server.  This is mostly used to allow for a
     * server that accepts a request but takes a non-trivial amount of time to start its reply.  As
     * we cannot easily create a check for how long the remote server takes to provide the first
     * byte of its response, the socket timeout is used instead.
     */
    private static final int SOCKET_TIMEOUT = (int) TimeUnit.MINUTES.toMillis(1);

    /**
     * Expected maximum delay all post-processing files will experience, in milliseconds.
     */
    private static final long POST_PROCESSING_OFFSET = 60_000;

    /**
     * Expected minimum (effective) internal IO bandwidth of the remote server, in bytes per
     * millisecond.  This is used to estimate how long any file post-processing (like checksum
     * calculation) will take.
     */
    private static final double POST_PROCESSING_BANDWIDTH = MiB.toBytes(10) / 1_000.0;

    /**
     * Number of milliseconds between successive requests.
     */
    private static final long DELAY_BETWEEN_REQUESTS = 5_000;

    /**
     * A guess on how long a GET request might take.
     * <p>
     * Note, we do not know the file size when making a GET request, so the file size here is a
     * guess, based on a likely value.  Therefore, the duration may be insufficient if the remote
     * server is loaded and the file is larger.
     */
    private static final long GET_RETRY_DURATION = maxRetryDuration(GiB.toBytes(2L));
    private static final String GET_RETRY_DURATION_DESCRIPTION = describeDuration(
          GET_RETRY_DURATION, MILLISECONDS);

    /**
     * Maximum number of redirections to follow. Note that, although RFC 2068 section 10.3
     * recommends a maximum of 5, both firefox and webkit currently limit (by default) to 20
     * redirections.
     */
    private static final int MAX_REDIRECTIONS = 20;

    private static final String AUTH_BEARER = "Bearer ";

    private static final String SCITAG_HEADER = "SciTag";

    private static final String WANT_DIGEST_VALUE = Checksums.buildGenericWantDigest(Checksums.RfcType.RFC3230);
    private static final String WANT_REPR_DIGEST_VALUE = Checksums.buildGenericWantDigest(Checksums.RfcType.RFC9530);
    private static final Pattern MATCH_HEXADECIMAL = Pattern.compile("[0-9a-f]+");

    private static final Map<String,ChecksumType> OC_CHECKSUM_TYPE = Map.of(
        "MD5", ChecksumType.MD5_TYPE,
        "SHA1", ChecksumType.SHA1,
        "Adler32", ChecksumType.ADLER32);

    private volatile MoverChannel<RemoteHttpDataTransferProtocolInfo> _channel;
    private Consumer<Checksum> _integrityChecker;

    private final CloseableHttpClient _client;

    @GuardedBy("this")
    private HttpClientContext _context;

    private Long _expectedTransferSize;

    private volatile InetSocketAddress _localEndpoint;
    private volatile InetSocketAddress _remoteEndpoint;
    private final AtomicBoolean _connectionReported = new AtomicBoolean();
    private final TransferLifeCycle _transferLifeCycle;
    private Subject _subject;
    private boolean _startMarkerSent;
    private volatile DataDirection _direction;

    public RemoteHttpDataTransferProtocol(CloseableHttpClient client,
          TransferLifeCycle transferLifeCycle) {
        _client = requireNonNull(client);
        _transferLifeCycle = requireNonNull(transferLifeCycle);
    }

    public void setSubject(Subject subject) {
        _subject = subject;
    }

    private static void checkThat(boolean isOk, String message) throws CacheException {
        genericCheck(isOk, CacheException::new, message);
    }

    @Override
    public void acceptIntegrityChecker(Consumer<Checksum> integrityChecker) {
        _integrityChecker = integrityChecker;
    }

    @Override
    public void runIO(FileAttributes attributes, RepositoryChannel channel,
          ProtocolInfo genericInfo, Set<? extends OpenOption> access)
          throws CacheException, IOException, InterruptedException {
        LOGGER.debug("info={}, attributes={},  access={}", genericInfo,
              attributes, access);
        RemoteHttpDataTransferProtocolInfo info =
              (RemoteHttpDataTransferProtocolInfo) genericInfo;
        _channel = new MoverChannel<>(access, attributes, info, channel);

        channel.optionallyAs(ChecksumChannel.class).ifPresent(c -> {
            info.getDesiredChecksums().forEach(t -> {
                try {
                    c.addType(t);
                } catch (IOException e) {
                    LOGGER.warn("Unable to calculate checksum {}: {}",
                          t, messageOrClassName(e));
                }
            });
        });

        // a pull writes the file: the remote server supplies the data
        _direction = DataDirection.ofWrite(access.contains(StandardOpenOption.WRITE));

        try {
            if (access.contains(StandardOpenOption.WRITE)) {
                receiveFile(info);
            } else {
                checkThat(!info.isVerificationRequired() || attributes.isDefined(CHECKSUM),
                      "checksum verification failed: file has no checksum");
                sendAndCheckFile(info);
            }
        } finally {
            afterTransfer();
        }
    }

    /**
     * This method is guaranteed to be called after all activity related to this transfer has
     * completed.
     */
    protected void afterTransfer() {}

    private synchronized HttpClientContext storeContext(HttpClientContext context) {
        _context = context;
        return context;
    }

    private synchronized HttpClientContext getContext() {
        return _context;
    }

    private Optional<Checksum> decodeContentMd5(HttpResponse response) {
        String headerValue = headerValue(response, "Content-MD5");
        if (headerValue == null) {
            return Optional.empty();
        }

        int statusCode = response.getStatusLine().getStatusCode();
        if (statusCode == HttpStatus.SC_PARTIAL_CONTENT) {
            // Here, we assume that if the remote server replies with 206 then the entity is not
            // the complete file, which would mean that any Content-MD5 header value is not useful.
            return Optional.empty();
        }

        String contentEncoding = headerValue(response, "Content-Encoding");
        if (contentEncoding != null && !contentEncoding.equals("identity")) {
            // The entity is compressed (or otherwise encoded), which means the Content-MD5, if
            // present, describes the encoded version and not the decoded (raw) version.  Therefore,
            // the checksum is not useful for verifying data integrity within dCache.
            return Optional.empty();
        }

        String contentRange = headerValue(response, "Content-Range");
        if (contentRange != null) {
            // Here, we assume that the presence of any "Content-Range" implies a partial response.
            // We could do more: parse the response and check whether the range represents the
            // whole file.
            return Optional.empty();
        }

        if (!MATCH_HEXADECIMAL.matcher(headerValue).matches()) {
            LOGGER.warn("Invalid Content-MD5 header value \"{}\"", headerValue);
            return Optional.empty();
        }
        return Optional.ofNullable(headerValue).map(v -> new Checksum(ChecksumType.MD5_TYPE, v));
    }

    private Optional<Checksum> decodeOcChecksum(HttpResponse response) {
        String headerValue = headerValue(response, "OC-Checksum");
        if (headerValue == null) {
            return Optional.empty();
        }

        int idx = headerValue.indexOf(':');
        if (idx == -1) {
            LOGGER.warn("Remote server responded with a bad OC-Checksum value \"{}\"", headerValue);
            return Optional.empty();
        }

        String typeLabel = headerValue.substring(0, idx);
        ChecksumType type = OC_CHECKSUM_TYPE.get(typeLabel);
        if (type == null) {
            LOGGER.warn("Remote server responded with unknown OC-Checksum algorithm \"{}\"", headerValue);
            return Optional.empty();
        }

        String value = headerValue.substring(idx+1);
        if (!MATCH_HEXADECIMAL.matcher(value).matches()) {
            LOGGER.warn("Invalid OC-Checksum header {} value \"{}\"", typeLabel, value);
            return Optional.empty();
        }

        value = padStart(value, type.getNibbles(), '0');
        Checksum checksum = new Checksum(type, value);
        return Optional.of(checksum);
    }

    private Set<Checksum> checksumsFromResponse(HttpResponse response) {
        Set<Checksum> combined = new HashSet<>();
        String rfc9530 = headerValue(response, HttpExtHeader.REPR_DIGEST);
        if (rfc9530 != null) {
            combined.addAll(Checksums.decodeRfc(rfc9530, Checksums.RfcType.RFC9530));
        }
        String rfc3230 = headerValue(response, HttpExtHeader.DIGEST);
        if (rfc3230 != null) {
            combined.addAll(Checksums.decodeRfc(rfc3230, Checksums.RfcType.RFC3230));
        }
        decodeContentMd5(response).ifPresent(combined::add);
        decodeOcChecksum(response).ifPresent(combined::add);
        return combined;
    }

    private boolean acceptChecksums(HttpResponse response) {
          Set<Checksum> checksums = checksumsFromResponse(response);
          checksums.forEach(_integrityChecker);
          return !checksums.isEmpty();
    }

    private void receiveFile(final RemoteHttpDataTransferProtocolInfo info)
          throws ThirdPartyTransferFailedCacheException {
        boolean haveReceivedChecksum;

        long deadline = System.currentTimeMillis() + GET_RETRY_DURATION;

        HttpClientContext context = storeContext(new HttpClientContext());
        try {
            try (CloseableHttpResponse response = doGet(info, context, deadline)) {
                haveReceivedChecksum = acceptChecksums(response);

                HttpEntity entity = response.getEntity();
                if (entity == null) {
                    throw new ThirdPartyTransferFailedCacheException(
                          "GET response contains no content");
                }

                long length = entity.getContentLength();
                if (length > 0) {
                    _channel.truncate(length);
                }
                if (response.getStatusLine() != null
                      && response.getStatusLine().getStatusCode() < 300 && length > -1) {
                    _expectedTransferSize = length;
                }
                entity.writeTo(Channels.newOutputStream(_channel));
            } catch (SocketTimeoutException e) {
                String message = "socket timeout on GET (received "
                      + describeSize(_channel.getBytesTransferred()) + " of data; "
                      + describeSize(e.bytesTransferred) + " pending)";
                if (e.getMessage() != null) {
                    message += ": " + e.getMessage();
                }
                throw new ThirdPartyTransferFailedCacheException(message, e);
            } catch (IOException e) {
                throw new ThirdPartyTransferFailedCacheException(messageOrClassName(e), e);
            } catch (InterruptedException e) {
                throw new ThirdPartyTransferFailedCacheException("pool is shutting down", e);
            }
        } catch (ThirdPartyTransferFailedCacheException e) {
            List<URI> redirections = context.getRedirectLocations();
            if (redirections != null && !redirections.isEmpty()) {
                StringBuilder message = new StringBuilder(e.getMessage());
                message.append("; redirects ").append(redirections);
                throw new ThirdPartyTransferFailedCacheException(message.toString(), e.getCause());
            } else {
                throw e;
            }
        }

        // Work-around for Dynafed, which only supplies checksum information on
        // HEAD requests.  The HEAD request asks only for an RFC 3230 Digest:
        // servers that support RFC 9530 may answer Want-Repr-Digest alone and
        // ignore Want-Digest (as dCache 12.0 and 12.1 did), and Want-Repr-Digest
        // offers no algorithm that many files have a checksum for (adler32).
        if (!haveReceivedChecksum && info.isVerificationRequired()) {
            HttpHead head = buildHeadRequest(info, deadline);
            head.addHeader(HttpExtHeader.WANT_DIGEST, WANT_DIGEST_VALUE);

            try {
                try (CloseableHttpResponse response = _client.execute(head)) {
                    haveReceivedChecksum = acceptChecksums(response);
                    checkThirdPartyTransferSuccessful(haveReceivedChecksum,
                          "no checksum in HEAD response");
                }
            } catch (IOException e) {
                throw new ThirdPartyTransferFailedCacheException(
                      "HEAD request failed: " + messageOrClassName(e), e);
            }
        }
    }

    private Optional<InetSocketAddress> remoteAddress() {
        HttpContext context = getContext();
        if (context == null) {
            LOGGER.debug("No HttpContext value");
            return Optional.empty();
        }

        Object conn = context.getAttribute(HttpCoreContext.HTTP_CONNECTION);
        if (conn == null) {
            LOGGER.debug("HTTP_CONNECTION is null");
            return Optional.empty();
        }

        if (!(conn instanceof HttpInetConnection)) {
            throw new RuntimeException("HTTP_CONNECTION has unexpected type: "
                  + conn.getClass().getCanonicalName());
        }

        HttpInetConnection inetConn = (HttpInetConnection) conn;
        if (!inetConn.isOpen()) {
            LOGGER.debug("HttpConnection is no longer open");
            return Optional.empty();
        }

        try {
            InetAddress addr = inetConn.getRemoteAddress();
            if (addr == null) {
                LOGGER.debug("HttpInetConnection is not connected.");
                return Optional.empty();
            }

            int port = inetConn.getRemotePort();
            InetSocketAddress sockAddr = new InetSocketAddress(addr, port);
            return Optional.of(sockAddr);
        } catch (ConnectionShutdownException e) {
            LOGGER.warn("HTTP_CONNECTION is unexpectedly unconnected");
            // Perhaps a race condition here?  Hey ho.
            return Optional.empty();
        }
    }

    private Optional<InetSocketAddress> localAddress() {
        HttpContext context = getContext();
        if (context == null) {
            LOGGER.debug("No HttpContext value");
            return Optional.empty();
        }

        Object conn = context.getAttribute(HttpCoreContext.HTTP_CONNECTION);
        if (conn == null) {
            LOGGER.debug("HTTP_CONNECTION is null");
            return Optional.empty();
        }

        if (!(conn instanceof HttpInetConnection)) {
            throw new RuntimeException("HTTP_CONNECTION has unexpected type: "
                    + conn.getClass().getCanonicalName());
        }

        HttpInetConnection inetConn = (HttpInetConnection) conn;
        if (!inetConn.isOpen()) {
            LOGGER.debug("HttpConnection is no longer open");
            return Optional.empty();
        }

        try {
            InetAddress addr = inetConn.getLocalAddress();
            if (addr == null) {
                LOGGER.debug("HttpInetConnection is not connected");
                return Optional.empty();
            }

            int port = inetConn.getLocalPort();
            InetSocketAddress sockAddr = new InetSocketAddress(addr, port);
            return Optional.of(sockAddr);
        } catch (ConnectionShutdownException e) {
            LOGGER.warn("HTTP_CONNECTION has unexpectedly disconnected");
            // Perhaps a race condition here?  Hey ho.
            return Optional.empty();
        }
    }

    private HttpGet buildGetRequest(RemoteHttpDataTransferProtocolInfo info,
          long deadline) {
        HttpGet get = new HttpGet(info.getUri());
        get.addHeader(HttpExtHeader.WANT_DIGEST, WANT_DIGEST_VALUE);
        get.addHeader(HttpExtHeader.WANT_REPR_DIGEST, WANT_REPR_DIGEST_VALUE);
        addHeadersToRequest(info, get, INITIAL_REQUEST);

        int timeLeftBeforeDeadline = (int) (deadline - System.currentTimeMillis());
        int socketTimeout = Math.max(SOCKET_TIMEOUT, timeLeftBeforeDeadline);

        get.setConfig(RequestConfig.custom()
              .setConnectTimeout(CONNECTION_TIMEOUT)
              .setSocketTimeout(socketTimeout)
              .build());
        return get;
    }

    private CloseableHttpResponse doGet(final RemoteHttpDataTransferProtocolInfo info,
          HttpContext context, long deadline) throws IOException,
          ThirdPartyTransferFailedCacheException, InterruptedException {
        HttpGet get = buildGetRequest(info, deadline);
        CloseableHttpResponse response = _client.execute(get, context);

        boolean isSuccessful = false;
        try {
            while (shouldRetry(response) && System.currentTimeMillis() < deadline) {
                Thread.sleep(DELAY_BETWEEN_REQUESTS);

                response.close();
                get = buildGetRequest(info, deadline);
                // Use the same context, so that the endpoints describe this request's
                // connection: the server may have closed the previous one.
                response = _client.execute(get, context);
            }

            onConnected();

            int statusCode = response.getStatusLine().getStatusCode();
            String reason = response.getStatusLine().getReasonPhrase();

            checkThirdPartyTransferSuccessful(!shouldRetry(response),
                  "remote server not ready for GET request after %s: %d %s",
                  GET_RETRY_DURATION_DESCRIPTION, statusCode, reason);

            checkThirdPartyTransferSuccessful(statusCode == HttpStatus.SC_OK,
                  "rejected GET: %d %s", statusCode, reason);

            isSuccessful = true;
        } finally {
            if (!isSuccessful) {
                response.close();
            }
        }

        return response;
    }


    private static boolean shouldRetry(HttpResponse response) {
        // DPM will return 202 for GET or HEAD with Want-Digest if it's still
        // calculating the checksum.
        return response.getStatusLine().getStatusCode() == HttpStatus.SC_ACCEPTED;
    }

    private void sendAndCheckFile(RemoteHttpDataTransferProtocolInfo info)
          throws ThirdPartyTransferFailedCacheException {
        sendFile(info);

        try {
            verifyRemoteFile(info);
        } catch (ThirdPartyTransferFailedCacheException e) {
            deleteRemoteFile(e.getMessage(), info);
            throw new ThirdPartyTransferFailedCacheException("verification " +
                  "failed: " + e.getMessage());
        }
    }

    private void sendFile(RemoteHttpDataTransferProtocolInfo info)
          throws ThirdPartyTransferFailedCacheException {
        URI location = info.getUri();
        List<URI> redirections = null;
        HttpClientContext context = storeContext(new HttpClientContext());

        try {
            for (int redirectionCount = 0; redirectionCount < MAX_REDIRECTIONS;
                  redirectionCount++) {
                HttpPut put = buildPutRequest(info, location,
                      redirectionCount > 0 ? REDIRECTED_REQUEST : INITIAL_REQUEST);

                try (CloseableHttpResponse response = _client.execute(put, context)) {
                    StatusLine status = response.getStatusLine();
                    switch (status.getStatusCode()) {
                        case 200: /* OK (not actually a valid response from PUT) */
                        case 201: /* Created */
                        case 204: /* No Content */
                        case 205: /* Reset Content */
                            return;

                        case 300: /* Multiple Choice */
                        case 301: /* Moved Permanently */
                        case 302: /* Found (REVISIT: should we treat this as an error?) */
                        case 307: /* Temporary Redirect */
                        case 308: /* Permanent Redirect */
                            String locationHeader = response.getFirstHeader("Location").getValue();
                            if (locationHeader == null) {
                                throw new ThirdPartyTransferFailedCacheException(
                                      "missing Location in PUT response "
                                            + status.getStatusCode() + " "
                                            + status.getReasonPhrase());
                            }

                            try {
                                location = URI.create(locationHeader);
                            } catch (IllegalArgumentException e) {
                                throw new ThirdPartyTransferFailedCacheException(
                                      "invalid Location " +
                                            locationHeader + " in PUT response "
                                            + status.getStatusCode() + " "
                                            + status.getReasonPhrase()
                                            + ": " + e.getMessage());
                            }
                            if (redirections == null) {
                                redirections = new ArrayList<>();
                            }
                            redirections.add(location);
                            break;

                        /* Treat all other responses as a failure. */
                        default:
                            throw new ThirdPartyTransferFailedCacheException("rejected PUT: "
                                  + status.getStatusCode() + " " + status.getReasonPhrase());
                    }
                } catch (ConnectException e) {
                    throw new ThirdPartyTransferFailedCacheException("connection failed for PUT: "
                          + messageOrClassName(e), e);
                } catch (ClientProtocolException e) {
                    // Sometimes the real error is wrapped within a ClientProtocolException,
                    // which adds no useful information.  This we skip here.
                    Throwable t = e.getMessage() == null && e.getCause() != null ? e.getCause() : e;
                    StringBuilder message = new StringBuilder("failed to send PUT request: ")
                          .append(getMessageWithCauses(t));
                    if (_channel.getBytesTransferred() != 0) {
                        message.append("; after sending ")
                              .append(describeSize(_channel.getBytesTransferred()));
                        try {
                            String percent = toThreeSigFig(
                                  100 * _channel.getBytesTransferred() / (double) _channel.size(),
                                  1000);
                            message.append(" (").append(percent).append("%)");
                        } catch (IOException io) {
                            LOGGER.warn("failed to discover file size: {}", messageOrClassName(io));
                        }
                    }
                    throw new ThirdPartyTransferFailedCacheException(message.toString(), e);
                } catch (IOException e) {
                    throw new ThirdPartyTransferFailedCacheException(
                          "problem sending data: " + messageOrClassName(e), e);
                }
            }
        } catch (ThirdPartyTransferFailedCacheException e) {
            if (redirections != null) {
                throw new ThirdPartyTransferFailedCacheException(e.getMessage()
                      + "; redirections " + redirections, e.getCause());
            } else {
                throw e;
            }
        }

        throw new ThirdPartyTransferFailedCacheException("exceeded maximum"
              + " number of redirections: " + redirections);
    }

    /**
     * Build a PUT request for this attempt to upload the file.
     *
     * @param info     the information from the door
     * @param location The URL to target
     * @param length   The size of the file
     * @param flags    Options that control the PUT request
     * @return A corresponding PUT request.
     */
    private HttpPut buildPutRequest(RemoteHttpDataTransferProtocolInfo info,
          URI location, Set<HeaderFlags> flags) {
        HttpPut put = new HttpPut(location);
        put.setConfig(RequestConfig.custom()
              .setConnectTimeout(CONNECTION_TIMEOUT)
              .setExpectContinueEnabled(true)
              .setSocketTimeout(0)
              .build());
        addHeadersToRequest(info, put, flags);
        put.setEntity(new HttpEntityWrapper(new RepositoryChannelEntity(_channel)) {
            @Override
            public void writeTo(OutputStream out) throws IOException {
                // The request is only complete once all data is sent, which is too late to
                // learn about the connection.  With expect-continue, the entity is not
                // written to a server that redirects the request.
                onConnected();
                super.writeTo(out);
            }
        });

        long size = put.getEntity().getContentLength();
        if (size != -1) {
            _expectedTransferSize = size;
        }

        // FIXME add SO_KEEPALIVE setting

        return put;
    }

    /**
     * How long to retry a GET or HEAD request for a file with given size.
     *
     * @param fileSize The file's size, in bytes.
     * @return the maximum retry duration, in milliseconds.
     */
    private static long maxRetryDuration(long fileSize) {
        /*
         * We estimate how long any post-processing will take based on a
         * linear model.  The model is:
         *
         *     t_max = alpha + S / beta
         *
         * where t_max is the maximum time post-processing is expected to take,
         * S is the file's size,  alpha is the fixed time that all files require
         * and beta is the effective IO bandwidth within the remote server.
         */
        return POST_PROCESSING_OFFSET + (long) (fileSize / POST_PROCESSING_BANDWIDTH);
    }

    private void verifyRemoteFile(RemoteHttpDataTransferProtocolInfo info)
          throws ThirdPartyTransferFailedCacheException {
        FileAttributes attributes = _channel.getFileAttributes();
        boolean isFirstAttempt = true;

        long t_max = maxRetryDuration(attributes.getSize());
        long deadline = System.currentTimeMillis() + t_max;

        try {
            while (System.currentTimeMillis() < deadline) {
                long sleepFor = Math.min(deadline - System.currentTimeMillis(),
                      DELAY_BETWEEN_REQUESTS);
                if (!isFirstAttempt && sleepFor > 0) {
                    Thread.sleep(sleepFor);
                }
                isFirstAttempt = false;

                HttpClientContext context = storeContext(new HttpClientContext());
                HttpHead head = buildHeadRequest(info, deadline);
                Optional<String> wantDigest = buildWantDigest();
                wantDigest.ifPresent(v -> head.addHeader(HttpExtHeader.WANT_DIGEST, v));

                if (wantDigest.isPresent() && (wantDigest.get().equals("sha-512") || wantDigest.get().equals("sha-256"))) {
                    head.addHeader(HttpExtHeader.WANT_REPR_DIGEST, wantDigest.get());
                }

                try {
                    try (CloseableHttpResponse response = _client.execute(head, context)) {
                        StatusLine status = response.getStatusLine();

                        if (status.getStatusCode() >= 300) {
                            checkThirdPartyTransferSuccessful(!info.isVerificationRequired(),
                                  "rejected HEAD: %d %s", status.getStatusCode(),
                                  status.getReasonPhrase());
                            return;
                        }

                        if (shouldRetry(response)) {
                            continue;
                        }

                        OptionalLong contentLengthHeader = contentLength(response);

                        if (contentLengthHeader.isPresent()) {
                            long contentLength = contentLengthHeader.getAsLong();
                            long fileSize = attributes.getSize();
                            checkThirdPartyTransferSuccessful(contentLength == fileSize,
                                  "HEAD Content-Length (%d) does not match file size (%d)",
                                  contentLength, fileSize);
                        } else {
                            LOGGER.debug("HEAD response did not contain Content-Length");
                        }

                        Set<Checksum> remoteChecksums = checksumsFromResponse(response);
                        checkChecksums(info, remoteChecksums, attributes.getChecksumsIfPresent());
                        return;
                    } catch (IOException e) {
                        throw new ThirdPartyTransferFailedCacheException("failed to " +
                              "connect to server: " + e.toString(), e);
                    }
                } catch (ThirdPartyTransferFailedCacheException e) {
                    List<URI> redirections = context.getRedirectLocations();
                    if (redirections != null && !redirections.isEmpty()) {
                        throw new ThirdPartyTransferFailedCacheException(
                              e.getMessage() + "; redirections " + redirections, e.getCause());
                    } else {
                        throw e;
                    }

                }
            }
        } catch (InterruptedException e) {
            throw new ThirdPartyTransferFailedCacheException("pool is shutting down", e);
        }

        throw new ThirdPartyTransferFailedCacheException("remote server failed " +
              "to provide length after " + describeDuration(GET_RETRY_DURATION, MILLISECONDS));
    }

    private Optional<String> buildWantDigest() {
        Optional<Set<Checksum>> checksums = _channel.getFileAttributes().getChecksumsIfPresent();

        return checksums.map(Checksums::asWantDigest)
              .filter(Optional::isPresent)
              .map(Optional::get);
    }

    private HttpHead buildHeadRequest(RemoteHttpDataTransferProtocolInfo info,
          long deadline) {
        HttpHead head = new HttpHead(info.getUri());

        int timeLeftBeforeDeadline = (int) (deadline - System.currentTimeMillis());
        int socketTimeout = Math.max(SOCKET_TIMEOUT, timeLeftBeforeDeadline);

        head.setConfig(RequestConfig.custom()
              .setConnectTimeout(CONNECTION_TIMEOUT)
              .setSocketTimeout(socketTimeout)

              /* When making a HEAD request, we want to use
               * the 'Content-Length' response header to
               * learn of the file's size.  This only works
               * if the remote server does not compress the
               * content or otherwise encode it.
               */
              .setContentCompressionEnabled(false)
              .build());
        addHeadersToRequest(info, head, INITIAL_REQUEST);
        return head;
    }

    private void checkChecksums(RemoteHttpDataTransferProtocolInfo info,
          Set<Checksum> remoteChecksums, Optional<Set<Checksum>> knownChecksums)
          throws ThirdPartyTransferFailedCacheException {
        Map<ChecksumType, Checksum> checksums = uniqueIndex(remoteChecksums, Checksum::getType);

        boolean verified = false;
        if (knownChecksums.isPresent()) {
            for (Checksum ourChecksum : knownChecksums.get()) {
                ChecksumType type = ourChecksum.getType();

                if (checksums.containsKey(type)) {
                    checkChecksumEqual(ourChecksum, checksums.get(type));
                    verified = true;
                }
            }
        }

        if (info.isVerificationRequired() && !verified) {
            String describe = remoteChecksums.stream()
                    .map(Object::toString)
                    .collect(Collectors.joining(","));
            throw new ThirdPartyTransferFailedCacheException(
                  "no useful checksum in HEAD response: {" + describe + "}");
        }
    }

    private static String headerValue(HttpResponse response, String headerName) {
        Header header = response.getFirstHeader(headerName);
        return header != null ? header.getValue() : null;
    }

    private static OptionalLong contentLength(HttpResponse response)
          throws ThirdPartyTransferFailedCacheException {
        Header header = response.getLastHeader("Content-Length");

        if (header == null) {
            return OptionalLong.empty();
        }

        try {
            return OptionalLong.of(Long.parseLong(header.getValue()));
        } catch (NumberFormatException e) {
            throw new ThirdPartyTransferFailedCacheException(
                  "server sent malformed Content-Length header", e);
        }
    }

    private static void checkChecksumEqual(Checksum expected, Checksum actual)
          throws ThirdPartyTransferFailedCacheException {
        if (expected.getType() != actual.getType()) {
            throw new RuntimeException("internal error: checksum comparison " +
                  "between different types (" + expected.getType() + " != " +
                  actual.getType());
        }

        if (!expected.equals(actual)) {
            throw new ThirdPartyTransferFailedCacheException(expected.getType().getName() + " " +
                  actual.getValue() + " != " + expected.getValue());
        }
    }

    private void deleteRemoteFile(String why, RemoteHttpDataTransferProtocolInfo info)
          throws ThirdPartyTransferFailedCacheException {
        HttpDelete delete = buildDeleteRequest(info);

        try (CloseableHttpResponse response = _client.execute(delete)) {
            StatusLine status = response.getStatusLine();

            if (status.getStatusCode() >= 300) {
                throw new ThirdPartyTransferFailedCacheException("rejected DELETE: "
                      + status.getStatusCode() + " " + status.getReasonPhrase());
            }
        } catch (CacheException e) {
            throw new ThirdPartyTransferFailedCacheException("delete of " +
                  "remote file (triggered by " + why + ") failed: " + e.getMessage());
        } catch (IOException e) {
            throw new ThirdPartyTransferFailedCacheException("delete of " +
                  "remote file (triggered by " + why + ") failed: " + e.toString());
        }
    }

    private HttpDelete buildDeleteRequest(RemoteHttpDataTransferProtocolInfo info) {
        HttpDelete delete = new HttpDelete(info.getUri());
        delete.setConfig(RequestConfig.custom()
              .setConnectTimeout(CONNECTION_TIMEOUT)
              .setSocketTimeout(SOCKET_TIMEOUT)
              .build());
        addHeadersToRequest(info, delete, INITIAL_REQUEST);

        return delete;
    }

    private void addHeadersToRequest(RemoteHttpDataTransferProtocolInfo info,
          HttpRequest request,
          Set<HeaderFlags> flags) {
        boolean dropAuthorizationHeader = flags.contains(HeaderFlags.NO_AUTHORIZATION_HEADER);

        info.getHeaders().forEach(request::addHeader);

        // Propagate the SciTag to the remote party, unless the client already
        // supplied one explicitly via a TransferHeaderSciTag header.
        String transferTag = info.getTransferTag();
        if (transferTag != null && !transferTag.isEmpty()
              && !request.containsHeader(SCITAG_HEADER)) {
            request.addHeader(SCITAG_HEADER, transferTag);
        }

        if (info.hasTokenCredential() && !dropAuthorizationHeader) {
            request.addHeader("Authorization",
                  AUTH_BEARER +
                        new OpenIdCredentialRefreshable(info.getTokenCredential(),
                              _client).getBearerToken());
        }

        if (dropAuthorizationHeader) {
            request.removeHeaders("Authorization");
        }
    }

    @Override
    public long getLastTransferred() {
        MoverChannel<RemoteHttpDataTransferProtocolInfo> channel = _channel;
        return channel == null ? System.currentTimeMillis() : channel.getLastTransferred();
    }

    @Override
    public long getBytesTransferred() {
        MoverChannel<RemoteHttpDataTransferProtocolInfo> channel = _channel;
        return channel == null ? 0 : channel.getBytesTransferred();
    }

    @Override
    public long getTransferTime() {
        MoverChannel<RemoteHttpDataTransferProtocolInfo> channel = _channel;
        return channel == null ? 0 : channel.getTransferTime();
    }

    @Override
    public List<InetSocketAddress> remoteConnections() {
        return remoteAddress().stream().collect(Collectors.toList());
    }

    @Override
    public Long getBytesExpected() {
        return _expectedTransferSize;
    }

    /**
     * Called when the connection that carries the file's data is known: for a download, after
     * the response headers have been received; for an upload, just before the first byte of
     * the file is sent.  The remote server may have redirected the request, and its name may
     * resolve to several addresses, so both endpoints are taken from the connection rather
     * than from the transfer's URL.
     */
    private void onConnected() {
        if (!_connectionReported.compareAndSet(false, true)) {
            // The file is being sent again, on a connection other than the reported one.
            SCITAGS_LOGGER.debug(
                  "scitags event=connection-unreported reason=data-sent-again remote={} local={}",
                  remoteAddress().map(Object::toString).orElse("-"),
                  localAddress().map(Object::toString).orElse("-"));
            return;
        }
        _localEndpoint = localAddress().orElse(null);
        _remoteEndpoint = remoteAddress().orElse(null);
        startFlowMarker();
    }

    @Override
    public boolean isActive() {
        return true;
    }

    private void startFlowMarker() {
        if (_startMarkerSent || _localEndpoint == null || _subject == null) {
            return;
        }

        ProtocolInfo protocolInfo = _channel.getProtocolInfo();
        if (!(protocolInfo instanceof IpProtocolInfo ipInfo)) {
            return;
        }

        InetSocketAddress remoteEndpoint = _remoteEndpoint != null
              ? _remoteEndpoint
              : ipInfo.getSocketAddress();
        if (remoteEndpoint == null) {
            return;
        }

        _transferLifeCycle.onStart(remoteEndpoint, _localEndpoint, _direction,
              protocolInfo, _subject);
        _startMarkerSent = true;
    }

    @Override
    public Optional<InetSocketAddress> getLocalEndpoint() {
        return Optional.ofNullable(_localEndpoint);
    }

    @Override
    public Optional<InetSocketAddress> getRemoteEndpoint() {
        return Optional.ofNullable(_remoteEndpoint);
    }
}
