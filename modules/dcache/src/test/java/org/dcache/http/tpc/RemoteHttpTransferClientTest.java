/* dCache - http://www.dcache.org/
 *
 * Copyright (C) 2025 Deutsches Elektronen-Synchrotron
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package org.dcache.http.tpc;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import diskCacheV111.util.ThirdPartyTransferFailedCacheException;
import diskCacheV111.vehicles.RemoteHttpDataTransferProtocolInfo;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.channels.ClosedByInterruptException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.Adler32;
import org.apache.http.HttpEntity;
import org.apache.http.HttpRequest;
import org.apache.http.HttpRequestInterceptor;
import org.apache.http.client.methods.HttpRequestWrapper;
import org.apache.http.client.methods.HttpUriRequest;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.protocol.HttpRequestExecutor;
import org.dcache.util.Checksum;
import org.dcache.util.ChecksumType;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

public class RemoteHttpTransferClientTest {

    private static final byte[] DATA = "some file content".getBytes(StandardCharsets.UTF_8);

    private static final RemoteHttpTransferClient.Progress NO_PROGRESS =
          new RemoteHttpTransferClient.Progress() {
              @Override
              public long getBytesTransferred() {
                  return 0;
              }

              @Override
              public long getSize() {
                  return DATA.length;
              }
          };

    private HttpServer server;
    private CloseableHttpClient client;
    private final List<String> requests = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger connected = new AtomicInteger();
    private ByteArrayOutputStream uploaded;

    @Before
    public void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.start();
        client = HttpClients.createDefault();
        uploaded = new ByteArrayOutputStream();
    }

    @After
    public void tearDown() throws IOException {
        server.stop(0);
        client.close();
    }

    private static String md5(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(data));
    }

    private static Checksum md5Checksum(byte[] data) throws Exception {
        return new Checksum(ChecksumType.MD5_TYPE, md5(data));
    }

    @FunctionalInterface
    private interface Handler {

        void handle(HttpExchange exchange) throws Exception;
    }

    private void handle(String path, Handler handler) {
        server.createContext(path, exchange -> {
            requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI().getPath());
            try {
                handler.handle(exchange);
            } catch (IOException | RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new RuntimeException(e);
            } finally {
                exchange.close();
            }
        });
    }

    private static void respond(HttpExchange exchange, int status, byte[] body,
          String... headers) throws IOException {
        for (int i = 0; i < headers.length; i += 2) {
            exchange.getResponseHeaders().add(headers[i], headers[i + 1]);
        }
        if (body == null) {
            exchange.sendResponseHeaders(status, -1);
        } else {
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
        }
    }

    private RemoteHttpDataTransferProtocolInfo info(String path, boolean verificationRequired) {
        return new RemoteHttpDataTransferProtocolInfo("RemoteHttpDataTransfer", 1, 1,
              new InetSocketAddress(InetAddress.getLoopbackAddress(),
                    server.getAddress().getPort()),
              "http://127.0.0.1:" + server.getAddress().getPort() + path,
              verificationRequired, ImmutableMap.of(), List.of());
    }

    private RemoteHttpTransferClient clientFor(RemoteHttpDataTransferProtocolInfo info) {
        return new RemoteHttpTransferClient(client, info, connected::incrementAndGet);
    }

    private static HttpEntity entity() {
        return new ByteArrayEntity(DATA);
    }

    @Test
    public void shouldDownloadFileAndReportChecksum() throws Exception {
        handle("/file", e -> respond(e, 200, DATA, "Content-MD5", md5(DATA)));
        List<Checksum> received = new ArrayList<>();
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        List<Long> lengths = new ArrayList<>();
        RemoteHttpTransferClient transfer = clientFor(info("/file", true));

        transfer.get(received::add, entity -> entity.writeTo(body), NO_PROGRESS, lengths::add);

        assertThat(body.toByteArray(), equalTo(DATA));
        assertThat(received, contains(md5Checksum(DATA)));
        assertThat(lengths, contains((long) DATA.length));
        assertEquals(Long.valueOf(DATA.length), transfer.getBytesExpected());
        assertEquals(1, connected.get());
    }

    @Test
    public void shouldFailDownloadWhenRemoteRejectsRequest() throws Exception {
        handle("/missing", e -> respond(e, 404, null));
        RemoteHttpTransferClient transfer = clientFor(info("/missing", false));

        try {
            transfer.get(c -> {
            }, entity -> {
            }, NO_PROGRESS, l -> {
            });
            fail("expected failure");
        } catch (ThirdPartyTransferFailedCacheException e) {
            assertThat(e.getMessage(), containsString("rejected GET: 404"));
        }
    }

    @Test
    public void shouldFailDownloadWhenVerificationRequiredButNoChecksumOffered() throws Exception {
        handle("/file", e -> respond(e, 200, DATA));
        RemoteHttpTransferClient transfer = clientFor(info("/file", true));

        try {
            transfer.get(c -> {
            }, entity -> entity.writeTo(new ByteArrayOutputStream()), NO_PROGRESS, l -> {
            });
            fail("expected failure");
        } catch (ThirdPartyTransferFailedCacheException e) {
            assertThat(e.getMessage(), containsString("no checksum in HEAD response"));
        }
    }

    @Test
    public void shouldUseChecksumFromHeadWhenGetOffersNone() throws Exception {
        handle("/file", e -> {
            if (e.getRequestMethod().equals("HEAD")) {
                respond(e, 200, null, "Content-MD5", md5(DATA));
            } else {
                respond(e, 200, DATA);
            }
        });
        List<Checksum> received = new ArrayList<>();
        RemoteHttpTransferClient transfer = clientFor(info("/file", true));

        transfer.get(received::add, entity -> entity.writeTo(new ByteArrayOutputStream()),
              NO_PROGRESS, l -> {
              });

        assertThat(received, contains(md5Checksum(DATA)));
        assertThat(requests, contains("GET /file", "HEAD /file"));
    }

    /**
     * A server that answers Want-Repr-Digest only and then ignores Want-Digest, as dCache 12.0
     * and 12.1 do, offers no adler32 checksum to a request with both headers.
     */
    @Test
    public void shouldAskOnlyForDigestInHeadWhenGetOffersNone() throws Exception {
        List<String> headWantReprDigest = new ArrayList<>();
        handle("/file", e -> {
            String wantDigest = e.getRequestHeaders().getFirst("Want-Digest");
            String wantReprDigest = e.getRequestHeaders().getFirst("Want-Repr-Digest");
            boolean offerAdler32 = wantReprDigest == null && wantDigest != null
                  && wantDigest.contains("adler32");
            if (e.getRequestMethod().equals("HEAD")) {
                headWantReprDigest.add(String.valueOf(wantReprDigest));
                respond(e, 200, null, offerAdler32
                      ? new String[]{"Digest", "adler32=" + adler32(DATA)} : new String[0]);
            } else {
                respond(e, 200, DATA, offerAdler32
                      ? new String[]{"Digest", "adler32=" + adler32(DATA)} : new String[0]);
            }
        });
        List<Checksum> received = new ArrayList<>();
        RemoteHttpTransferClient transfer = clientFor(info("/file", true));

        transfer.get(received::add, entity -> entity.writeTo(new ByteArrayOutputStream()),
              NO_PROGRESS, l -> {
              });

        assertThat(received, contains(adler32Checksum(DATA)));
        assertThat(requests, contains("GET /file", "HEAD /file"));
        assertThat(headWantReprDigest, contains("null"));
    }

    @Test
    public void shouldAcceptDigestAlongsideReprDigest() throws Exception {
        handle("/file", e -> respond(e, 200, DATA,
              "Repr-Digest", "sha-256=:" + sha256Base64(DATA) + ":",
              "Digest", "adler32=" + adler32(DATA)));
        List<Checksum> received = new ArrayList<>();
        RemoteHttpTransferClient transfer = clientFor(info("/file", true));

        transfer.get(received::add, entity -> entity.writeTo(new ByteArrayOutputStream()),
              NO_PROGRESS, l -> {
              });

        assertThat(received, containsInAnyOrder(adler32Checksum(DATA),
              Checksum.fromBase64Value(ChecksumType.SHA256, sha256Base64(DATA))));
        assertThat(requests, contains("GET /file"));
    }

    @Test
    public void shouldUseDigestWhenReprDigestHasNoKnownAlgorithm() throws Exception {
        handle("/file", e -> respond(e, 200, DATA,
              "Repr-Digest", "unknown-algorithm=:AAAA:",
              "Digest", "adler32=" + adler32(DATA)));
        List<Checksum> received = new ArrayList<>();
        RemoteHttpTransferClient transfer = clientFor(info("/file", true));

        transfer.get(received::add, entity -> entity.writeTo(new ByteArrayOutputStream()),
              NO_PROGRESS, l -> {
              });

        assertThat(received, contains(adler32Checksum(DATA)));
        assertThat(requests, contains("GET /file"));
    }

    private static String adler32(byte[] data) {
        Adler32 adler = new Adler32();
        adler.update(data);
        return String.format("%08x", adler.getValue());
    }

    private static Checksum adler32Checksum(byte[] data) {
        return new Checksum(ChecksumType.ADLER32, adler32(data));
    }

    private static String sha256Base64(byte[] data) throws Exception {
        return Base64.getEncoder().encodeToString(
              MessageDigest.getInstance("SHA-256").digest(data));
    }

    @Test
    public void shouldUploadAndVerifyFile() throws Exception {
        handle("/file", e -> {
            switch (e.getRequestMethod()) {
                case "PUT":
                    e.getRequestBody().transferTo(uploaded);
                    respond(e, 201, null);
                    break;
                case "HEAD":
                    respond(e, 200, null, "Content-Length", String.valueOf(DATA.length),
                          "Content-MD5", md5(DATA));
                    break;
                default:
                    respond(e, 405, null);
            }
        });
        RemoteHttpTransferClient transfer = clientFor(info("/file", true));

        transfer.putAndVerify(RemoteHttpTransferClientTest::entity, NO_PROGRESS, DATA.length,
              Optional.of(Set.of(md5Checksum(DATA))));

        assertThat(uploaded.toByteArray(), equalTo(DATA));
        assertThat(requests, contains("PUT /file", "HEAD /file"));
    }

    @Test
    public void shouldFollowRedirectOnUpload() throws Exception {
        handle("/file", e -> respond(e, 307, null, "Location",
              "http://127.0.0.1:" + server.getAddress().getPort() + "/target"));
        handle("/target", e -> {
            switch (e.getRequestMethod()) {
                case "PUT":
                    e.getRequestBody().transferTo(uploaded);
                    respond(e, 201, null);
                    break;
                default:
                    respond(e, 200, null, "Content-Length", String.valueOf(DATA.length));
            }
        });
        RemoteHttpTransferClient transfer = clientFor(info("/file", false));

        transfer.putAndVerify(RemoteHttpTransferClientTest::entity, NO_PROGRESS, DATA.length,
              Optional.empty());

        assertThat(uploaded.toByteArray(), equalTo(DATA));
        assertThat(requests.get(0), equalTo("PUT /file"));
        assertThat(requests.get(1), equalTo("PUT /target"));
    }

    @Test
    public void shouldReportConnectionBeforeSendingUpload() throws Exception {
        List<Optional<InetSocketAddress>> reported = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger reportedWhenBodyReceived = new AtomicInteger(-1);
        handle("/file", e -> {
            if (e.getRequestMethod().equals("PUT")) {
                e.getRequestBody().transferTo(uploaded);
                reportedWhenBodyReceived.set(reported.size());
                respond(e, 201, null);
            } else {
                respond(e, 200, null, "Content-Length", String.valueOf(DATA.length));
            }
        });
        AtomicReference<RemoteHttpTransferClient> transfer = new AtomicReference<>();
        transfer.set(new RemoteHttpTransferClient(client, info("/file", false),
              () -> reported.add(transfer.get().remoteAddress())));

        transfer.get().putAndVerify(RemoteHttpTransferClientTest::entity, NO_PROGRESS,
              DATA.length, Optional.empty());

        assertThat(uploaded.toByteArray(), equalTo(DATA));
        assertEquals("connection must be reported before the upload completes",
              1, reportedWhenBodyReceived.get());
        assertThat(reported.get(0).map(InetSocketAddress::getPort),
              equalTo(Optional.of(server.getAddress().getPort())));
    }

    @Test
    public void shouldReportOnlyDataConnectionWhenUploadIsRedirected() throws Exception {
        handle("/target", e -> {
            if (e.getRequestMethod().equals("PUT")) {
                e.getRequestBody().transferTo(uploaded);
                respond(e, 201, null);
            } else {
                respond(e, 200, null, "Content-Length", String.valueOf(DATA.length));
            }
        });
        String target = "http://127.0.0.1:" + server.getAddress().getPort() + "/target";

        // Like a dCache door: answers the request headers with a redirect, without sending
        // "100 Continue", so the client never sends it any data.
        try (ServerSocket door = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
            Thread doorThread = new Thread(() -> redirectAllRequests(door, target));
            doorThread.setDaemon(true);
            doorThread.start();

            List<Optional<InetSocketAddress>> reported =
                  Collections.synchronizedList(new ArrayList<>());
            AtomicReference<RemoteHttpTransferClient> transfer = new AtomicReference<>();
            RemoteHttpDataTransferProtocolInfo info = new RemoteHttpDataTransferProtocolInfo(
                  "RemoteHttpDataTransfer", 1, 1,
                  new InetSocketAddress(InetAddress.getLoopbackAddress(), door.getLocalPort()),
                  "http://127.0.0.1:" + door.getLocalPort() + "/file",
                  false, ImmutableMap.of(), List.of());
            transfer.set(new RemoteHttpTransferClient(client, info,
                  () -> reported.add(transfer.get().remoteAddress())));

            transfer.get().putAndVerify(RemoteHttpTransferClientTest::entity, NO_PROGRESS,
                  DATA.length, Optional.empty());

            assertThat(uploaded.toByteArray(), equalTo(DATA));
            assertThat(reported.stream()
                        .map(a -> a.map(InetSocketAddress::getPort)).toList(),
                  contains(Optional.of(server.getAddress().getPort())));
        }
    }

    @Test
    public void shouldReportConnectionOfRetriedDownload() throws Exception {
        // Like DPM while it calculates the checksum: "202 Accepted" until the file is ready.
        // The first connection is closed, so the data arrives on another one.
        List<Integer> clientPorts = Collections.synchronizedList(new ArrayList<>());
        handle("/file", e -> {
            clientPorts.add(e.getRemoteAddress().getPort());
            if (clientPorts.size() == 1) {
                respond(e, 202, null, "Connection", "close");
            } else {
                respond(e, 200, DATA);
            }
        });
        List<Optional<InetSocketAddress>> reported = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<RemoteHttpTransferClient> transfer = new AtomicReference<>();
        transfer.set(new RemoteHttpTransferClient(client, info("/file", false),
              () -> reported.add(transfer.get().localAddress())));
        ByteArrayOutputStream body = new ByteArrayOutputStream();

        transfer.get().get(c -> {}, entity -> entity.writeTo(body), NO_PROGRESS, l -> {});

        assertThat(body.toByteArray(), equalTo(DATA));
        assertEquals(2, clientPorts.size());
        Assume.assumeTrue("the retry used a new connection",
              !clientPorts.get(0).equals(clientPorts.get(1)));
        assertThat("only the connection that carries the data is reported",
              reported.stream().map(a -> a.map(InetSocketAddress::getPort)).toList(),
              contains(Optional.of(clientPorts.get(1))));
    }

    @Test
    public void shouldReportConnectionOnlyOnceWhenUploadIsSentAgain() throws Exception {
        handle("/target", e -> {
            if (e.getRequestMethod().equals("PUT")) {
                e.getRequestBody().transferTo(uploaded);
                respond(e, 201, null);
            } else {
                respond(e, 200, null, "Content-Length", String.valueOf(DATA.length));
            }
        });
        String target = "http://127.0.0.1:" + server.getAddress().getPort() + "/target";

        // A server that does not answer "Expect: 100-continue": the client gives up waiting and
        // sends the file, and only then learns that it has to send it somewhere else.
        try (ServerSocket slowDoor = new ServerSocket(0, 5, InetAddress.getLoopbackAddress());
              CloseableHttpClient impatientClient = HttpClients.custom()
                    .setRequestExecutor(new HttpRequestExecutor(50)).build()) {
            Thread doorThread = new Thread(() -> redirectAfterReceivingBody(slowDoor, target));
            doorThread.setDaemon(true);
            doorThread.start();

            List<Optional<InetSocketAddress>> reported =
                  Collections.synchronizedList(new ArrayList<>());
            AtomicInteger sent = new AtomicInteger();
            AtomicReference<RemoteHttpTransferClient> transfer = new AtomicReference<>();
            RemoteHttpDataTransferProtocolInfo info = new RemoteHttpDataTransferProtocolInfo(
                  "RemoteHttpDataTransfer", 1, 1,
                  new InetSocketAddress(InetAddress.getLoopbackAddress(),
                        slowDoor.getLocalPort()),
                  "http://127.0.0.1:" + slowDoor.getLocalPort() + "/file",
                  false, ImmutableMap.of(), List.of());
            transfer.set(new RemoteHttpTransferClient(impatientClient, info,
                  () -> reported.add(transfer.get().remoteAddress())));

            Logger scitagsLogger = (Logger) LoggerFactory.getLogger("org.dcache.scitags");
            Level previousLevel = scitagsLogger.getLevel();
            ListAppender<ILoggingEvent> log = new ListAppender<>();
            log.start();
            scitagsLogger.addAppender(log);
            scitagsLogger.setLevel(Level.DEBUG);
            try {
                transfer.get().putAndVerify(() -> new ByteArrayEntity(DATA) {
                    @Override
                    public void writeTo(OutputStream out) throws IOException {
                        sent.incrementAndGet();
                        super.writeTo(out);
                    }
                }, NO_PROGRESS, DATA.length, Optional.empty());
            } finally {
                scitagsLogger.detachAppender(log);
                scitagsLogger.setLevel(previousLevel);
            }

            assertThat(uploaded.toByteArray(), equalTo(DATA));
            assertEquals("the file is sent to both servers", 2, sent.get());
            assertThat("the connection is reported once, when data is first sent",
                  reported.stream().map(a -> a.map(InetSocketAddress::getPort)).toList(),
                  contains(Optional.of(slowDoor.getLocalPort())));
            assertThat("the second connection is logged",
                  log.list.stream().map(ILoggingEvent::getFormattedMessage)
                        .filter(m -> m.contains("event=connection-unreported")).toList(),
                  contains(containsString("reason=data-sent-again remote=/127.0.0.1:"
                        + server.getAddress().getPort() + " ")));
        }
    }

    private static void redirectAfterReceivingBody(ServerSocket door, String location) {
        while (!door.isClosed()) {
            try (Socket socket = door.accept()) {
                InputStream in = socket.getInputStream();
                StringBuilder headers = new StringBuilder();
                int c;
                while (!headers.toString().endsWith("\r\n\r\n") && (c = in.read()) != -1) {
                    headers.append((char) c);
                }
                if (headers.toString().startsWith("PUT ")) {
                    // no "100 Continue": wait until the client sends the file anyway
                    in.readNBytes(DATA.length);
                }
                OutputStream out = socket.getOutputStream();
                out.write(("HTTP/1.1 307 Temporary Redirect\r\nLocation: " + location
                      + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                      .getBytes(StandardCharsets.US_ASCII));
                out.flush();
            } catch (IOException e) {
                // the test closed the socket, or the client went away
            }
        }
    }

    private static void redirectAllRequests(ServerSocket door, String location) {
        while (!door.isClosed()) {
            try (Socket socket = door.accept()) {
                BufferedReader in = new BufferedReader(new InputStreamReader(
                      socket.getInputStream(), StandardCharsets.US_ASCII));
                String line;
                while ((line = in.readLine()) != null && !line.isEmpty()) {
                    // skip the request line and headers
                }
                OutputStream out = socket.getOutputStream();
                out.write(("HTTP/1.1 307 Temporary Redirect\r\nLocation: " + location
                      + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                      .getBytes(StandardCharsets.US_ASCII));
                out.flush();
            } catch (IOException e) {
                // the test closed the socket, or the client went away
            }
        }
    }

    @Test
    public void shouldDeleteRemoteFileWhenChecksumMismatches() throws Exception {
        handle("/file", e -> {
            switch (e.getRequestMethod()) {
                case "PUT":
                    e.getRequestBody().transferTo(uploaded);
                    respond(e, 201, null);
                    break;
                case "HEAD":
                    respond(e, 200, null, "Content-Length", String.valueOf(DATA.length),
                          "Content-MD5", md5("other".getBytes(StandardCharsets.UTF_8)));
                    break;
                case "DELETE":
                    respond(e, 204, null);
                    break;
                default:
                    respond(e, 405, null);
            }
        });
        RemoteHttpTransferClient transfer = clientFor(info("/file", true));

        try {
            transfer.putAndVerify(RemoteHttpTransferClientTest::entity, NO_PROGRESS,
                  DATA.length, Optional.of(Set.of(md5Checksum(DATA))));
            fail("expected failure");
        } catch (ThirdPartyTransferFailedCacheException e) {
            assertThat(e.getMessage(), containsString("verification failed"));
        }

        assertThat(requests, contains("PUT /file", "HEAD /file", "DELETE /file"));
    }

    @Test
    public void shouldKnowConnectionWhileSendingUpload() throws Exception {
        handle("/file", e -> {
            e.getRequestBody().transferTo(uploaded);
            respond(e, 201, null);
        });
        RemoteHttpTransferClient transfer = clientFor(info("/file", false));
        List<Optional<InetSocketAddress>> seen = new ArrayList<>();

        transfer.putAndVerify(() -> new ByteArrayEntity(DATA) {
            @Override
            public void writeTo(OutputStream out) throws IOException {
                seen.add(transfer.remoteAddress());
                seen.add(transfer.localAddress());
                super.writeTo(out);
            }
        }, NO_PROGRESS, DATA.length, Optional.empty());

        assertThat(seen.size(), equalTo(2));
        assertThat(seen.get(0).map(InetSocketAddress::getPort),
              equalTo(Optional.of(server.getAddress().getPort())));
        assertThat(seen.get(1).isPresent(), equalTo(true));
    }

    @Test
    public void shouldFailUploadWhenRemoteRejectsPut() throws Exception {
        handle("/file", e -> {
            e.getRequestBody().transferTo(uploaded);
            respond(e, 403, null);
        });
        RemoteHttpTransferClient transfer = clientFor(info("/file", false));

        try {
            transfer.putAndVerify(RemoteHttpTransferClientTest::entity, NO_PROGRESS,
                  DATA.length, Optional.empty());
            fail("expected failure");
        } catch (ThirdPartyTransferFailedCacheException e) {
            assertThat(e.getMessage(), containsString("rejected PUT: 403"));
        }

        assertThat(requests, contains("PUT /file"));
    }

    @Test
    public void shouldNotMakeRequestsAfterAbort() throws Exception {
        handle("/file", e -> respond(e, 200, DATA));
        RemoteHttpTransferClient transfer = clientFor(info("/file", false));

        transfer.abort();

        try {
            transfer.get(c -> {
            }, entity -> {
            }, NO_PROGRESS, l -> {
            });
            fail("expected failure");
        } catch (ThirdPartyTransferFailedCacheException e) {
            assertThat(e.getMessage(), containsString("cancelled"));
        }
        assertThat(requests, empty());
    }

    @Test
    public void shouldInterruptDownloadInProgressWhenAborted() throws Exception {
        CountDownLatch bodyStarted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        handle("/slow", e -> {
            e.sendResponseHeaders(200, 1_000_000);
            e.getResponseBody().write(DATA);
            e.getResponseBody().flush();
            bodyStarted.countDown();
            release.await(30, TimeUnit.SECONDS);
        });
        RemoteHttpTransferClient transfer = clientFor(info("/slow", false));
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread download = new Thread(() -> {
            try {
                transfer.get(c -> {
                }, entity -> entity.writeTo(new ByteArrayOutputStream()), NO_PROGRESS, l -> {
                });
            } catch (Throwable t) {
                failure.set(t);
            }
        });
        download.start();
        assertThat(bodyStarted.await(10, TimeUnit.SECONDS), equalTo(true));

        transfer.abort();
        download.join(10_000);
        release.countDown();

        assertThat(download.isAlive(), equalTo(false));
        assertThat(failure.get() instanceof ThirdPartyTransferFailedCacheException,
              equalTo(true));
    }

    /**
     * A client that records the requests it executes, so that tests can see whether a request was
     * aborted.
     */
    private CloseableHttpClient clientRecording(List<HttpRequest> executed) {
        return HttpClients.custom()
              .addInterceptorFirst((HttpRequestInterceptor) (request, context) ->
                    executed.add(((HttpRequestWrapper) request).getOriginal()))
              .build();
    }

    private void sendPartOfLargeBody(CountDownLatch release) {
        handle("/large", e -> {
            e.sendResponseHeaders(200, 1_000_000);
            e.getResponseBody().write(DATA);
            e.getResponseBody().flush();
            release.await(30, TimeUnit.SECONDS);
        });
    }

    @Test
    public void shouldAbortRequestWhenReceiverFails() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        sendPartOfLargeBody(release);
        List<HttpRequest> executed = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger received = new AtomicInteger();

        try (CloseableHttpClient recording = clientRecording(executed)) {
            RemoteHttpTransferClient transfer = new RemoteHttpTransferClient(recording,
                  info("/large", false), connected::incrementAndGet);
            try {
                transfer.get(c -> {
                }, entity -> {
                    // Like a mover whose write fails because it was cancelled.
                    received.set(entity.getContent().read(new byte[DATA.length]));
                    throw new ClosedByInterruptException();
                }, NO_PROGRESS, l -> {
                });
                fail("expected failure");
            } catch (ThirdPartyTransferFailedCacheException e) {
                assertThat(e.getCause(), instanceOf(ClosedByInterruptException.class));
            } finally {
                release.countDown();
            }
        }

        assertThat(received.get(), greaterThan(0));
        assertThat(executed.size(), equalTo(1));
        assertThat(((HttpUriRequest) executed.get(0)).isAborted(), equalTo(true));
    }

    @Test
    public void shouldAbortRequestWhenReceiverIsInterrupted() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        sendPartOfLargeBody(release);
        List<HttpRequest> executed = Collections.synchronizedList(new ArrayList<>());

        try (CloseableHttpClient recording = clientRecording(executed)) {
            RemoteHttpTransferClient transfer = new RemoteHttpTransferClient(recording,
                  info("/large", false), connected::incrementAndGet);
            try {
                transfer.get(c -> {
                }, entity -> {
                    throw new InterruptedException();
                }, NO_PROGRESS, l -> {
                });
                fail("expected failure");
            } catch (ThirdPartyTransferFailedCacheException e) {
                assertThat(e.getMessage(), containsString("shutting down"));
            } finally {
                release.countDown();
            }
        }

        assertThat(executed.size(), equalTo(1));
        assertThat(((HttpUriRequest) executed.get(0)).isAborted(), equalTo(true));
    }

    @Test
    public void shouldNotAbortRequestWhenBodyIsReceived() throws Exception {
        handle("/file", e -> respond(e, 200, DATA));
        List<HttpRequest> executed = Collections.synchronizedList(new ArrayList<>());
        ByteArrayOutputStream body = new ByteArrayOutputStream();

        try (CloseableHttpClient recording = clientRecording(executed)) {
            RemoteHttpTransferClient transfer = new RemoteHttpTransferClient(recording,
                  info("/file", false), connected::incrementAndGet);
            transfer.get(c -> {
            }, entity -> entity.getContent().transferTo(body), NO_PROGRESS, l -> {
            });
        }

        assertThat(body.toByteArray(), equalTo(DATA));
        assertThat(executed.size(), equalTo(1));
        assertThat(((HttpUriRequest) executed.get(0)).isAborted(), equalTo(false));
    }

    @Test
    public void shouldConnectFromConfiguredLocalAddress() throws Exception {
        InetAddress source = InetAddress.getByName("127.0.0.2");
        try (java.net.ServerSocket probe = new java.net.ServerSocket(0, 1, source)) {
            // 127.0.0.2 is bindable on this host
        } catch (IOException e) {
            Assume.assumeNoException(e);
        }
        AtomicReference<InetAddress> seen = new AtomicReference<>();
        handle("/file", e -> {
            seen.set(e.getRemoteAddress().getAddress());
            respond(e, 200, DATA);
        });
        RemoteHttpTransferClient transfer = clientFor(info("/file", false));
        transfer.setLocalAddress(source);

        transfer.get(c -> {
        }, entity -> entity.writeTo(new ByteArrayOutputStream()), NO_PROGRESS, l -> {
        });

        assertThat(seen.get(), equalTo(source));
    }

    @Test
    public void shouldNotReportEndpointsBeforeAnyRequest() {
        RemoteHttpTransferClient transfer = clientFor(info("/file", false));

        assertThat(transfer.localAddress().isPresent(), equalTo(false));
        assertThat(transfer.remoteAddress().isPresent(), equalTo(false));
        assertThat(requests, empty());
    }
}
