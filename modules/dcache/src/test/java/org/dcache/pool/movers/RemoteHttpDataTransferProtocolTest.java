/* dCache - http://www.dcache.org/
 *
 * Copyright (C) 2026 Deutsches Elektronen-Synchrotron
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
package org.dcache.pool.movers;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;

import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import diskCacheV111.util.CacheException;
import diskCacheV111.vehicles.RemoteHttpDataTransferProtocolInfo;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.zip.Adler32;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.dcache.pool.repository.FileRepositoryChannel;
import org.dcache.util.Checksum;
import org.dcache.util.ChecksumType;
import org.dcache.vehicles.FileAttributes;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Checksum handling of HTTP-TPC pulls: the GET response and the HEAD fallback.
 */
public class RemoteHttpDataTransferProtocolTest {

    private static final byte[] DATA = "some file content".getBytes(StandardCharsets.UTF_8);

    private HttpServer server;
    private CloseableHttpClient client;
    private Path file;
    private final List<String> requests = Collections.synchronizedList(new ArrayList<>());
    private final List<Checksum> received = Collections.synchronizedList(new ArrayList<>());

    @FunctionalInterface
    private interface Handler {

        void handle(HttpExchange exchange) throws IOException;
    }

    @Before
    public void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.start();
        client = HttpClients.createDefault();
        file = Files.createTempFile("http-tpc", ".data");
    }

    @After
    public void tearDown() throws IOException {
        server.stop(0);
        client.close();
        Files.deleteIfExists(file);
    }

    private void handle(Handler handler) {
        server.createContext("/file", exchange -> {
            requests.add(exchange.getRequestMethod());
            try {
                handler.handle(exchange);
            } finally {
                exchange.close();
            }
        });
    }

    private static void respond(HttpExchange exchange, String... headers) throws IOException {
        for (int i = 0; i < headers.length; i += 2) {
            exchange.getResponseHeaders().add(headers[i], headers[i + 1]);
        }
        if (exchange.getRequestMethod().equals("HEAD")) {
            exchange.getResponseHeaders().add("Content-Length", String.valueOf(DATA.length));
            exchange.sendResponseHeaders(200, -1);
        } else {
            exchange.sendResponseHeaders(200, DATA.length);
            exchange.getResponseBody().write(DATA);
        }
    }

    private void pull(boolean verificationRequired) throws Exception {
        RemoteHttpDataTransferProtocolInfo info = new RemoteHttpDataTransferProtocolInfo(
              "RemoteHttpDataTransfer", 1, 1,
              new InetSocketAddress(InetAddress.getLoopbackAddress(),
                    server.getAddress().getPort()),
              "http://127.0.0.1:" + server.getAddress().getPort() + "/file",
              verificationRequired, ImmutableMap.of(), List.of());
        RemoteHttpDataTransferProtocol mover = new RemoteHttpDataTransferProtocol(client,
              mock(TransferLifeCycle.class));
        mover.acceptIntegrityChecker(received::add);
        try (var channel = new FileRepositoryChannel(file,
              Set.of(StandardOpenOption.READ, StandardOpenOption.WRITE))) {
            mover.runIO(FileAttributes.of().build(), channel, info,
                  Set.of(StandardOpenOption.WRITE));
        }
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
    public void shouldFailWhenVerificationRequiredAndNoChecksumOffered() throws Exception {
        handle(e -> respond(e));

        CacheException e = assertThrows(CacheException.class, () -> pull(true));

        assertThat(e.getMessage(), containsString("no checksum in HEAD response"));
        assertThat(requests, contains("GET", "HEAD"));
    }

    @Test
    public void shouldAcceptMissingChecksumWhenVerificationNotRequired() throws Exception {
        handle(e -> respond(e));

        pull(false);

        assertThat(requests, contains("GET"));
        assertThat(Files.readAllBytes(file), equalTo(DATA));
    }

    @Test
    public void shouldUseChecksumFromHeadWhenGetOffersNone() throws Exception {
        handle(e -> {
            if (e.getRequestMethod().equals("HEAD")) {
                respond(e, "Digest", "adler32=" + adler32(DATA));
            } else {
                respond(e);
            }
        });

        pull(true);

        assertThat(received, contains(adler32Checksum(DATA)));
        assertThat(requests, contains("GET", "HEAD"));
    }

    /**
     * A server that answers Want-Repr-Digest only and then ignores Want-Digest, as dCache 12.0
     * and 12.1 did, offers no adler32 checksum to a request with both headers.
     */
    @Test
    public void shouldAskOnlyForDigestInHeadWhenGetOffersNone() throws Exception {
        handle(e -> {
            String wantDigest = e.getRequestHeaders().getFirst("Want-Digest");
            String wantReprDigest = e.getRequestHeaders().getFirst("Want-Repr-Digest");
            if (wantReprDigest == null && wantDigest != null && wantDigest.contains("adler32")) {
                respond(e, "Digest", "adler32=" + adler32(DATA));
            } else {
                respond(e);
            }
        });

        pull(true);

        assertThat(received, contains(adler32Checksum(DATA)));
        assertThat(requests, contains("GET", "HEAD"));
    }

    @Test
    public void shouldAcceptDigestAlongsideReprDigest() throws Exception {
        String sha256 = sha256Base64(DATA);
        handle(e -> respond(e, "Repr-Digest", "sha-256=:" + sha256 + ":",
              "Digest", "adler32=" + adler32(DATA)));

        pull(true);

        assertThat(received, containsInAnyOrder(adler32Checksum(DATA),
              Checksum.fromBase64Value(ChecksumType.SHA256, sha256)));
        assertThat(requests, contains("GET"));
    }

    @Test
    public void shouldUseDigestWhenReprDigestHasNoKnownAlgorithm() throws Exception {
        handle(e -> respond(e, "Repr-Digest", "unknown-algorithm=:AAAA:",
              "Digest", "adler32=" + adler32(DATA)));

        pull(true);

        assertThat(received, contains(adler32Checksum(DATA)));
        assertThat(requests, contains("GET"));
    }
}
