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
package org.dcache.http.tpc;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import org.apache.http.HttpHost;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.config.RegistryBuilder;
import org.apache.http.conn.DnsResolver;
import org.apache.http.conn.HttpHostConnectException;
import org.apache.http.conn.socket.ConnectionSocketFactory;
import org.apache.http.conn.socket.PlainConnectionSocketFactory;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.apache.http.protocol.BasicHttpContext;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class SameFamilySocketFactoryTest {

    private static final String HOST = "dual-stack.example.org";

    private InetAddress ipv4;
    private InetAddress ipv6;
    private HttpServer server;
    private int port;

    @Before
    public void setUp() throws IOException {
        ipv4 = InetAddress.getByName("127.0.0.1");
        ipv6 = InetAddress.getByName("::1");
        assumeTrue("IPv6 loopback is not available", canBind(ipv6));

        // The wildcard address accepts connections over both IPv4 and IPv6.
        server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("::"), 0), 0);
        server.createContext("/", exchange -> {
            byte[] body = exchange.getRemoteAddress().getAddress().getHostAddress()
                  .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        port = server.getAddress().getPort();
    }

    @After
    public void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    public void shouldRefuseToConnectAcrossFamilies() throws IOException {
        ConnectionSocketFactory factory = SameFamilySocketFactory.plain(
              PlainConnectionSocketFactory.getSocketFactory());
        Socket socket = factory.createSocket(new BasicHttpContext());

        ConnectException e = assertThrows(ConnectException.class,
              () -> factory.connectSocket(1000, socket, new HttpHost(HOST, port),
                    new InetSocketAddress(ipv6, port), new InetSocketAddress(ipv4, 0),
                    new BasicHttpContext()));

        assertThat(e.getMessage(), containsString("from IPv4 address 127.0.0.1"));
        assertThat(e.getMessage(), containsString("to IPv6 address 0:0:0:0:0:0:0:1"));
        assertTrue(socket.isClosed());
    }

    @Test
    public void shouldConnectWithinFamily() throws IOException {
        ConnectionSocketFactory factory = SameFamilySocketFactory.plain(
              PlainConnectionSocketFactory.getSocketFactory());

        try (Socket socket = factory.connectSocket(1000, factory.createSocket(null),
              new HttpHost(HOST, port), new InetSocketAddress(ipv4, port),
              new InetSocketAddress(ipv4, 0), new BasicHttpContext())) {
            assertTrue(socket.isConnected());
        }
    }

    @Test
    public void shouldConnectToAnyFamilyWhenNotBound() throws IOException {
        ConnectionSocketFactory factory = SameFamilySocketFactory.plain(
              PlainConnectionSocketFactory.getSocketFactory());

        try (Socket socket = factory.connectSocket(1000, factory.createSocket(null),
              new HttpHost(HOST, port), new InetSocketAddress(ipv6, port), null,
              new BasicHttpContext())) {
            assertTrue(socket.isConnected());
        }
    }

    @Test
    public void shouldFallBackToAddressOfBoundFamily() throws IOException {
        try (CloseableHttpClient client = client(true, ipv6, ipv4)) {
            assertEquals("127.0.0.1", get(client, ipv4));
        }
    }

    @Test
    public void shouldFallBackToIpv6AddressWhenBoundToIpv6() throws IOException {
        try (CloseableHttpClient client = client(true, ipv4, ipv6)) {
            assertEquals("0:0:0:0:0:0:0:1", get(client, ipv6));
        }
    }

    @Test
    public void shouldFailWhenNoAddressOfBoundFamily() throws IOException {
        try (CloseableHttpClient client = client(true, ipv6)) {
            HttpHostConnectException e = assertThrows(HttpHostConnectException.class,
                  () -> get(client, ipv4));
            assertThat(e.getMessage(), containsString("from IPv4 address 127.0.0.1"));
        }
    }

    /**
     * Documents the problem this factory solves: without it, the first address in the other
     * family ends the attempt with a SocketException, and the next address is never tried.
     */
    @Test
    public void shouldNotFallBackWithoutFactory() throws IOException {
        try (CloseableHttpClient client = client(false, ipv6, ipv4)) {
            SocketException e = assertThrows(SocketException.class, () -> get(client, ipv4));
            assertFalse(e instanceof ConnectException);
        }
    }

    private CloseableHttpClient client(boolean checkFamily, InetAddress... addresses) {
        ConnectionSocketFactory plain = PlainConnectionSocketFactory.getSocketFactory();
        DnsResolver resolver = host -> {
            if (!host.equals(HOST)) {
                throw new UnknownHostException(host);
            }
            return addresses;
        };
        var manager = new PoolingHttpClientConnectionManager(
              RegistryBuilder.<ConnectionSocketFactory>create()
                    .register("http", checkFamily ? SameFamilySocketFactory.plain(plain) : plain)
                    .build(), null, resolver);
        return HttpClients.custom().setConnectionManager(manager).build();
    }

    /**
     * GET from the server, bound to the given local address; returns the client address as the
     * server saw it.
     */
    private String get(CloseableHttpClient client, InetAddress local) throws IOException {
        HttpGet get = new HttpGet("http://" + HOST + ":" + port + "/");
        get.setConfig(RequestConfig.custom().setLocalAddress(local).setConnectTimeout(1000)
              .build());
        try (CloseableHttpResponse response = client.execute(get)) {
            return new String(response.getEntity().getContent().readAllBytes(),
                  StandardCharsets.UTF_8);
        }
    }

    private static boolean canBind(InetAddress address) {
        try (ServerSocket socket = new ServerSocket(0, 1, address)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }
}
