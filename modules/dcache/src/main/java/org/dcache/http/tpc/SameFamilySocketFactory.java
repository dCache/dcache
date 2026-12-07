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

import static java.util.Objects.requireNonNull;

import java.io.IOException;
import java.net.ConnectException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import javax.annotation.Nullable;
import org.apache.http.HttpHost;
import org.apache.http.conn.socket.ConnectionSocketFactory;
import org.apache.http.conn.socket.LayeredConnectionSocketFactory;
import org.apache.http.protocol.HttpContext;

/**
 * A socket factory that refuses to connect a socket bound to a local address of one IP family
 * (IPv4 or IPv6) to a remote address of the other.
 * <p>
 * When a request has a local address, HttpClient binds the socket to it and tries the remote
 * host's addresses in the order the resolver returns them.  It tries the next address only if
 * connecting fails with a {@link ConnectException} (or a timeout, or no route to host).  The
 * operating system rejects a connection across IP families with a plain {@code SocketException}
 * ("Address family not supported by protocol"), so without this factory a dual-stack remote
 * host whose first address is in the other family can't be reached at all.  This factory turns
 * that case into a {@code ConnectException}, so HttpClient skips to the next address.  If no
 * address of the host is in the local address's family, the connection fails.
 */
class SameFamilySocketFactory implements ConnectionSocketFactory {

    private final ConnectionSocketFactory delegate;

    /**
     * Returns a factory for plain connections.
     */
    static ConnectionSocketFactory plain(ConnectionSocketFactory delegate) {
        return new SameFamilySocketFactory(delegate);
    }

    /**
     * Returns a factory for connections that can be layered, such as TLS connections.
     */
    static LayeredConnectionSocketFactory layered(LayeredConnectionSocketFactory delegate) {
        return new Layered(delegate);
    }

    private SameFamilySocketFactory(ConnectionSocketFactory delegate) {
        this.delegate = requireNonNull(delegate);
    }

    @Override
    public Socket createSocket(HttpContext context) throws IOException {
        return delegate.createSocket(context);
    }

    @Override
    public Socket connectSocket(int connectTimeout, Socket socket, HttpHost host,
          InetSocketAddress remoteAddress, @Nullable InetSocketAddress localAddress,
          HttpContext context) throws IOException {
        if (localAddress != null && !isSameFamily(localAddress, remoteAddress)) {
            if (socket != null) {
                socket.close();
            }
            throw new ConnectException("cannot connect from " + familyOf(localAddress) + " address "
                  + localAddress.getAddress().getHostAddress() + " to " + familyOf(remoteAddress)
                  + " address " + remoteAddress.getAddress().getHostAddress());
        }
        return delegate.connectSocket(connectTimeout, socket, host, remoteAddress, localAddress,
              context);
    }

    private static boolean isSameFamily(InetSocketAddress local, InetSocketAddress remote) {
        InetAddress localAddress = local.getAddress();
        InetAddress remoteAddress = remote.getAddress();
        return localAddress == null || remoteAddress == null || localAddress.isAnyLocalAddress()
              || localAddress.getClass() == remoteAddress.getClass();
    }

    private static String familyOf(InetSocketAddress address) {
        return address.getAddress() instanceof Inet4Address ? "IPv4" : "IPv6";
    }

    private static class Layered extends SameFamilySocketFactory implements
          LayeredConnectionSocketFactory {

        private final LayeredConnectionSocketFactory delegate;

        private Layered(LayeredConnectionSocketFactory delegate) {
            super(delegate);
            this.delegate = delegate;
        }

        @Override
        public Socket createLayeredSocket(Socket socket, String target, int port,
              HttpContext context) throws IOException {
            return delegate.createLayeredSocket(socket, target, port, context);
        }
    }
}
