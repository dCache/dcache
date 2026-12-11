package org.dcache.pool.movers;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.common.net.HostAndPort;
import diskCacheV111.util.PnfsId;
import diskCacheV111.vehicles.HttpProtocolInfo;
import diskCacheV111.vehicles.MoverInfoMessage;
import diskCacheV111.vehicles.ProtocolInfo;
import dmg.cells.nucleus.CellAddressCore;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import javax.security.auth.Subject;
import org.dcache.auth.FQANPrincipal;
import org.dcache.pool.movers.TransferLifeCycle.DataDirection;
import org.dcache.util.NetworkUtils;
import org.json.JSONObject;
import org.junit.Before;
import org.junit.Test;

public class TransferLifeCycleTest {

    private Method getExperimentId;
    private TransferLifeCycle transferLifeCycle;

    @Before
    public void setup() throws Exception {
        transferLifeCycle = new TransferLifeCycle();
        transferLifeCycle.setVoMapping("atlas:2,cms:3");

        getExperimentId = TransferLifeCycle.class.getDeclaredMethod(
              "getExperimentId", ProtocolInfo.class, Subject.class);
        getExperimentId.setAccessible(true);
    }

    @Test
    public void shouldAcceptMinimumValidSciTagValue() throws Exception {
        OptionalInt experimentId = resolveExperimentId("64", new Subject());

        assertTrue(experimentId.isPresent());
        assertEquals(1, experimentId.getAsInt());
    }

    @Test
    public void shouldRejectSciTagValueBelowValidRange() throws Exception {
        OptionalInt experimentId = resolveExperimentId("63", new Subject());

        assertFalse(experimentId.isPresent());
    }

    @Test
    public void shouldMapSlashPrefixedFqanToVoName() throws Exception {
        Subject subject = new Subject();
        subject.getPrincipals().add(new FQANPrincipal("/atlas/usatlas", true));

        OptionalInt experimentId = resolveExperimentId("", subject);

        assertTrue(experimentId.isPresent());
        assertEquals(2, experimentId.getAsInt());
    }

    @Test
    public void shouldSuppressMarkerWhenBothEndpointsAreExcluded() throws Exception {
        assertFalse(sendsStartMarker("10.10.10.10", "10.20.20.20", "10.0.0.0/8"));
    }

    @Test
    public void shouldNotSuppressMarkerWhenOnlySourceIsExcluded() throws Exception {
        assertTrue(sendsStartMarker("10.10.10.10", "203.0.113.20", "10.0.0.0/8"));
    }

    @Test
    public void shouldNotSuppressMarkerWhenOnlyDestinationIsExcluded() throws Exception {
        assertTrue(sendsStartMarker("203.0.113.20", "10.20.20.20", "10.0.0.0/8"));
    }

    @Test
    public void shouldSendMarkerForHttpTransferThatIsNotRelayed() throws Exception {
        assertTrue(sendsStartMarker("203.0.113.20", "198.51.100.55", "10.0.0.0/8",
              httpProtocolInfo(false)));
    }

    @Test
    public void shouldSuppressMarkerWhenDoorRelaysData() throws Exception {
        assertFalse(sendsStartMarker("203.0.113.20", "198.51.100.55", "10.0.0.0/8",
              httpProtocolInfo(true)));
    }

    @Test
    public void shouldSendEndMarkerForTransferWithoutMover() throws Exception {
        try (DatagramSocket socket = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
            socket.setSoTimeout(700);

            TransferLifeCycle lifecycle = new TransferLifeCycle();
            lifecycle.setEnabled(true);
            lifecycle.setFireflyDestination("127.0.0.1:" + socket.getLocalPort());

            Instant startedAt = Instant.parse("2026-11-11T10:00:00Z");

            lifecycle.onEnd(
                  new InetSocketAddress("203.0.113.20", 443),
                  new InetSocketAddress("198.51.100.55", 42000),
                  DataDirection.INBOUND,
                  new TestProtocolInfo("remotehttpsdatatransfer", "129"),
                  new Subject(), startedAt, 2500, 10, 2048);

            var packet = new DatagramPacket(new byte[4096], 4096);
            socket.receive(packet);

            String text = new String(packet.getData(), 0, packet.getLength(),
                  StandardCharsets.UTF_8);
            JSONObject payload = new JSONObject(text.substring(text.indexOf('{')));
            JSONObject lifecyclePayload = payload.getJSONObject("flow-lifecycle");
            JSONObject flow = payload.getJSONObject("flow-id");
            JSONObject usage = payload.getJSONObject("usage");

            assertEquals("end", lifecyclePayload.getString("state"));
            assertEquals(startedAt, Instant.parse(lifecyclePayload.getString("start-time")));
            assertEquals(startedAt.plusMillis(2500),
                  Instant.parse(lifecyclePayload.getString("end-time")));
            assertEquals("203.0.113.20", flow.getString("src-ip"));
            assertEquals(443, flow.getInt("src-port"));
            assertEquals("198.51.100.55", flow.getString("dst-ip"));
            assertEquals(42000, flow.getInt("dst-port"));
            // usage is counted from the side of the source, here the remote server
            assertEquals(2048, usage.getLong("sent"));
            assertEquals(10, usage.getLong("received"));
            assertFalse(payload.has("storage-stats"));
        }
    }

    @Test
    public void shouldDeriveEndMarkerTimesFromTransferEnd() throws Exception {
        try (DatagramSocket socket = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
            socket.setSoTimeout(700);

            TransferLifeCycle lifecycle = new TransferLifeCycle();
            lifecycle.setEnabled(true);
            lifecycle.setVoMapping("atlas:2");
            lifecycle.setFireflyDestination("127.0.0.1:" + socket.getLocalPort());

            long transferDuration = 2500;
            MoverInfoMessage mover = new MoverInfoMessage(new CellAddressCore("pool", "test"),
                  new PnfsId("000000000001"));
            mover.setTransferAttributes(1024, transferDuration,
                  new TestProtocolInfo("xrootd", "129"));
            mover.setSubject(new Subject());
            mover.setBytesRead(1024);
            mover.setBytesWritten(0);

            // the mover info message is created when the transfer has finished
            Instant expectedEnd = Instant.ofEpochMilli(mover.getTimestamp());
            Instant expectedStart = expectedEnd.minusMillis(transferDuration);

            lifecycle.onEnd(
                  new InetSocketAddress("203.0.113.20", 42000),
                  new InetSocketAddress("198.51.100.55", 2880),
                  mover);

            var packet = new DatagramPacket(new byte[4096], 4096);
            socket.receive(packet);

            String payload = new String(packet.getData(), 0, packet.getLength(),
                  StandardCharsets.UTF_8);
            JSONObject lifecyclePayload = new JSONObject(payload.substring(payload.indexOf('{')))
                  .getJSONObject("flow-lifecycle");

            Instant startTime = Instant.parse(lifecyclePayload.getString("start-time"));
            Instant endTime = Instant.parse(lifecyclePayload.getString("end-time"));
            Instant currentTime = Instant.parse(lifecyclePayload.getString("current-time"));

            assertEquals(expectedStart, startTime);
            assertEquals(expectedEnd, endTime);
            assertEquals(transferDuration, Duration.between(startTime, endTime).toMillis());
            assertFalse("end-time must not lie after the time the marker was built",
                  endTime.isAfter(currentTime));
        }
    }

    @Test
    public void shouldUsePoolHostNameAsSyslogHostnameInStartMarker() throws Exception {
        try (DatagramSocket socket = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
            socket.setSoTimeout(700);

            TransferLifeCycle lifecycle = new TransferLifeCycle();
            lifecycle.setEnabled(true);
            lifecycle.setVoMapping("atlas:2");
            lifecycle.setFireflyDestination("127.0.0.1:" + socket.getLocalPort());

            // e.g. HTTP-TPC pull: remote server is 'src', local pool is 'dst'
            lifecycle.onStart(
                  new InetSocketAddress("2001:db8:3e::92", 8443),
                  new InetSocketAddress("2001:db8:62::62", 35048),
                  DataDirection.INBOUND,
                  new TestProtocolInfo("remotehttpsdatatransfer", "129"),
                  new Subject());

            assertEquals(NetworkUtils.getCanonicalHostName(), syslogHostname(receive(socket)));
        }
    }

    @Test
    public void shouldNameRemoteAsSourceWhenDataEntersPool() throws Exception {
        // e.g. HTTP-TPC pull or an upload: the remote party supplies the data
        String payload = endMarker("remotehttpsdatatransfer", 0, 1024);

        assertSyslogHostnameIsPoolHost(payload);
        assertEquals(REMOTE_IP, flowId(payload).getString("src-ip"));
        assertEquals(42000, flowId(payload).getInt("src-port"));
        assertEquals(LOCAL_IP, flowId(payload).getString("dst-ip"));
        assertEquals(2880, flowId(payload).getInt("dst-port"));
        assertEquals(1024, usage(payload).getLong("sent"));
        assertEquals(0, usage(payload).getLong("received"));
    }

    @Test
    public void shouldNamePoolAsSourceWhenDataLeavesPool() throws Exception {
        // e.g. HTTP-TPC push or a download: the pool supplies the data
        String payload = endMarker("remotehttpsdatatransfer", 1024, 0);

        assertSyslogHostnameIsPoolHost(payload);
        assertEquals(LOCAL_IP, flowId(payload).getString("src-ip"));
        assertEquals(2880, flowId(payload).getInt("src-port"));
        assertEquals(REMOTE_IP, flowId(payload).getString("dst-ip"));
        assertEquals(42000, flowId(payload).getInt("dst-port"));
        assertEquals(1024, usage(payload).getLong("sent"));
        assertEquals(0, usage(payload).getLong("received"));
    }

    @Test
    public void shouldNameRemoteAsSourceInStartMarkerOfInboundTransfer() throws Exception {
        JSONObject flow = flowId(startMarker(DataDirection.INBOUND));

        assertEquals(REMOTE_IP, flow.getString("src-ip"));
        assertEquals(42000, flow.getInt("src-port"));
        assertEquals(LOCAL_IP, flow.getString("dst-ip"));
        assertEquals(2880, flow.getInt("dst-port"));
    }

    @Test
    public void shouldNameLocalNodeAsSourceInStartMarkerOfOutboundTransfer() throws Exception {
        JSONObject flow = flowId(startMarker(DataDirection.OUTBOUND));

        assertEquals(LOCAL_IP, flow.getString("src-ip"));
        assertEquals(2880, flow.getInt("src-port"));
        assertEquals(REMOTE_IP, flow.getString("dst-ip"));
        assertEquals(42000, flow.getInt("dst-port"));
    }

    @Test
    public void shouldApplyExcludesWhateverTheDirection() throws Exception {
        for (DataDirection direction : DataDirection.values()) {
            try (DatagramSocket socket =
                  new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
                socket.setSoTimeout(300);

                TransferLifeCycle lifecycle = new TransferLifeCycle();
                lifecycle.setEnabled(true);
                lifecycle.setVoMapping("atlas:2");
                lifecycle.setExcludes(new String[]{"203.0.113.0/24", "198.51.100.0/24"});
                lifecycle.setFireflyDestination("127.0.0.1:" + socket.getLocalPort());

                lifecycle.onStart(
                      new InetSocketAddress(REMOTE_IP, 42000),
                      new InetSocketAddress(LOCAL_IP, 2880),
                      direction, new TestProtocolInfo("xrootd", "129"), new Subject());

                try {
                    socket.receive(new DatagramPacket(new byte[4096], 4096));
                    fail("marker sent for an excluded " + direction + " transfer");
                } catch (SocketTimeoutException expected) {
                }
            }
        }
    }

    @Test
    public void shouldCountUsageFromTheSideOfTheSourceForOutboundTransferWithoutMover()
          throws Exception {
        try (DatagramSocket socket = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
            socket.setSoTimeout(700);

            TransferLifeCycle lifecycle = new TransferLifeCycle();
            lifecycle.setEnabled(true);
            lifecycle.setFireflyDestination("127.0.0.1:" + socket.getLocalPort());

            // e.g. a download relayed by a door: 4096 bytes sent to the client
            lifecycle.onEnd(
                  new InetSocketAddress(REMOTE_IP, 42000),
                  new InetSocketAddress(LOCAL_IP, 2880),
                  DataDirection.OUTBOUND,
                  new TestProtocolInfo("https", "129"),
                  new Subject(), Instant.parse("2026-11-11T10:00:00Z"), 2500, 4096, 0);

            String payload = receive(socket);

            assertEquals(LOCAL_IP, flowId(payload).getString("src-ip"));
            assertEquals(REMOTE_IP, flowId(payload).getString("dst-ip"));
            assertEquals(4096, usage(payload).getLong("sent"));
            assertEquals(0, usage(payload).getLong("received"));
        }
    }

    @Test
    public void shouldNotFailTransferWhenCollectorDoesNotResolve() throws Exception {
        // dCache/dcache#8398: the collector's name did not resolve when the pool started
        TransferLifeCycle lifecycle = new TransferLifeCycle();
        lifecycle.setEnabled(true);
        lifecycle.setVoMapping("atlas:2");
        lifecycle.setFireflyDestination("collector.invalid");

        MoverInfoMessage mover = new MoverInfoMessage(new CellAddressCore("pool", "test"),
              new PnfsId("000000000001"));
        mover.setTransferAttributes(1024, 1000, new TestProtocolInfo("xrootd", "129"));
        mover.setSubject(new Subject());

        // none of these may throw
        lifecycle.onStart(new InetSocketAddress(REMOTE_IP, 42000),
              new InetSocketAddress(LOCAL_IP, 2880), DataDirection.INBOUND,
              new TestProtocolInfo("xrootd", "129"), new Subject());
        lifecycle.onEnd(new InetSocketAddress(REMOTE_IP, 42000),
              new InetSocketAddress(LOCAL_IP, 2880), mover);
        lifecycle.onEnd(new InetSocketAddress(REMOTE_IP, 42000),
              new InetSocketAddress(LOCAL_IP, 2880), DataDirection.INBOUND,
              new TestProtocolInfo("xrootd", "129"), new Subject(), Instant.now(), 10, 0, 1024);
    }

    @Test
    public void shouldSendToCollectorOnceItResolves() throws Exception {
        try (DatagramSocket socket = collectorSocket()) {
            FakeResolver resolver = new FakeResolver();
            AtomicLong clock = new AtomicLong(1000);
            TransferLifeCycle lifecycle = lifecycleWithCollector(resolver, clock);
            assertEquals(1, resolver.calls.get());

            assertFalse(receivesStartMarker(lifecycle, socket));

            // not looked up again before the retry interval has passed
            clock.addAndGet(TimeUnit.SECONDS.toMillis(59));
            resolver.answer = localAddress(socket);
            assertFalse(receivesStartMarker(lifecycle, socket));
            assertEquals(1, resolver.calls.get());

            clock.addAndGet(TimeUnit.SECONDS.toMillis(1));
            assertTrue(receivesStartMarker(lifecycle, socket));
            assertEquals(2, resolver.calls.get());
        }
    }

    @Test
    public void shouldFollowChangeOfCollectorAddress() throws Exception {
        try (DatagramSocket first = collectorSocket(); DatagramSocket second = collectorSocket()) {
            FakeResolver resolver = new FakeResolver();
            resolver.answer = localAddress(first);
            AtomicLong clock = new AtomicLong(1000);
            TransferLifeCycle lifecycle = lifecycleWithCollector(resolver, clock);

            assertTrue(receivesStartMarker(lifecycle, first));

            resolver.answer = localAddress(second);
            clock.addAndGet(TimeUnit.MINUTES.toMillis(9));
            assertTrue(receivesStartMarker(lifecycle, first));

            clock.addAndGet(TimeUnit.MINUTES.toMillis(1));
            assertTrue(receivesStartMarker(lifecycle, second));
        }
    }

    @Test
    public void shouldKeepLastCollectorAddressWhenLookupFails() throws Exception {
        try (DatagramSocket socket = collectorSocket()) {
            FakeResolver resolver = new FakeResolver();
            resolver.answer = localAddress(socket);
            AtomicLong clock = new AtomicLong(1000);
            TransferLifeCycle lifecycle = lifecycleWithCollector(resolver, clock);

            resolver.answer = InetSocketAddress.createUnresolved("collector.example", 10514);
            clock.addAndGet(TimeUnit.MINUTES.toMillis(10));
            assertTrue(receivesStartMarker(lifecycle, socket));
            assertEquals(2, resolver.calls.get());

            resolver.failure = new IllegalStateException("resolver failed");
            clock.addAndGet(TimeUnit.MINUTES.toMillis(1));
            assertTrue(receivesStartMarker(lifecycle, socket));
            assertEquals(3, resolver.calls.get());
        }
    }

    @Test
    public void shouldNotWaitForLookupOfCollector() throws Exception {
        try (DatagramSocket socket = collectorSocket()) {
            FakeResolver resolver = new FakeResolver();
            AtomicLong clock = new AtomicLong(1000);
            List<Runnable> lookups = new ArrayList<>();
            TransferLifeCycle lifecycle = lifecycleWithCollector(resolver, clock, lookups::add);
            assertEquals(1, resolver.calls.get());

            resolver.answer = localAddress(socket);
            clock.addAndGet(TimeUnit.MINUTES.toMillis(1));

            // the lookup is started, but the transfer goes on without waiting for it
            assertFalse(receivesStartMarker(lifecycle, socket));
            assertEquals(1, lookups.size());
            assertEquals(1, resolver.calls.get());

            // only one lookup at a time
            assertFalse(receivesStartMarker(lifecycle, socket));
            assertEquals(1, lookups.size());

            lookups.get(0).run();
            assertEquals(2, resolver.calls.get());
            assertTrue(receivesStartMarker(lifecycle, socket));
        }
    }

    private static class FakeResolver implements Function<HostAndPort, InetSocketAddress> {

        private final AtomicInteger calls = new AtomicInteger();
        private volatile InetSocketAddress answer =
              InetSocketAddress.createUnresolved("collector.example", 10514);
        private volatile RuntimeException failure;

        @Override
        public InetSocketAddress apply(HostAndPort collector) {
            calls.incrementAndGet();
            if (failure != null) {
                throw failure;
            }
            return answer;
        }
    }

    private static TransferLifeCycle lifecycleWithCollector(FakeResolver resolver,
          AtomicLong clock) {
        // run the lookups in the calling thread
        return lifecycleWithCollector(resolver, clock, Runnable::run);
    }

    private static TransferLifeCycle lifecycleWithCollector(FakeResolver resolver,
          AtomicLong clock, Executor lookupExecutor) {
        TransferLifeCycle lifecycle = new TransferLifeCycle(resolver, clock::get, lookupExecutor);
        lifecycle.setEnabled(true);
        lifecycle.setVoMapping("atlas:2");
        lifecycle.setFireflyDestination("collector.example");
        return lifecycle;
    }

    private static DatagramSocket collectorSocket() throws Exception {
        DatagramSocket socket = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"));
        socket.setSoTimeout(300);
        return socket;
    }

    private static InetSocketAddress localAddress(DatagramSocket socket) {
        return new InetSocketAddress(socket.getLocalAddress(), socket.getLocalPort());
    }

    private static boolean receivesStartMarker(TransferLifeCycle lifecycle,
          DatagramSocket collector) throws Exception {
        lifecycle.onStart(new InetSocketAddress(REMOTE_IP, 42000),
              new InetSocketAddress(LOCAL_IP, 2880), DataDirection.INBOUND,
              new TestProtocolInfo("xrootd", "129"), new Subject());
        try {
            receive(collector);
            return true;
        } catch (SocketTimeoutException e) {
            return false;
        }
    }

    private static final String REMOTE_IP = "203.0.113.20";
    private static final String LOCAL_IP = "198.51.100.55";

    private static String endMarker(String protocol, long bytesRead, long bytesWritten)
          throws Exception {
        try (DatagramSocket socket = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
            socket.setSoTimeout(700);

            TransferLifeCycle lifecycle = new TransferLifeCycle();
            lifecycle.setEnabled(true);
            lifecycle.setVoMapping("atlas:2");
            lifecycle.setFireflyDestination("127.0.0.1:" + socket.getLocalPort());

            MoverInfoMessage mover = new MoverInfoMessage(new CellAddressCore("pool", "test"),
                  new PnfsId("000000000001"));
            mover.setTransferAttributes(1024, 1000,
                  new TestProtocolInfo(protocol, "129"));
            mover.setSubject(new Subject());
            mover.setBytesRead(bytesRead);
            mover.setBytesWritten(bytesWritten);
            // a mover that writes the file receives the data
            mover.setFileCreated(bytesWritten > 0);

            lifecycle.onEnd(
                  new InetSocketAddress(REMOTE_IP, 42000),
                  new InetSocketAddress(LOCAL_IP, 2880),
                  mover);

            return receive(socket);
        }
    }

    private static String startMarker(DataDirection direction) throws Exception {
        try (DatagramSocket socket = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
            socket.setSoTimeout(700);

            TransferLifeCycle lifecycle = new TransferLifeCycle();
            lifecycle.setEnabled(true);
            lifecycle.setVoMapping("atlas:2");
            lifecycle.setFireflyDestination("127.0.0.1:" + socket.getLocalPort());

            lifecycle.onStart(
                  new InetSocketAddress(REMOTE_IP, 42000),
                  new InetSocketAddress(LOCAL_IP, 2880),
                  direction, new TestProtocolInfo("xrootd", "129"), new Subject());

            return receive(socket);
        }
    }

    /**
     * The syslog HOSTNAME must name the emitting pool node, whatever the direction of the
     * data.
     */
    private static void assertSyslogHostnameIsPoolHost(String payload) {
        String hostname = syslogHostname(payload);
        assertEquals(NetworkUtils.getCanonicalHostName(), hostname);
        assertNotEquals(REMOTE_IP, hostname);
    }

    private static JSONObject flowId(String payload) {
        return new JSONObject(payload.substring(payload.indexOf('{'))).getJSONObject("flow-id");
    }

    private static JSONObject usage(String payload) {
        return new JSONObject(payload.substring(payload.indexOf('{'))).getJSONObject("usage");
    }

    private static String receive(DatagramSocket socket) throws Exception {
        var packet = new DatagramPacket(new byte[4096], 4096);
        socket.receive(packet);
        return new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
    }

    /**
     * Extract the HOSTNAME field from an RFC 5424 header:
     * {@code <PRI>VERSION TIMESTAMP HOSTNAME APP-NAME PROCID MSGID SD MSG}.
     */
    private static String syslogHostname(String payload) {
        return payload.split(" ", 4)[2];
    }

    private OptionalInt resolveExperimentId(String transferTag, Subject subject) throws Exception {
        return (OptionalInt) getExperimentId.invoke(transferLifeCycle,
              new TestProtocolInfo("xrootd", transferTag), subject);
    }

    private static HttpProtocolInfo httpProtocolInfo(boolean isRelayed) {
        HttpProtocolInfo info = new HttpProtocolInfo("Http", 1, 1,
              new InetSocketAddress("203.0.113.20", 40000), "WebDAV", "webdavDomain",
              "/data/file", URI.create("https://door.example.org/data/file"));
        info.setTransferTag("129");
        info.setRelayed(isRelayed);
        return info;
    }

    private boolean sendsStartMarker(String srcIp, String dstIp, String excludes) throws Exception {
        return sendsStartMarker(srcIp, dstIp, excludes, new TestProtocolInfo("xrootd", "129"));
    }

    private boolean sendsStartMarker(String srcIp, String dstIp, String excludes,
          ProtocolInfo protocolInfo) throws Exception {
        try (DatagramSocket socket = new DatagramSocket(0, InetAddress.getByName("127.0.0.1"))) {
            socket.setSoTimeout(700);

            TransferLifeCycle lifecycle = new TransferLifeCycle();
            lifecycle.setEnabled(true);
            lifecycle.setVoMapping("atlas:2");
            lifecycle.setExcludes(new String[]{excludes});
            lifecycle.setFireflyDestination("127.0.0.1:" + socket.getLocalPort());

            lifecycle.onStart(
                  new InetSocketAddress(srcIp, 40000),
                  new InetSocketAddress(dstIp, 20066),
                  DataDirection.INBOUND,
                  protocolInfo,
                  new Subject());

            var packet = new DatagramPacket(new byte[4096], 4096);
            try {
                socket.receive(packet);
                return true;
            } catch (SocketTimeoutException ignored) {
                return false;
            }
        }
    }

    private static class TestProtocolInfo implements ProtocolInfo {

        private static final long serialVersionUID = 1L;
        private final String protocol;
        private final String transferTag;

        private TestProtocolInfo(String protocol, String transferTag) {
            this.protocol = protocol;
            this.transferTag = transferTag;
        }

        @Override
        public String getProtocol() {
            return protocol;
        }

        @Override
        public int getMinorVersion() {
            return 0;
        }

        @Override
        public int getMajorVersion() {
            return 0;
        }

        @Override
        public String getVersionString() {
            return "test";
        }

        @Override
        public String getTransferTag() {
            return transferTag;
        }
    }
}
