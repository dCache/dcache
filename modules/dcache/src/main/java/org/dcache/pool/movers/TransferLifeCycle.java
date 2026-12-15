/* dCache - http://www.dcache.org/
 *
 * Copyright (C) 2022 - 2026 Deutsches Elektronen-Synchrotron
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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.net.InetAddresses.forString;
import static com.google.common.net.InetAddresses.toUriString;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Splitter;
import com.google.common.net.HostAndPort;
import com.google.common.util.concurrent.ThreadFactoryBuilder;

import diskCacheV111.vehicles.HttpProtocolInfo;
import diskCacheV111.vehicles.MoverInfoMessage;
import diskCacheV111.vehicles.ProtocolInfo;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.Map;
import java.util.OptionalInt;
import java.util.HashMap;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;
import javax.security.auth.Subject;
import org.dcache.auth.Subjects;
import org.dcache.net.FlowMarker.FlowMarkerBuilder;
import org.dcache.util.IPMatcher;
import org.dcache.util.NetworkUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TransferLifeCycle {

    private final static Logger LOGGER = LoggerFactory.getLogger(TransferLifeCycle.class);
    private final static Logger SCITAGS_LOGGER = LoggerFactory.getLogger("org.dcache.scitags");
    private static final int MIN_VALID_TRANSFER_TAG = 64;
    private static final int MAX_VALID_TRANSFER_TAG = 65535;
    private static final int EXPERIMENT_ID_BIT_SHIFT = 6;
    private static final int ACTIVITY_ID_MASK = 0x3F;
    private static final int DEFAULT_ACTIVITY_ID = 1;
    private static final Splitter FQAN_GROUP_SPLITTER = Splitter.on('/')
          .trimResults()
          .omitEmptyStrings()
          .limit(2);

    /**
     * The UDP firefly default port as described in
     * <a href="https://docs.google.com/document/d/1x9JsZ7iTj44Ta06IHdkwpv5Q2u4U2QGLWnUeN2Zf5ts">document</a>.
     */
    private final static int UDP_PORT = 10514;

    // by default, send the firefly to the remote party of the flow.
    private Function<InetSocketAddress, InetSocketAddress> toFireflyDestination = a -> new InetSocketAddress(
          a.getAddress(), UDP_PORT);

    // tests whatever the provided IP belongs to the sites internal network
    private Predicate<InetAddress> localSubnet = a -> false;

    /**
     * How long to wait before looking up the collector again after a failed lookup, e.g. when
     * DNS is not yet available as the node starts.
     */
    private static final long COLLECTOR_RETRY_MILLIS = TimeUnit.MINUTES.toMillis(1);

    /**
     * How long to use a resolved collector address before looking it up again, so that a change
     * of the collector's address (its name may be a CNAME) is picked up without a restart.
     */
    private static final long COLLECTOR_REFRESH_MILLIS = TimeUnit.MINUTES.toMillis(10);

    /**
     * Minimum time between two warnings about failures to send a firefly.
     */
    private static final long WARNING_INTERVAL_MILLIS = TimeUnit.MINUTES.toMillis(1);

    // optional additional collector destination for firefly markers, as configured
    private volatile HostAndPort fireflyCollector;

    // the collector's address from the last successful lookup; null until a lookup succeeds
    private volatile InetSocketAddress fireflyCollectorAddress;

    // only one thread looks up the collector at a time; the others use the last address
    private final ReentrantLock collectorLookupLock = new ReentrantLock();

    @GuardedBy("collectorLookupLock")
    private long collectorLookedUpAt;

    @GuardedBy("collectorLookupLock")
    private boolean collectorLookupFailed;

    @GuardedBy("collectorLookupLock")
    private boolean collectorLookupPending;

    private final Function<HostAndPort, InetSocketAddress> collectorResolver;
    private final LongSupplier clock;

    // runs the repeated lookups of the collector, so that no transfer waits for DNS
    private final Executor collectorLookupExecutor;
    private final AtomicLong lastWarningAt = new AtomicLong();

    // syslog HOSTNAME of emitted fireflies: the FQDN of this node. Resolved once;
    // it must not depend on the flow's src/dst, as either may be the remote party.
    private final String hostname = NetworkUtils.getCanonicalHostName();
    private boolean enabled;
    private boolean storageStatisticsEnabled;

    private Map<String, Integer> voToExpId = new HashMap<>();

    public TransferLifeCycle() {
        this(TransferLifeCycle::resolveCollector,
              () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime()),
              new ThreadPoolExecutor(0, 1, 1, TimeUnit.MINUTES, new LinkedBlockingQueue<>(),
                    new ThreadFactoryBuilder()
                          .setNameFormat("firefly-collector-lookup-%d")
                          .setDaemon(true)
                          .build()));
    }

    /**
     * @param collectorResolver       looks up the address of the configured collector; returns
     *                                an unresolved address, or throws, if the lookup fails
     * @param clock                   a monotonic clock, in milliseconds
     * @param collectorLookupExecutor runs the lookups of the collector after the first one
     */
    @VisibleForTesting
    TransferLifeCycle(Function<HostAndPort, InetSocketAddress> collectorResolver,
          LongSupplier clock, Executor collectorLookupExecutor) {
        this.collectorResolver = collectorResolver;
        this.clock = clock;
        this.collectorLookupExecutor = collectorLookupExecutor;
        lastWarningAt.set(clock.getAsLong() - WARNING_INTERVAL_MILLIS);
    }

    private static InetSocketAddress resolveCollector(HostAndPort collector) {
        return new InetSocketAddress(collector.getHost(), collector.getPortOrDefault(UDP_PORT));
    }

    /**
     * Which way the data of a transfer moves, seen from this node.  A firefly names the supplier
     * of the data as the source of the flow, so the direction decides which end of the
     * connection is reported as source and which as destination.
     */
    public enum DataDirection {
        /**
         * The remote party supplies the data: an upload, or a third-party pull.
         */
        INBOUND,

        /**
         * This node supplies the data: a download, or a third-party push.
         */
        OUTBOUND;

        /**
         * The direction of a transfer in which this node writes, or reads, the file.
         */
        public static DataDirection ofWrite(boolean isWrite) {
            return isWrite ? INBOUND : OUTBOUND;
        }
    }

    /**
     * Mark transfer start.
     * @param remote the remote party's endpoint of the connection that carries the data
     * @param local this node's endpoint of that connection
     * @param direction which way the data moves
     * @param protocolInfo access protocol information
     * @param subject associated with the transfer
     */
    public void onStart(InetSocketAddress remote, InetSocketAddress local,
          DataDirection direction, ProtocolInfo protocolInfo, Subject subject) {
        // Fireflies are best effort: a failure to send one must not fail the transfer.
        try {
            sendStartMarker(remote, local, direction, protocolInfo, subject);
        } catch (RuntimeException e) {
            warnRateLimited("Failed to send start firefly for {}: {}", remote, e);
        }
    }

    private void sendStartMarker(InetSocketAddress remote, InetSocketAddress local,
          DataDirection direction, ProtocolInfo protocolInfo, Subject subject) {

        // the supplier of the data is the source of the flow
        InetSocketAddress src = direction == DataDirection.INBOUND ? remote : local;
        InetSocketAddress dst = direction == DataDirection.INBOUND ? local : remote;

        if (!enabled) {
            logSkippedMarker("disabled", src, dst, direction, protocolInfo);
            return;
        }

        if (isRelayed(protocolInfo)) {
            logSkippedMarker("relayed-by-door", src, dst, direction, protocolInfo);
            return;
        }

        if (isExcludedTransfer(remote, local)) {
            logSkippedMarker("excluded", src, dst, direction, protocolInfo);
            return;
        }

        if (!needMarker(protocolInfo)) {
            logSkippedMarker("unsupported-protocol", src, dst, direction, protocolInfo);
            return;
        }

        var optionalExpId = getExperimentId(protocolInfo, subject);
        if (optionalExpId.isEmpty()) {
            logSkippedMarker("no-experiment-id", src, dst, direction, protocolInfo);
            return;
        }

        int activityId = getActivity(protocolInfo);

        var data = new FlowMarkerBuilder()
              .withStartedAt(Instant.now())
              .withExperimentId(optionalExpId.getAsInt())
              .withActivityId(activityId)
              .withApplication(getApplication(protocolInfo))
              .withProtocol("tcp")
              .withHostname(hostname)
              .withAFI(toAFI(local))
              .withDestination(dst)
              .withSource(src)
              .build("start");

        // the firefly goes to the remote party, whichever end of the flow that is
        InetSocketAddress fireflyDestination = toFireflyDestination.apply(remote);
        sendToMultipleDestinations(fireflyDestination, data);
        logMarkerEvent("start", src, dst, direction, protocolInfo, optionalExpId.getAsInt(),
              activityId, null, null, fireflyDestination);
    }

    /**
     * Mark transfer end.  The direction is taken from the mover: a mover that created the file
     * received the data.
     * @param remote the remote party's endpoint of the connection that carried the data
     * @param local this node's endpoint of that connection
     * @param mover the mover's description of the completed transfer
     */
    public void onEnd(InetSocketAddress remote, InetSocketAddress local, MoverInfoMessage mover) {
        // The mover info message is created when the transfer has finished, so its
        // timestamp is the end of the transfer; the start is derived from the duration.
        long durationMillis = Math.max(0L, mover.getConnectionTime());
        onEnd(remote, local, DataDirection.ofWrite(mover.isFileCreated()),
              mover.getProtocolInfo(), mover.getSubject(),
              Instant.ofEpochMilli(mover.getTimestamp()).minusMillis(durationMillis),
              mover.getConnectionTime(),
              mover.getBytesRead(), mover.getBytesWritten(),
              storageStatisticsEnabled ? mover : null);
    }

    /**
     * Mark transfer end, for a transfer that has no mover.
     * @param remote the remote party's endpoint of the connection that carried the data
     * @param local this node's endpoint of that connection
     * @param direction which way the data moved
     * @param protocolInfo access protocol information
     * @param subject associated with the transfer
     * @param startedAt when the transfer started
     * @param durationMillis how long the transfer took
     * @param bytesRead number of bytes sent to the remote endpoint
     * @param bytesWritten number of bytes received from the remote endpoint
     */
    public void onEnd(InetSocketAddress remote, InetSocketAddress local,
          DataDirection direction, ProtocolInfo protocolInfo,
          Subject subject, Instant startedAt, long durationMillis, long bytesRead,
          long bytesWritten) {
        onEnd(remote, local, direction, protocolInfo, subject, startedAt, durationMillis,
              bytesRead, bytesWritten, null);
    }

    private void onEnd(InetSocketAddress remote, InetSocketAddress local,
          DataDirection direction, ProtocolInfo protocolInfo,
          Subject subject, Instant startedAt, long durationMillis, double bytesRead,
          double bytesWritten, @Nullable MoverInfoMessage storageStatistics) {
        // Fireflies are best effort: a failure to send one must not fail the transfer.
        try {
            sendEndMarker(remote, local, direction, protocolInfo, subject, startedAt,
                  durationMillis, bytesRead, bytesWritten, storageStatistics);
        } catch (RuntimeException e) {
            warnRateLimited("Failed to send end firefly for {}: {}", remote, e);
        }
    }

    private void sendEndMarker(InetSocketAddress remote, InetSocketAddress local,
          DataDirection direction, ProtocolInfo protocolInfo,
          Subject subject, Instant startedAt, long durationMillis, double bytesRead,
          double bytesWritten, @Nullable MoverInfoMessage storageStatistics) {

        // the supplier of the data is the source of the flow
        boolean isInbound = direction == DataDirection.INBOUND;
        InetSocketAddress src = isInbound ? remote : local;
        InetSocketAddress dst = isInbound ? local : remote;

        if (!enabled) {
            logSkippedMarker("disabled", src, dst, direction, protocolInfo);
            return;
        }

        if (isRelayed(protocolInfo)) {
            logSkippedMarker("relayed-by-door", src, dst, direction, protocolInfo);
            return;
        }

        if (isExcludedTransfer(remote, local)) {
            logSkippedMarker("excluded", src, dst, direction, protocolInfo);
            return;
        }

        if (!needMarker(protocolInfo)) {
            logSkippedMarker("unsupported-protocol", src, dst, direction, protocolInfo);
            return;
        }

        var optionalExpId = getExperimentId(protocolInfo, subject);
        if (optionalExpId.isEmpty()) {
            logSkippedMarker("no-experiment-id", src, dst, direction, protocolInfo);
            return;
        }

        int activityId = getActivity(protocolInfo);
        Instant finishedAt = startedAt.plusMillis(Math.max(0L, durationMillis));

        // Usage is counted from the side of the source, like the flow itself: what this node
        // received is what a remote source sent.
        double sentBySource = isInbound ? bytesWritten : bytesRead;
        double receivedBySource = isInbound ? bytesRead : bytesWritten;

        var data = new FlowMarkerBuilder()
              .withStartedAt(startedAt)
              .withFinishedAt(finishedAt)
              .withExperimentId(optionalExpId.getAsInt())
              .withActivityId(activityId)
              .withApplication(getApplication(protocolInfo))
              .withUsage(sentBySource, receivedBySource)
              .withProtocol("tcp")
              .withHostname(hostname)
              .withAFI(toAFI(local))
              .withDestination(dst)
              .withSource(src);
        if (storageStatistics != null) {
            data.withStats(storageStatistics);
        }
        var firefly = data.build("end");

        // the firefly goes to the remote party, whichever end of the flow that is
        InetSocketAddress fireflyDestination = toFireflyDestination.apply(remote);
        sendToMultipleDestinations(fireflyDestination, firefly);
        logMarkerEvent("end", src, dst, direction, protocolInfo, optionalExpId.getAsInt(),
              activityId, bytesRead, bytesWritten, fireflyDestination);
    }

    /**
     * Configures optional additional firefly collector destination.
     *
     * If not configured, fireflies are sent only to the data-flow destination.
     * If configured, fireflies are sent to both the data-flow destination and this collector.
     *
     * Accepted formats:
     * - host
     * - host:port
     * - [ipv6-address]
     * - [ipv6-address]:port
     *
     * IPv6 literals with a port must use the bracketed form (for example,
     * {@code [2001:db8::1]:10514}), as required by {@link HostAndPort#fromString(String)}.
     *
     * If no port is provided, the default firefly UDP port (10514) is used.
     *
     * The name is looked up now and again later: every minute while it does not resolve (for
     * example because DNS is not yet available when the node starts), and every ten minutes
     * once it does, so that a change of its address is followed.  Until it resolves, fireflies
     * are sent only to the data-flow destination.
     */
    public void setFireflyDestination(String addr) {
        if (addr != null && !addr.isBlank()) {
            var destination = HostAndPort.fromString(addr.trim());
            collectorLookupLock.lock();
            try {
                fireflyCollector = destination;
                fireflyCollectorAddress = null;
                collectorLookupFailed = false;
                lookUpCollector(destination, clock.getAsLong());
            } finally {
                collectorLookupLock.unlock();
            }
        }
    }

    /**
     * The address of the configured collector, or null if there is none or its name has not
     * resolved yet.  When a new lookup of the name is due, it is started in the background:
     * the caller does not wait for it and gets the address from the last successful lookup.
     */
    @Nullable
    private InetSocketAddress collectorAddress() {
        HostAndPort collector = fireflyCollector;
        if (collector == null) {
            return null;
        }
        if (collectorLookupLock.tryLock()) {
            try {
                long interval = collectorLookupFailed
                      ? COLLECTOR_RETRY_MILLIS : COLLECTOR_REFRESH_MILLIS;
                if (!collectorLookupPending
                      && clock.getAsLong() - collectorLookedUpAt >= interval) {
                    collectorLookupPending = true;
                    try {
                        collectorLookupExecutor.execute(() -> refreshCollector(collector));
                    } catch (RejectedExecutionException e) {
                        collectorLookupPending = false;
                    }
                }
            } finally {
                collectorLookupLock.unlock();
            }
        }
        return fireflyCollectorAddress;
    }

    private void refreshCollector(HostAndPort collector) {
        collectorLookupLock.lock();
        try {
            collectorLookupPending = false;
            // the destination may have been reconfigured meanwhile
            if (collector.equals(fireflyCollector)) {
                lookUpCollector(collector, clock.getAsLong());
            }
        } finally {
            collectorLookupLock.unlock();
        }
    }

    /**
     * Look up the collector's address.  If the lookup fails, the address from the last
     * successful lookup, if any, is kept.
     */
    @GuardedBy("collectorLookupLock")
    private void lookUpCollector(HostAndPort collector, long now) {
        collectorLookedUpAt = now;
        InetSocketAddress address;
        try {
            address = collectorResolver.apply(collector);
        } catch (RuntimeException e) {
            LOGGER.debug("Lookup of firefly collector {} failed: {}", collector, e.toString());
            address = null;
        }

        InetSocketAddress lastAddress = fireflyCollectorAddress;
        if (address == null || address.isUnresolved()) {
            if (!collectorLookupFailed) {
                if (lastAddress == null) {
                    LOGGER.warn("Firefly collector {} does not resolve; fireflies are not sent"
                                + " to it until it does. Retrying every {} s.", collector,
                          TimeUnit.MILLISECONDS.toSeconds(COLLECTOR_RETRY_MILLIS));
                } else {
                    LOGGER.warn("Firefly collector {} does not resolve; still sending to {}."
                                + " Retrying every {} s.", collector, lastAddress,
                          TimeUnit.MILLISECONDS.toSeconds(COLLECTOR_RETRY_MILLIS));
                }
            }
            collectorLookupFailed = true;
            return;
        }

        if (collectorLookupFailed) {
            LOGGER.info("Firefly collector {} resolves again, to {}.", collector, address);
        } else if (lastAddress != null && !lastAddress.equals(address)) {
            LOGGER.info("Firefly collector {} moved from {} to {}.", collector, lastAddress,
                  address);
        }
        collectorLookupFailed = false;
        fireflyCollectorAddress = address;
    }

    public void setExcludes(String[] localSubnets) {
        for (var s : localSubnets) {
            localSubnet = localSubnet.or(new InetAdressPredicate(s));
        }
    }

    public void setEnabled(boolean isEnabled) {
        enabled = isEnabled;
    }

    public void setStorageStatisticsEnabled(boolean isEnabled) {
        storageStatisticsEnabled = isEnabled;
    }

    /**
     * Configures VO (Virtual Organization) to Experiment ID mapping.
     *       
     * @param voMap A comma-separated string of VO mapping entries in the format
     *              "voName:expId".
     */
    public void setVoMapping(String voMap) {
        voToExpId.clear();

        for (String entry : voMap.split(",")) {
            String[] parts = entry.split(":");
            if (parts.length == 2) {
                try {
                    voToExpId.put(parts[0].trim().toLowerCase(), Integer.parseInt(parts[1].trim()));
                } catch (NumberFormatException e) {
                    LOGGER.warn("Invalid VO mapping entry: {}", entry);
                }        
            } else {
                LOGGER.warn("Invalid VO mapping entry: {}", entry);
            }
        }
    }

    /**
     * Send flow marker using an existing datagram socket.
     *
     * @param socket  Datagram socket to use for sending.
     * @param dst     Inet address where the flow marker should be sent.
     * @param payload the marker
     */
    private void send(DatagramSocket socket, InetSocketAddress dst, @Nonnull String payload) {
        byte[] data = payload.getBytes(StandardCharsets.UTF_8);
        try {
            // throws IllegalArgumentException if dst is unresolved
            DatagramPacket p = new DatagramPacket(data, data.length, dst);
            socket.send(p);
        } catch (IOException e) {
            LOGGER.warn("Failed to send flow marker to {}: {}", dst, e.getMessage());
        } catch (RuntimeException e) {
            warnRateLimited("Failed to send flow marker to {}: {}", dst, e);
        }
    }

    /**
     * Log a warning, unless one was logged less than a minute ago.  Used for failures that
     * may repeat for every transfer.
     */
    private void warnRateLimited(String format, Object argument, RuntimeException e) {
        long now = clock.getAsLong();
        long last = lastWarningAt.get();
        if (now - last >= WARNING_INTERVAL_MILLIS && lastWarningAt.compareAndSet(last, now)) {
            LOGGER.warn(format, argument, e.toString());
            LOGGER.debug("Stack trace of the firefly failure:", e);
        }
    }

    /**
     * Send flow marker to the primary destination and optional configured collector.
     *
     * @param primaryDst Primary destination (based on flow/peer)
     * @param payload    the marker
     */
    private void sendToMultipleDestinations(InetSocketAddress primaryDst, @Nonnull String payload) {
        try (DatagramSocket socket = new DatagramSocket()) {
            send(socket, primaryDst, payload);
            InetSocketAddress collector = collectorAddress();
            if (collector != null && !collector.equals(primaryDst)) {
                send(socket, collector, payload);
            }
        } catch (IOException e) {
            LOGGER.warn("Failed to send flow marker: {}", e.getMessage());
        }
    }

    /**
     * Whether a door relays the data.  The pool's peer is then the door, which is responsible
     * for marking the flow between itself and the remote party.
     */
    private boolean isRelayed(ProtocolInfo protocolInfo) {
        return protocolInfo instanceof HttpProtocolInfo
              && ((HttpProtocolInfo) protocolInfo).isRelayed();
    }

    private boolean needMarker(ProtocolInfo protocolInfo) {

        switch (protocolInfo.getProtocol().toLowerCase()) {
            case "xrootd":
            case "http":
            case "https":
            case "remotehttpdatatransfer":
            case "remotehttpsdatatransfer":
                return true;
            default:
                return false;
        }
    }

    private String getApplication(ProtocolInfo protocolInfo) {
        // REVISIT: the application should come from protocol info
        return protocolInfo.getProtocol().toLowerCase();
    }

    /**
     * Determine experiment ID, initially from the ProtocolInfo (xroot/http), 
     * if that fails then fallback to the Subject's primary FQAN. 
     *
     * @param protocolInfo the ProtocolInfo object containing transfer-related metadata
     * @param subject the Subject representing the user or entity associated with the transfer
     * @return the experiment ID, or -1 if it cannot be determined
     */
    private OptionalInt getExperimentId(ProtocolInfo protocolInfo, Subject subject) {
        if (hasTransferTag(protocolInfo)) {
            try {
                int transferTag = Integer.parseInt(protocolInfo.getTransferTag());
                if (transferTag < MIN_VALID_TRANSFER_TAG || transferTag > MAX_VALID_TRANSFER_TAG) {
                    LOGGER.warn("Invalid integer range for transfer tag: {}", protocolInfo.getTransferTag());
                    return OptionalInt.empty();
                }
                // scitag = exp_id << 6 | act_id
                return OptionalInt.of(transferTag >> EXPERIMENT_ID_BIT_SHIFT);
            } catch (NumberFormatException e) {
                LOGGER.warn("Invalid transfer tag: {}", protocolInfo.getTransferTag());
                return OptionalInt.empty();
            }
        }

        var vo = Subjects.getPrimaryFqan(subject);
        if (vo == null) {
            return OptionalInt.empty();
        }

        String groupPath = vo.getGroup();
        if (groupPath == null || groupPath.isBlank()) {
            return OptionalInt.empty();
        }

        groupPath = groupPath.toLowerCase();
        String voName = FQAN_GROUP_SPLITTER.splitToList(groupPath).get(0);

        return voToExpId.containsKey(voName)
                ? OptionalInt.of(voToExpId.get(voName))
                : OptionalInt.empty();
    }

    private boolean isExcludedTransfer(InetSocketAddress remote, InetSocketAddress local) {
        InetAddress remoteAddress = remote.getAddress();
        InetAddress localAddress = local.getAddress();
        return remoteAddress != null && localAddress != null
              && localSubnet.test(remoteAddress)
              && localSubnet.test(localAddress);
    }

    private int getActivity(ProtocolInfo protocolInfo) {
        if (hasTransferTag(protocolInfo)) {
            // scitag = exp_id << 6 | act_id
            return Integer.parseInt(protocolInfo.getTransferTag()) & ACTIVITY_ID_MASK;
        } else {
            return DEFAULT_ACTIVITY_ID;
        }
    }

    private boolean hasTransferTag(ProtocolInfo protocolInfo) {
        String transferTag = protocolInfo.getTransferTag();
        return transferTag != null && !transferTag.isEmpty();
    }

    private void logSkippedMarker(String reason, InetSocketAddress src, InetSocketAddress dst,
          DataDirection direction, ProtocolInfo protocolInfo) {
        if (SCITAGS_LOGGER.isDebugEnabled()) {
            SCITAGS_LOGGER.debug(
                  "scitags event=marker-skip reason={} protocol={} source={} sourcePort={} destination={} destinationPort={} direction={} transferTag={}",
                  reason,
                  protocolInfo.getProtocol().toLowerCase(),
                  formatAddress(src),
                  formatPort(src),
                  formatAddress(dst),
                  formatPort(dst),
                  direction.name().toLowerCase(),
                  formatTransferTag(protocolInfo));
        }
    }

    private void logMarkerEvent(String event, InetSocketAddress src, InetSocketAddress dst,
            DataDirection direction,
            ProtocolInfo protocolInfo, int experimentId, int activityId, Double bytesRead,
            Double bytesWritten, InetSocketAddress fireflyDestination) {
        if (SCITAGS_LOGGER.isDebugEnabled()) {
            String classification = hasTransferTag(protocolInfo) ? "transfer-tag" : "fqan";
            if (bytesRead == null || bytesWritten == null) {
                SCITAGS_LOGGER.debug(
                      "scitags event=marker state={} protocol={} source={} sourcePort={} destination={} destinationPort={} direction={} transferTag={} experimentId={} activityId={} classifier={} fireflyDestination={} collector={}",
                      event,
                      protocolInfo.getProtocol().toLowerCase(),
                      formatAddress(src),
                      formatPort(src),
                      formatAddress(dst),
                      formatPort(dst),
                      direction.name().toLowerCase(),
                      formatTransferTag(protocolInfo),
                      experimentId,
                      activityId,
                      classification,
                      formatSocketAddress(fireflyDestination),
                      formatCollectorDestination());
            } else {
                SCITAGS_LOGGER.debug(
                      "scitags event=marker state={} protocol={} source={} sourcePort={} destination={} destinationPort={} direction={} transferTag={} experimentId={} activityId={} classifier={} bytesRead={} bytesWritten={} fireflyDestination={} collector={}",
                      event,
                      protocolInfo.getProtocol().toLowerCase(),
                      formatAddress(src),
                      formatPort(src),
                      formatAddress(dst),
                      formatPort(dst),
                      direction.name().toLowerCase(),
                      formatTransferTag(protocolInfo),
                      experimentId,
                      activityId,
                      classification,
                      bytesRead,
                      bytesWritten,
                      formatSocketAddress(fireflyDestination),
                      formatCollectorDestination());
            }
        }
    }

    private String formatSocketAddress(InetSocketAddress address) {
        return formatAddress(address) + ":" + formatPort(address);
    }

    private String formatCollectorDestination() {
        HostAndPort collector = fireflyCollector;
        if (collector == null) {
            return "-";
        }
        InetSocketAddress address = fireflyCollectorAddress;
        return address == null
              ? collector.getHost() + ":" + collector.getPortOrDefault(UDP_PORT)
              : formatAddress(address) + ":" + address.getPort();
    }

    private String formatTransferTag(ProtocolInfo protocolInfo) {
        String transferTag = protocolInfo.getTransferTag();
        return transferTag == null || transferTag.isEmpty() ? "-" : transferTag;
    }

    private String formatAddress(InetSocketAddress address) {
        if (address == null) {
            return "-";
        }

        InetAddress inetAddress = address.getAddress();
        return inetAddress == null ? address.getHostString() : toUriString(inetAddress);
    }

    private String formatPort(InetSocketAddress address) {
        return address == null ? "-" : Integer.toString(address.getPort());
    }

    private String toAFI(InetSocketAddress dst) {

        var addr = dst.getAddress();
        if (addr instanceof Inet6Address) {
            return "ipv6";
        } else if (addr instanceof Inet4Address) {
            return "ipv4";
        } else {
            throw new IllegalArgumentException("Illegal address type: " + addr.getClass());
        }
    }

    private class InetAdressPredicate implements Predicate<InetAddress> {

        private final InetAddress net;
        private final int mask;

        public InetAdressPredicate(String s) {

            String hostAndMask[] = s.split("/");
            checkArgument(hostAndMask.length < 3, "Invalid host specification: " + s);

            net = forString(hostAndMask[0]);
            int fullMask = net.getAddress().length * Byte.SIZE;
            if (hostAndMask.length == 1) {
                mask = fullMask;
            } else {
                mask = Integer.parseInt(hostAndMask[1]);
            }
            checkArgument(mask <= fullMask,
                  "Netmask can't be bigger than full mask " + fullMask);
        }

        @Override
        public boolean test(InetAddress inetAddress) {
            return IPMatcher.match(inetAddress, net, mask);
        }
    }
}
