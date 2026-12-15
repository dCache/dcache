SciTags Flow Marking (Firefly) in dCache
========================================

This document explains how SciTags (Firefly flow markers) are implemented in dCache.
It is written for two audiences:

- Site operators and advanced users who want to understand configuration and behavior.
- Developers who want to debug, validate, or extend the implementation.

## Scope and terminology

Within dCache, SciTags classification data is carried as a transfer tag string (`transferTag`) in
door-to-pool protocol info objects. The service that exchanges data with the remote party then
derives `experiment-id` and `activity-id` and emits a Firefly marker over UDP. That service is a
pool or, when a WebDAV door relays the data, the door.

In this document:

- "SciTag value" means the integer encoded by clients.
- "transferTag" means the dCache protocol field that carries that value as text.
- "Firefly marker" means the JSON payload emitted via syslog-formatted UDP packet.

## Fast operator summary

The behavior is:

1. The door extracts SciTags data from protocol-specific request metadata.
2. For HTTP-TPC, the active pool forwards the tag to the remote (passive) party, so both
   endpoints classify the transfer under the same SciTag.
3. The service that exchanges data with the remote party validates and decodes the value (or
   falls back to VO-to-experiment mapping via FQAN). That service is a pool; for data the door
   relays (uploads and downloads that are not redirected, and proxied third-party copies) it is
   the WebDAV door, and the pool then sends no marker.
4. dCache sends Firefly markers to:
   - the remote party's host on UDP 10514 (default), whatever the direction of the data, and
   - optionally, an additional configured collector.

Supported marker protocols:

- `xrootd`
- `http`
- `https`
- `remotehttpdatatransfer`
- `remotehttpsdatatransfer`

SciTag encoding follows:

$$
scitag = (experiment\_id << 6) \;|\; activity\_id
$$

$$
experiment\_id = scitag >> 6
$$

$$
activity\_id = scitag \& 0x3F
$$

Accepted SciTag value range in current implementation is `64..65535` (inclusive).

## End-user and operator configuration

Site-wide settings are in the dCache configuration defaults:

- `dcache.enable.firefly`
- `dcache.firefly.destination`
- `dcache.firefly.excludes`
- `dcache.firefly.vo-mapping`

Pools and WebDAV doors each have their own properties, which default to the site-wide values:
`pool.enable.firefly`, `pool.firefly.destination`, `pool.firefly.excludes`,
`pool.firefly.vo-mapping` and the corresponding `webdav.enable.firefly` and `webdav.firefly.*`
properties. Set these only where a service must differ from the rest of the site.

In addition, `pool.firefly.storage-statistics` controls whether pools include storage statistics
in end markers. The `storage-stats` section then holds:

| Key | Meaning |
|-----|---------|
| `bytes-transferred` | bytes moved by the mover |
| `connection-time` | duration of the transfer in milliseconds |
| `read-bw`, `write-bw` | mean disk read and write rate in bytes per second while the mover was reading or writing |
| `read-active`, `read-idle`, `write-active`, `write-idle` | time spent in, and between, disk reads and writes (ISO-8601 duration, or `"0"` if not measured) |
| `result-code` | return code of the transfer; `0` is success |
| `file-size` | size of the file in bytes; compare with `bytes-transferred` to recognise a partial transfer |
| `io-mode` | `write` if the pool received the file, `read` if it sent it |
| `queue-time` | time the request waited in the pool's mover queue, in milliseconds |
| `pool-name` | name of the pool that served the transfer |

Reference defaults: `skel/share/defaults/dcache.properties`, `skel/share/defaults/pool.properties`
and `skel/share/defaults/webdav.properties`.

Typical site configuration in `/etc/dcache/dcache.conf`:

```ini
dcache.enable.firefly=true

# Optional additional collector (host or host:port).
dcache.firefly.destination=us.scitags.org:10333

# Optional list of subnets to exclude from marker emission when BOTH endpoints are local.
dcache.firefly.excludes=10.0.0.0/8,192.168.0.0/16

# Fallback mapping when transferTag is missing (keys are lower-cased VO names).
dcache.firefly.vo-mapping=atlas:2,cms:3,lhcb:4,alice:5

# Include storage statistics in end markers.
pool.firefly.storage-statistics=true
```

Notes:

- If no destination is configured, markers are sent only to the remote party's host at UDP
  10514.
- If set, dCache sends an additional copy to that collector (unless it equals the primary destination).
  The collector's name is looked up repeatedly, so a collector that does not resolve at startup
  (for example because DNS is unavailable after a site power outage) does not stop markers from
  being sent, nor transfers from completing. See "Collector name resolution and send
  failures" below.
- Exclusion requires both the remote and the local address to match configured local subnets. This
does not depend on the direction of the data and therefore not on which end is reported as
source.
- When a WebDAV door relays data, the door sends the markers and the pool sends none. The
  door must therefore have firefly enabled for such transfers to be marked.
- Firefly settings may be given once for the whole site, or per service where a service must
  differ. `dcache.*` applies to pools and WebDAV doors, unless overridden by the service's own
  property.

### Migration from releases before the door-side markers

In earlier releases only pools sent markers and the properties were named after the pool:

| Before | Now |
|--------|-----|
| `pool.enable.firefly` | `dcache.enable.firefly` (still honored for pools) |
| `pool.firefly.destination` | `dcache.firefly.destination` (still honored for pools) |
| `pool.firefly.excludes` | `dcache.firefly.excludes` (still honored for pools) |
| `pool.firefly.vo-mapping` | `dcache.firefly.vo-mapping` (still honored for pools) |

`pool.*` keeps working, but it now only affects pools. A site that enabled marking with
`pool.enable.firefly=true` therefore no longer marks transfers that a WebDAV door relays. To
restore marking of those flows, either rename the property to `dcache.enable.firefly=true` (which
pools and doors then inherit) or additionally set `webdav.enable.firefly=true`. The same applies
to `destination`, `excludes` and `vo-mapping`: values given as `pool.firefly.*` are not
inherited by doors.

## Request-side extraction by protocol

### WebDAV / HTTP door path

For regular WebDAV requests, SciTag extraction is in
`modules/dcache-webdav/src/main/java/org/dcache/webdav/DcacheResourceFactory.java`.

Order of precedence is:

1. `SciTag` header (case-insensitive lookup)
2. `TransferHeaderSciTag` header (case-insensitive lookup)
3. `scitag.flow` query parameter

Blank values are ignored and treated as not present.

The resulting string is copied into `HttpProtocolInfo.setTransferTag(...)` and propagated to the pool.

### WebDAV Third-Party Copy (TPC)

For COPY/TPC, capture and forwarding are in
`modules/dcache-webdav/src/main/java/org/dcache/webdav/transfer/CopyFilter.java` and
`modules/dcache-webdav/src/main/java/org/dcache/webdav/transfer/RemoteTransferHandler.java`.

Behavior:

- `CopyFilter` captures `SciTag` and `TransferHeaderSciTag` request headers.
- Missing or blank header values are normalized to sentinel `-` for request attributes.
- Pool transferTag precedence is:
  1. `SciTag`
  2. `TransferHeaderSciTag`
  3. empty string
- `RemoteTransferHandler` copies this into
  `RemoteHttpDataTransferProtocolInfo` / `RemoteHttpsDataTransferProtocolInfo` via `setTransferTag(...)`.

#### Propagation to the remote (passive) party

The active pool sends the transfer tag to the remote endpoint of an HTTP-TPC transfer, so
that the passive side can classify the flow and record the same `transferTag` in its billing
records (for example, the `Http`/`Https` mover records in the Kafka stream).

Implementation: `modules/dcache/src/main/java/org/dcache/pool/movers/RemoteHttpDataTransferProtocol.java`.
`RemoteHttpDataTransferProtocol#addHeadersToRequest(...)` adds an outbound `SciTag` request
header carrying `RemoteHttpDataTransferProtocolInfo.getTransferTag()` to every request the
pool issues to the remote party (GET, PUT, HEAD and DELETE, including retries and redirects).

Behavior:

- The header is only added when a transfer tag is set (empty or missing tags are not sent).
- If the client already supplied an explicit `SciTag` header via `TransferHeaderSciTag`, the
  original header is forwarded unchanged and no extra tag is added.
- Because all requests for a transfer are built through the same method, the remote party sees
  the same tag for the whole transfer.

This is an automatic, per-transfer behavior with no site configuration. It has no effect on
transfers that do not carry a tag.

### XRootD door path

XRootD extraction is in
`modules/dcache-xrootd/src/main/java/org/dcache/xrootd/door/XrootdTransfer.java`.

Behavior:

- transferTag is read from opaque parameter `scitag.flow`.
- Missing parameter yields empty string.
- Value is copied into `XrootdProtocolInfo.setTransferTag(...)`.

Door call-site: `XrootdDoor.createTransfer(...)` constructs `XrootdTransfer`, and
`XrootdTransfer` handles SciTag extraction and propagation into protocol info.

### Important validation boundary

Door code captures and propagates tag values; numeric validation of SciTags happens in
`TransferLifeCycle`, which runs in the pool and, for data relayed by a WebDAV door, in the door.
The error messages and loggers are therefore the same in both cases.

## Client examples

### Compute a SciTag value

Example for `experiment-id=2` and `activity-id=1`:

$$
scitag = (2 << 6) | 1 = 129
$$

### WebDAV / HTTP request

```bash
curl -H "SciTag: 129" "https://dcache.example.org/pnfs/example.org/data/file.dat"
```

### WebDAV query fallback

```bash
curl "https://dcache.example.org/pnfs/example.org/data/file.dat?scitag.flow=129"
```

### XRootD request

```bash
xrdcp "root://dcache.example.org//pnfs/example.org/data/file.dat?scitag.flow=129" /tmp/file.dat
```

## Pool-side lifecycle and marker emission

Core implementation:

- `modules/dcache/src/main/java/org/dcache/pool/movers/TransferLifeCycle.java`

The pool emits markers on transfer start/end with guard checks:

1. Firefly enabled.
2. Data is not relayed by a door (`HttpProtocolInfo.isRelayed()`).
3. Not excluded by local subnet rules.
4. Protocol supported.
5. Experiment ID resolvable (from transferTag or VO fallback).

If any check fails, marker emission is skipped.

### Start marker invocation path

Current invocation is from:

- `modules/dcache/src/main/java/org/dcache/pool/movers/NettyTransferService.java`

When a client connects to the mover, `NettyTransferService` calls
`transferLifeCycle.onStart(...)` with:

- the remote endpoint of that connection,
- the pool's endpoint of that connection,
- the direction of the data: inbound if the mover writes the file, outbound if it reads it.

`TransferLifeCycle` turns these into the source and destination of the flow (see
"Source and destination" below).

### End marker invocation path

Current invocation is from:

- `modules/dcache/src/main/java/org/dcache/pool/classic/DefaultPostTransferService.java`

`DefaultPostTransferService.sendFinished(...)`:

- uses the mover's remote endpoint, or else
  `((IpProtocolInfo) mover.getProtocolInfo()).getSocketAddress()`, as the remote endpoint,
- uses `mover.getLocalEndpoint()` as the local endpoint when available,
- otherwise tries `deriveLocalEndpoint(remoteEndpoint)` via `NetworkUtils.getLocalAddress(...)`,
- takes the direction from the mover: one that created the file received the data,
- calls `transferLifeCycle.onEnd(...)` when either direct or derived local endpoint is available,
- logs structured skip reasons when end-marker invocation cannot proceed.

### Collector name resolution and send failures

Firefly markers are best effort. A failure to build or send one never fails a transfer: the mover
runs normally, the door is told the outcome, and the billing record is written.

The host name in `dcache.firefly.destination` (or the service-specific
`pool.firefly.destination` / `webdav.firefly.destination`) is not resolved only once at startup.
Instead it is looked up again from a background thread:

- every minute while it does not resolve, so a service that starts before DNS is available
  begins sending markers to the collector as soon as the name resolves, without a restart;
- every ten minutes once it does resolve, so a change of the collector's address (for example
  because the name is a CNAME) is followed.

No transfer waits for these lookups. Until the name resolves, markers are sent only to the
remote party's host, and the collector copy is omitted. If a later lookup fails, the last
address that resolved successfully continues to be used.

Emission is reported so that a misconfiguration is visible without flooding the log:

- a name that does not resolve is logged as a WARN once, and again as INFO when it resolves;
- an address change of the collector is logged as INFO;
- failures while sending a marker are logged as WARN at most once per minute. The stack trace is
  available at DEBUG level for that class.

A collector configured without a port uses UDP port 10514.

### Developer note on service paths

On pools, `TransferLifeCycle.onStart(...)` is called from `NettyTransferService` and, for
HTTP-TPC, from `RemoteHttpDataTransferProtocol`.
`TransferLifeCycle.onEnd(...)` is invoked from `DefaultPostTransferService` when a local
endpoint is available from the mover or can be derived from the remote endpoint.

## Door-side marker emission

When a WebDAV door relays data, the flow that crosses the site boundary is between the door and
the remote party. The pool only sees the door, so it sends no marker; the door marks the flow
instead, using its own `TransferLifeCycle` instance configured by the `webdav.enable.firefly` and
`webdav.firefly.*` properties.

This applies to:

- Uploads and downloads when the door does not redirect the client
  (`webdav.redirect.on-write=false`, `webdav.redirect.on-read=false`). The marker describes the
  client's connection to the door, as reported by the HTTP request. The application is `http` or
  `https`, depending on how the client connected to the door.
  Implementation: `DcacheResourceFactory.HttpTransfer`.
- Third-party copies that the door proxies. The marker describes the door's connection to the
  remote server, as established by the HTTP client, after any redirection. The application is
  `remotehttpdatatransfer` or `remotehttpsdatatransfer`, as for a third-party copy made by a pool.
  Implementation: `RemoteTransferHandler.RemoteTransfer`.

In both cases the source is the supplier of the data (see "Source and destination" below): the
remote endpoint for uploads and pulls, the door's endpoint for downloads and pushes. End
markers report the number of bytes the door relayed, and do not contain storage statistics, since
the door has no pool-level storage accounting for that data. `pool.firefly.storage-statistics`
therefore has no effect on markers sent by a door.

The door applies the same guard checks as a pool, including the exclusion rules: no marker is
sent when both the door's endpoint and the remote endpoint are inside the configured excluded
networks. Because the door marks the flow, the internal pool-to-door connection is not marked;
this is why markers for relayed transfers no longer report the door's internal address with
port 0.

## Classification logic

Classification is implemented in `TransferLifeCycle` as follows.

### transferTag path (preferred)

- Parse `protocolInfo.getTransferTag()` as integer.
- Reject values outside `64..65535`.
- Decode:
  - experiment-id = `transferTag >> 6`
  - activity-id = `transferTag & 0x3F`

### FQAN fallback path

If transferTag is empty/missing:

- read primary FQAN from subject,
- get group path,
- lowercase,
- split on first `/` boundary,
- map first segment (VO name) via the service's `vo-mapping` property (`pool.firefly.vo-mapping`
  or `webdav.firefly.vo-mapping`).

Fallback activity-id defaults to `1`.

### Exclusion logic

The service's `excludes` property (`pool.firefly.excludes` or `webdav.firefly.excludes`) builds an
OR-combined subnet predicate.
Transfer is excluded only when both the remote and the local address match excluded subnets.
The test is applied to the two ends of the connection, not to the reported source and
destination, so it is unaffected by the direction of the data.

## Firefly payload details

Payload builder:

- `modules/dcache/src/main/java/org/dcache/net/FlowMarker.java`

Marker wire format:

- syslog header prefix: `<134>1 ... dCache - firefly-json - `
- followed by JSON body

Main JSON sections:

- `version`
- `flow-lifecycle` with `state`, `start-time`, optional `end-time`, `current-time`
- `flow-id` with AFI, IPs, ports, and protocol
- `context` with `experiment-id`, `activity-id`, and `application`: the transfer protocol
  followed by the dCache release that sent the firefly, e.g. `https dCache/11.2.10`; just
  `dCache/<release>` when the protocol is not known
- `usage` (`received`, `sent`)
- optional `storage-stats` when `pool.firefly.storage-statistics=true`

### Source and destination

The source of the flow is the supplier of the data, as in XRootD's fireflies:

| Transfer | `src` | `dst` |
|----------|-------|-------|
| Upload, third-party pull | remote party | dCache node (pool or door) |
| Download, third-party push | dCache node (pool or door) | remote party |

Both ends of a transfer between two dCache instances therefore report the same `flow-id`.

`usage` is counted from the side of the source: `sent` is the number of bytes the source sent
to the destination, that is the data of the transfer, and `received` is the number of bytes it
received from the destination.

Independently of the direction, the firefly is sent to the remote party, the syslog header
carries the host name of the dCache node, and the excludes apply when both the remote and
the local address are inside the configured subnets.

Earlier dCache versions always reported the remote party as `src` and the dCache node as
`dst`, and counted `usage` from the side of the dCache node. Their `context.application` is
the protocol alone, without `dCache/<release>`, which lets a consumer tell the two conventions
apart.

For end markers sent by a pool, `end-time` is the time the transfer finished and
`start-time` is derived as `end-time - max(connectionTime, 0)`.

Test schema file:

- `modules/dcache/src/test/resources/org/dcache/net/firefly.schema.json`

## Logging and debugging

SciTags debug logging uses dedicated logger `org.dcache.scitags` with structured key/value
messages. This includes request capture at doors, start-abort diagnostics, end-path skip/invoke
decisions, and marker send/skip events.

Relevant class loggers are:

- `org.dcache.scitags` (DEBUG): structured SciTags lifecycle/request/marker diagnostics.
- `org.dcache.pool.movers.TransferLifeCycle` (WARN): invalid transferTag values,
  invalid VO mapping entries, an unresolvable collector, and marker send failures. Repeat
  warnings of the same kind are limited to one per minute; the stack traces of these failures
  are logged at DEBUG level for this logger.

Example:

```
   admin > log set stdout org.dcache.scitags DEBUG
```

### Enabling debug output for SciTags-related classes

Because dCache uses `CellThresholdFilter`, adding a logger alone is insufficient.
You typically need both:

1. logger entry
2. matching threshold entry inside `CellThresholdFilter`

Template example for `/etc/dcache/logback.xml`:

```xml
<logger name="org.dcache.scitags" level="DEBUG"/>

<turboFilter class="dmg.util.logback.CellThresholdFilter">
  ...
  <threshold>
    <logger>org.dcache.scitags</logger>
    <level>debug</level>
  </threshold>
  ...
</turboFilter>
```

Reference template with `CellThresholdFilter`: `skel/etc/logback.xml`.

### Useful structured message patterns

Look for:

- `scitags event=request ... tagSource=... transferTag=...`
- `scitags lifecycle=start abort reason=interrupted ...`
- `scitags lifecycle=start abort reason=execution-failed ...`
- `scitags lifecycle=end skip reason=...`
- `scitags lifecycle=end invoke ...`
- `scitags event=marker-skip reason=...`
- `scitags event=marker state=start ...`
- `scitags event=marker state=end ... bytesRead=... bytesWritten=...`

Marker skip conditions now carry explicit `reason=` codes in structured debug messages. Marker
events and skips also report `source=`, `destination=` and `direction=` (`inbound` or `outbound`),
where source and destination follow the convention described in "Source and destination".
`bytesRead` and `bytesWritten` stay as the mover reports them, counted from the side of the
dCache node, and are not swapped with the direction.

### Packet-level verification

On the pool host, verify UDP emission (example):

```bash
tcpdump -nn -i any udp port 10514
```

If a collector destination is configured, also verify traffic to the collector host/port.

## Developer extension guide

### Add a new protocol to SciTags

Minimum steps:

1. Door-side: extract and set `transferTag` in that protocol's `ProtocolInfo`.
2. Pool-side: ensure `TransferLifeCycle.needMarker(...)` recognizes the protocol name.
3. Lifecycle hooks: confirm start and end invocation paths are wired for that mover service.
4. Tests: add/adjust unit and integration tests.

### Change SciTag validation or encoding

Edit in `TransferLifeCycle`:

- `MIN_VALID_TRANSFER_TAG`
- `MAX_VALID_TRANSFER_TAG`
- bit decode constants (`EXPERIMENT_ID_BIT_SHIFT`, `ACTIVITY_ID_MASK`)

Then update/extend tests in:

- `modules/dcache/src/test/java/org/dcache/pool/movers/TransferLifeCycleTest.java`

### Change header precedence or WebDAV behavior

Edit:

- `DcacheResourceFactory.HttpTransfer.readTransferTag(...)`
- `CopyFilter.transferTagForPool(...)`

And update:

- tests under `modules/dcache-webdav/src/test/java/org/dcache/webdav/`
- tests under `modules/dcache-webdav/src/test/java/org/dcache/webdav/transfer/`

### Extend payload content

Edit:

- `FlowMarker.FlowMarkerBuilder`

Then update schema and tests accordingly.

## Existing tests relevant to SciTags

- `TransferLifeCycleTest`
  - accepts minimum valid tag (`64`)
  - rejects below-range values (`63`)
  - verifies slash-prefixed FQAN mapping
  - verifies exclusion behavior

WebDAV unit coverage includes case-insensitive SciTag header lookup in:

- `modules/dcache-webdav/src/test/java/org/dcache/webdav/DcacheResourceFactoryTest.java`

There is no dedicated unit test that exercises full `HttpTransfer.readTransferTag(...)`
precedence end-to-end.

## Source map (quick navigation)

- Pool marker logic: `modules/dcache/src/main/java/org/dcache/pool/movers/TransferLifeCycle.java`
- Marker start hook: `modules/dcache/src/main/java/org/dcache/pool/movers/NettyTransferService.java`
- Marker end hook: `modules/dcache/src/main/java/org/dcache/pool/classic/DefaultPostTransferService.java`
- HTTP/WebDAV extraction: `modules/dcache-webdav/src/main/java/org/dcache/webdav/DcacheResourceFactory.java`
- WebDAV TPC forwarding: `modules/dcache-webdav/src/main/java/org/dcache/webdav/transfer/CopyFilter.java`
- Remote HTTP TPC propagation:
  `modules/dcache-webdav/src/main/java/org/dcache/webdav/transfer/RemoteTransferHandler.java`
- Remote HTTP TPC outbound SciTag header:
  `modules/dcache/src/main/java/org/dcache/pool/movers/RemoteHttpDataTransferProtocol.java`
- XRootD extraction: `modules/dcache-xrootd/src/main/java/org/dcache/xrootd/door/XrootdTransfer.java`
- XRootD transfer creation call-site: `modules/dcache-xrootd/src/main/java/org/dcache/xrootd/door/XrootdDoor.java`
- Flow marker payload builder: `modules/dcache/src/main/java/org/dcache/net/FlowMarker.java`
- Pool defaults: `skel/share/defaults/pool.properties`
- Lifecycle bean wiring: `modules/dcache/src/main/resources/org/dcache/pool/classic/pool.xml`
- Logback template with threshold filter: `skel/etc/logback.xml`
