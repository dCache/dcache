package org.dcache.net;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.stream.Collectors;
import org.dcache.net.FlowMarker.FlowMarkerBuilder;
import org.dcache.util.Version;
import org.everit.json.schema.Schema;
import org.everit.json.schema.ValidationException;
import org.everit.json.schema.loader.SchemaLoader;
import org.json.JSONObject;
import org.json.JSONTokener;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

public class FlowMarkerTest {

    private static Schema SCHEMA;

    @BeforeClass
    public static void init() throws IOException {

        try (InputStream is = Thread.currentThread().getContextClassLoader()
              .getResourceAsStream("org/dcache/net/firefly.schema.json")) {

            JSONObject rawSchema = new JSONObject(new JSONTokener(is));
            SCHEMA = SchemaLoader.builder()
                  .schemaJson(rawSchema)
                  .draftV7Support()
                  .build().load().build(); // Wow!
        }
    }

    @Test(expected = IllegalArgumentException.class)
    public void shouldFailWithIncorrectState() {
        new FlowMarkerBuilder()
              .build("foo");
    }


    @Test(expected = IllegalArgumentException.class)
    public void shouldFailWithIncorrectProtocol() {
        new FlowMarkerBuilder()
              .withProtocol("foo");
    }

    @Test(expected = IllegalArgumentException.class)
    public void shouldFailWithIncorrectAFI() {
        new FlowMarkerBuilder()
              .withAFI("foo");
    }

    @Test
    public void shouldAcceptFullyBuildStartMarker() {
        var data = new FlowMarkerBuilder()
              .withStartedAt(Instant.now())
              .withExperimentId(2)
              .withActivityId(1)
              .withApplication("curl")
              .withProtocol("tcp")
              .withAFI("ipv4")
              .withDestination(new InetSocketAddress(InetAddress.getLoopbackAddress(), 1234))
              .withSource(new InetSocketAddress(InetAddress.getLoopbackAddress(), 5678))
              .build("start");

        assertFirefly(data);
    }

    @Test
    public void shouldAcceptFullyBuildEndMarker() {
        var data = new FlowMarkerBuilder()
              .withStartedAt(Instant.now())
              .withFinishedAt(Instant.now())
              .withExperimentId(2)
              .withActivityId(1)
              .withApplication("curl")
              .withProtocol("tcp")
              .withAFI("ipv4")
              .withDestination(new InetSocketAddress(InetAddress.getLoopbackAddress(), 1234))
              .withSource(new InetSocketAddress(InetAddress.getLoopbackAddress(), 5678))
              .build("end");

        assertFirefly(data);
    }

    @Test
    public void shouldAcceptFullyBuildOngoingMarker() {
        var data = new FlowMarkerBuilder()
              .withStartedAt(Instant.now())
              .withExperimentId(2)
              .withActivityId(1)
              .withApplication("curl")
              .withProtocol("tcp")
              .withAFI("ipv4")
              .withDestination(new InetSocketAddress(InetAddress.getLoopbackAddress(), 1234))
              .withSource(new InetSocketAddress(InetAddress.getLoopbackAddress(), 5678))
              .build("ongoing");

        assertFirefly(data);
    }

    @Test
    public void shouldAppendDcacheReleaseToApplication() {
        var data = new FlowMarkerBuilder()
              .withStartedAt(Instant.now())
              .withExperimentId(2)
              .withActivityId(1)
              .withApplication("curl")
              .withProtocol("tcp")
              .withAFI("ipv4")
              .withDestination(new InetSocketAddress(InetAddress.getLoopbackAddress(), 1234))
              .withSource(new InetSocketAddress(InetAddress.getLoopbackAddress(), 5678))
              .build("start");

        assertFirefly(data);
        var json = new JSONObject(data.substring(data.indexOf("{")));
        assertEquals("curl dCache/" + Version.of(FlowMarker.class).getVersion(),
              json.getJSONObject("context").getString("application"));
        assertFalse(json.has("dcache-version"));
    }

    @Test
    public void shouldReportDcacheReleaseAsApplicationWithoutProtocol() {
        var data = new FlowMarkerBuilder()
              .withStartedAt(Instant.now())
              .withExperimentId(2)
              .withActivityId(1)
              .withProtocol("tcp")
              .withAFI("ipv4")
              .withDestination(new InetSocketAddress(InetAddress.getLoopbackAddress(), 1234))
              .withSource(new InetSocketAddress(InetAddress.getLoopbackAddress(), 5678))
              .build("start");

        assertFirefly(data);
        var json = new JSONObject(data.substring(data.indexOf("{")));
        assertEquals("dCache/" + Version.of(FlowMarker.class).getVersion(),
              json.getJSONObject("context").getString("application"));
    }

    @Test(expected = AssertionError.class)
    public void shouldFailWithEmptyMarker() {
        var data = new FlowMarkerBuilder()
              .build("start");

        assertFirefly(data);
    }

    @Test
    public void shouldUseConfiguredHostnameNotSourceAddress() {
        var data = new FlowMarkerBuilder()
              .withStartedAt(Instant.now())
              .withExperimentId(2)
              .withActivityId(1)
              .withApplication("curl")
              .withProtocol("tcp")
              .withAFI("ipv4")
              .withHostname("pool.example.org")
              .withDestination(new InetSocketAddress("198.51.100.55", 1234))
              .withSource(new InetSocketAddress("203.0.113.20", 5678))
              .build("start");

        assertFirefly(data);
        assertEquals("pool.example.org", syslogHostname(data));
    }

    @Test
    public void shouldUseNilValueWhenHostnameNotSet() {
        var data = new FlowMarkerBuilder()
              .withStartedAt(Instant.now())
              .withExperimentId(2)
              .withActivityId(1)
              .withApplication("curl")
              .withProtocol("tcp")
              .withAFI("ipv4")
              .withDestination(new InetSocketAddress("198.51.100.55", 1234))
              .withSource(new InetSocketAddress("203.0.113.20", 5678))
              .build("start");

        assertFirefly(data);
        assertEquals("-", syslogHostname(data));
    }

    /**
     * Extract the HOSTNAME field from an RFC 5424 header:
     * {@code <PRI>VERSION TIMESTAMP HOSTNAME APP-NAME PROCID MSGID SD MSG}.
     */
    private static String syslogHostname(String firefly) {
        return firefly.split(" ", 4)[2];
    }

    private void assertFirefly(String firefly) {
        assertTrue(firefly.contains("dCache - firefly-json -"));
        assertTrue(firefly.contains("<134>1"));
        var json = new JSONObject(firefly.substring(firefly.indexOf("{")));
        try {
            SCHEMA.validate(json);
        } catch (ValidationException e) {
            var msg = e.getCausingExceptions().stream()
                  .map(ValidationException::getMessage)
                  .collect(Collectors.joining(","));

            Assert.fail(e.getMessage() + " : " + msg);
        }
    }
}