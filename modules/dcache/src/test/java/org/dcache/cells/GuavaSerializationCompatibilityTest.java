/* dCache - http://www.dcache.org/
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 */
package org.dcache.cells;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import com.google.common.collect.ImmutableMap;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.junit.Test;

public class GuavaSerializationCompatibilityTest {

    private static final String PREVIOUS_GUAVA_PROPERTY = "dcache.test.guava.previousJar";
    private static final String VEHICLE_CLASS =
          "diskCacheV111.vehicles.RemoteHttpDataTransferProtocolInfo";

    @Test
    public void shouldRoundTripVehicleHeadersAcrossGuavaVersions() throws Exception {
        Path previousGuava = previousGuavaJar();
        URL currentGuava = currentGuavaJar(previousGuava);

        try (URLClassLoader oldLoader = loader(previousGuava.toUri().toURL());
             URLClassLoader newLoader = loader(currentGuava)) {
            Object vehicle = newVehicle(oldLoader);
            Object inNewVersion = roundTrip(vehicle, newLoader);
            assertHeaders(inNewVersion);

            Object backInOldVersion = roundTrip(inNewVersion, oldLoader);
            assertHeaders(backInOldVersion);
        }
    }

    @Test
    public void shouldRoundTripBloomFilterAcrossGuavaVersions() throws Exception {
        Path previousGuava = previousGuavaJar();
        URL currentGuava = currentGuavaJar(previousGuava);

        try (URLClassLoader oldLoader = loader(previousGuava.toUri().toURL());
             URLClassLoader newLoader = loader(currentGuava)) {
            Class<?> oldBloomFilter = Class.forName("com.google.common.hash.BloomFilter", true,
                  oldLoader);
            Class<?> oldFunnel = Class.forName("com.google.common.hash.Funnel", true, oldLoader);
            Object funnel = stringFunnel(oldLoader);
            Object filter = oldBloomFilter.getMethod("create", oldFunnel, long.class)
                  .invoke(null, funnel, 100L);
            oldBloomFilter.getMethod("put", Object.class).invoke(filter, "member-from-old");

            Object inNewVersion = roundTrip(filter, newLoader);
            Class<?> newBloomFilter = inNewVersion.getClass();
            assertTrue((Boolean) newBloomFilter.getMethod("mightContain", Object.class)
                  .invoke(inNewVersion, "member-from-old"));
            newBloomFilter.getMethod("put", Object.class).invoke(inNewVersion, "member-from-new");

            Object backInOldVersion = roundTrip(inNewVersion, oldLoader);
            assertTrue((Boolean) oldBloomFilter.getMethod("mightContain", Object.class)
                  .invoke(backInOldVersion, "member-from-old"));
            assertTrue((Boolean) oldBloomFilter.getMethod("mightContain", Object.class)
                  .invoke(backInOldVersion, "member-from-new"));
        }
    }

    @Test
    public void shouldRejectCurrentGuavaAsPreviousVersion() throws Exception {
        Path currentGuava = Path.of(ImmutableMap.class.getProtectionDomain().getCodeSource()
              .getLocation().toURI());

        AssertionError failure = assertThrows(AssertionError.class,
              () -> currentGuavaJar(currentGuava));
        assertEquals("Previous and current Guava artifacts must differ", failure.getMessage());
    }

    private static URL currentGuavaJar(Path previousGuava) throws Exception {
        URL currentGuava = ImmutableMap.class.getProtectionDomain().getCodeSource().getLocation();
        assertTrue("Previous and current Guava artifacts must differ",
              Files.mismatch(previousGuava, Path.of(currentGuava.toURI())) != -1);
        return currentGuava;
    }

    private static Path previousGuavaJar() {
        String configuredPath = System.getProperty(PREVIOUS_GUAVA_PROPERTY);
        assumeTrue("Set -D" + PREVIOUS_GUAVA_PROPERTY + " to run compatibility tests",
              configuredPath != null);

        Path path = Path.of(configuredPath);
        assertTrue("Previous Guava jar does not exist: " + path, Files.isRegularFile(path));
        return path;
    }

    private static URLClassLoader loader(URL guavaJar) throws Exception {
        URLClassLoader loader = new URLClassLoader(classpathWithGuava(guavaJar),
              ClassLoader.getPlatformClassLoader());
        try {
            Class<?> immutableMap = Class.forName("com.google.common.collect.ImmutableMap", true,
                  loader);
            assertEquals(guavaJar, immutableMap.getProtectionDomain().getCodeSource().getLocation());
            return loader;
        } catch (Exception | Error e) {
            loader.close();
            throw e;
        }
    }

    private static URL[] classpathWithGuava(URL guavaJar) throws Exception {
        String classpath = System.getProperty("surefire.test.class.path",
              System.getProperty("java.class.path"));
        List<URL> urls = new ArrayList<>();
        boolean replacedGuava = false;

        for (String entry : classpath.split(Pattern.quote(File.pathSeparator))) {
            Path path = Path.of(entry);
            String name = path.getFileName().toString();
            if (name.startsWith("guava-") && name.endsWith(".jar")) {
                if (!replacedGuava) {
                    urls.add(guavaJar);
                    replacedGuava = true;
                }
            } else {
                urls.add(path.toUri().toURL());
            }
        }

        assertTrue("Guava jar is absent from the test classpath", replacedGuava);
        return urls.toArray(URL[]::new);
    }

    private static Object newVehicle(ClassLoader loader) throws Exception {
        Class<?> immutableMap = Class.forName("com.google.common.collect.ImmutableMap", true,
              loader);
        Object headers = immutableMap.getMethod("of", Object.class, Object.class)
              .invoke(null, "X-Compatibility-Test", "preserved");
        Class<?> vehicle = Class.forName(VEHICLE_CLASS, true, loader);
        return vehicle.getConstructor(String.class, int.class, int.class, InetSocketAddress.class,
                    String.class, boolean.class, immutableMap, List.class)
              .newInstance("http", 1, 0, new InetSocketAddress("127.0.0.1", 80),
                    "http://localhost/file", false, headers, List.of());
    }

    private static Object stringFunnel(ClassLoader loader) throws Exception {
        Class<?> funnels = Class.forName("com.google.common.hash.Funnels", true, loader);
        return funnels.getMethod("stringFunnel", java.nio.charset.Charset.class)
              .invoke(null, StandardCharsets.UTF_8);
    }

    private static void assertHeaders(Object vehicle) throws Exception {
        Map<?, ?> headers = (Map<?, ?>) vehicle.getClass().getMethod("getHeaders").invoke(vehicle);
        assertEquals(Map.of("X-Compatibility-Test", "preserved"), headers);
    }

    private static Object roundTrip(Object value, ClassLoader targetLoader) throws Exception {
        byte[] serialized;
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
             ObjectOutputStream output = new ObjectOutputStream(bytes)) {
            output.writeObject(value);
            output.flush();
            serialized = bytes.toByteArray();
        }

        try (ByteArrayInputStream bytes = new ByteArrayInputStream(serialized);
             ObjectInputStream input = new ObjectInputStream(bytes) {
                 @Override
                 protected Class<?> resolveClass(ObjectStreamClass descriptor)
                       throws IOException, ClassNotFoundException {
                     return Class.forName(descriptor.getName(), false, targetLoader);
                 }
             }) {
            return input.readObject();
        }
    }
}
