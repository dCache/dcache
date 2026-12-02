package dmg.cells.nucleus;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.Before;
import org.junit.Test;

public class CellRoutingTableTest {


    private CellRoutingTable routingTable;

    @Before
    public void setUp() {
        routingTable = new CellRoutingTable();
    }

    @Test
    public void testAddRoute() {

        CellAddressCore gateway = new CellAddressCore("gw", "core");
        CellRoute route = new CellRoute("cell-A", gateway, Optional.empty(), CellRoute.QUEUE);

        routingTable.add(route);

        assertEquals(1, routingTable.getRoutingList().length);
    }

    @Test
    public void testDeleteRoute() {

        CellAddressCore gateway = new CellAddressCore("gw", "core");
        CellRoute route = new CellRoute("cell-A", gateway, Optional.empty(), CellRoute.QUEUE);

        routingTable.add(route);
        routingTable.delete(route);
        assertEquals(0, routingTable.getRoutingList().length);
    }

    @Test
    public void testDeleteGateway() {

        CellAddressCore gateway = new CellAddressCore("gw", "core");
        CellRoute route = new CellRoute("cell-A", gateway, Optional.empty(), CellRoute.QUEUE);

        routingTable.add(route);
        routingTable.delete(gateway);
        assertEquals(0, routingTable.getRoutingList().length);
    }

    @Test
    public void testFindRoute() {

        CellAddressCore gateway = new CellAddressCore("gw", "core");
        CellRoute route = new CellRoute("cell-A", gateway, Optional.empty(), CellRoute.QUEUE);

        routingTable.add(route);
        route = routingTable.find(new CellAddressCore("cell-A"), Optional.empty(), true);
        assertNotNull(route);
    }

    @Test
    public void testNonExistingRoute() {

        CellAddressCore gateway = new CellAddressCore("gw", "core");
        CellRoute route = new CellRoute("cell-A", gateway, Optional.empty(), CellRoute.QUEUE);

        routingTable.add(route);
        route = routingTable.find(new CellAddressCore("cell-B"), Optional.empty(), true);
        assertNull(route);
    }

    @Test
    public void testMultipleRoutesForQueue() {

        CellAddressCore gateway1 = new CellAddressCore("gw-1", "core-1");
        CellAddressCore gateway2 = new CellAddressCore("gw-2", "core-2");
        CellRoute route1 = new CellRoute("cell-A", gateway1, Optional.empty(), CellRoute.QUEUE);
        CellRoute route2 = new CellRoute("cell-A", gateway2, Optional.empty(), CellRoute.QUEUE);

        routingTable.add(route1);
        routingTable.add(route2);

        Set<CellRoute> alternatives = IntStream.range(0, 2)
              .mapToObj(i -> selectQueueRoute(new CellAddressCore("cell-A"), Optional.empty(),
                    true, i, 2))
              .collect(Collectors.toSet());

        assertEquals(Set.of(route1, route2), alternatives);
    }

    @Test
    public void testMultipleRoutesForDefault() {

        CellAddressCore gateway1 = new CellAddressCore("gw-1", "core-1");
        CellAddressCore gateway2 = new CellAddressCore("gw-2", "core-2");
        CellRoute route1 = new CellRoute(null, gateway1, Optional.empty(), CellRoute.DEFAULT);
        CellRoute route2 = new CellRoute(null, gateway2, Optional.empty(), CellRoute.DEFAULT);

        routingTable.add(route1);
        routingTable.add(route2);

        Map<String, Long> alternativeRoutes = IntStream
              .generate(() -> 1)
              .limit(10)
              .mapToObj(
                    i -> routingTable.find(new CellAddressCore("cell-A"), Optional.empty(), true))
              .map(r -> r.getTarget())
              .map(t -> t.toString())
              .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

        assertEquals(1, alternativeRoutes.size());
    }

    @Test
    public void testNoDefaultRoute() {

        CellAddressCore gateway = new CellAddressCore("gw", "core");
        CellRoute route = new CellRoute("cell-A", gateway, Optional.empty(), CellRoute.QUEUE);

        routingTable.add(route);
        assertFalse(routingTable.hasDefaultRoute());
    }

    @Test
    public void testAddDefaultRoute() {

        CellAddressCore gateway = new CellAddressCore("gw", "core");
        CellRoute route = new CellRoute(null, gateway, Optional.empty(), CellRoute.DEFAULT);

        routingTable.add(route);
        assertTrue(routingTable.hasDefaultRoute());
    }


    @Test
    public void testMultipleRoutesDefaultWithZone() {

        CellAddressCore gateway1 = new CellAddressCore("gw-1", "core-1");
        CellAddressCore gateway2 = new CellAddressCore("gw-2", "core-2");
        CellRoute route1 = new CellRoute(null, gateway1, Optional.of("zone-A"), CellRoute.DEFAULT);
        CellRoute route2 = new CellRoute(null, gateway2, Optional.of("zone-B"), CellRoute.DEFAULT);

        routingTable.add(route1);
        routingTable.add(route2);

        route1 = routingTable.find(new CellAddressCore("cell-B"), Optional.of("zone-A"), true);
        assertEquals("zone-A", route1.getZone().get());

        route2 = routingTable.find(new CellAddressCore("cell-B"), Optional.of("zone-B"), true);
        assertEquals("zone-B", route2.getZone().get());
    }

    @Test
    public void testMultipleRoutesDefaultNoZone() {

        CellAddressCore gateway1 = new CellAddressCore("gw-1", "core-1");
        CellAddressCore gateway2 = new CellAddressCore("gw-2", "core-2");
        CellRoute route1 = new CellRoute(null, gateway1, Optional.empty(), CellRoute.DEFAULT);
        CellRoute route2 = new CellRoute(null, gateway2, Optional.empty(), CellRoute.DEFAULT);

        routingTable.add(route1);
        routingTable.add(route2);

        Map<String, Long> alternativeRoutes = IntStream
              .generate(() -> 1)
              .limit(10)
              .mapToObj(i -> routingTable.find(new CellAddressCore("cell-A"), Optional.of("zone-A"),
                    true))
              .map(r -> r.getTarget())
              .map(t -> t.toString())
              .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

        assertEquals(1, alternativeRoutes.size());
    }

    @Test
    public void testMultipleRoutesDefaultWithZone2() {

        CellAddressCore gateway1 = new CellAddressCore("gw-1", "core-1");
        CellAddressCore gateway2 = new CellAddressCore("gw-2", "core-2");
        CellRoute route1 = new CellRoute(null, gateway1, Optional.of("zone-A"), CellRoute.DEFAULT);
        CellRoute route2 = new CellRoute(null, gateway2, Optional.of("zone-B"), CellRoute.DEFAULT);

        routingTable.add(route1);
        routingTable.add(route2);

        Map<String, Long> alternativeRoutes = IntStream
              .generate(() -> 1)
              .limit(10)
              .mapToObj(
                    i -> routingTable.find(new CellAddressCore("cell-A"), Optional.empty(), true))
              .map(r -> r.getTarget())
              .map(t -> t.toString())
              .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

        assertEquals(1, alternativeRoutes.size());
    }

    @Test
    public void testMultipleRoutesQueueWithZone() {

        CellAddressCore gateway1 = new CellAddressCore("gw-1", "core-1");
        CellAddressCore gateway2 = new CellAddressCore("gw-2", "core-2");
        CellRoute route1 = new CellRoute("cell-A", gateway1, Optional.of("zone-A"),
              CellRoute.QUEUE);
        CellRoute route2 = new CellRoute("cell-A", gateway2, Optional.of("zone-B"),
              CellRoute.QUEUE);

        routingTable.add(route1);
        routingTable.add(route2);

        Map<String, Long> alternativeRoutes = IntStream
              .generate(() -> 1)
              .limit(10)
              .mapToObj(i -> routingTable.find(new CellAddressCore("cell-A"), Optional.of("zone-A"),
                    true))
              .map(r -> r.getZone().get())
              .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

        assertEquals(1, alternativeRoutes.size());
        assertNotNull(alternativeRoutes.get("zone-A"));
    }

    @Test
    public void testMultipleRoutesQueueWithZone2() {

        CellAddressCore gateway1 = new CellAddressCore("gw-1", "core-1");
        CellAddressCore gateway2 = new CellAddressCore("gw-2", "core-2");
        CellRoute route1 = new CellRoute("cell-A", gateway1, Optional.of("zone-A"),
              CellRoute.QUEUE);
        CellRoute route2 = new CellRoute("cell-A", gateway2, Optional.of("zone-B"),
              CellRoute.QUEUE);

        routingTable.add(route1);
        routingTable.add(route2);

        Set<CellRoute> alternatives = IntStream.range(0, 2)
              .mapToObj(i -> selectQueueRoute(new CellAddressCore("cell-A"), Optional.empty(),
                    true, i, 2))
              .collect(Collectors.toSet());

        assertEquals(Set.of(route1, route2), alternatives);
    }

    @Test
    public void testMultipleRoutesQueueWithNoZone() {

        CellAddressCore gateway1 = new CellAddressCore("gw-1", "core-1");
        CellAddressCore gateway2 = new CellAddressCore("gw-2", "core-2");
        CellRoute route1 = new CellRoute("cell-A", gateway1, Optional.empty(), CellRoute.QUEUE);
        CellRoute route2 = new CellRoute("cell-A", gateway2, Optional.empty(), CellRoute.QUEUE);

        routingTable.add(route1);
        routingTable.add(route2);

        Set<CellRoute> alternatives = IntStream.range(0, 2)
              .mapToObj(i -> selectQueueRoute(new CellAddressCore("cell-A"), Optional.of("zone-B"),
                    true, i, 2))
              .collect(Collectors.toSet());

        assertEquals(Set.of(route1, route2), alternatives);
    }

    @Test
    public void testMultipleQueueRoutesPreferMatchingZone() {
        CellRoute first = new CellRoute("cell-A", new CellAddressCore("gw-1", "core-1"),
              Optional.of("zone-A"), CellRoute.QUEUE);
        CellRoute second = new CellRoute("cell-A", new CellAddressCore("gw-2", "core-2"),
              Optional.of("zone-A"), CellRoute.QUEUE);
        CellRoute otherZone = new CellRoute("cell-A", new CellAddressCore("gw-3", "core-3"),
              Optional.of("zone-B"), CellRoute.QUEUE);
        routingTable.add(first);
        routingTable.add(second);
        routingTable.add(otherZone);

        Set<CellRoute> alternatives = IntStream.range(0, 2)
              .mapToObj(i -> selectQueueRoute(new CellAddressCore("cell-A"), Optional.of("zone-A"),
                    true, i, 2))
              .collect(Collectors.toSet());

        assertEquals(Set.of(first, second), alternatives);
    }

    @Test
    public void testLocalQueueRoutesExcludeDomainTargets() {
        CellRoute first = new CellRoute("cell-A", new CellAddressCore("gw-1", "local"),
              Optional.empty(), CellRoute.QUEUE);
        CellRoute second = new CellRoute("cell-A", new CellAddressCore("gw-2", "core"),
              Optional.empty(), CellRoute.QUEUE);
        CellRoute domain = new CellRoute("cell-A", new CellAddressCore("*", "core"),
              Optional.empty(), CellRoute.QUEUE);
        routingTable.add(first);
        routingTable.add(second);
        routingTable.add(domain);

        Set<CellRoute> alternatives = IntStream.range(0, 2)
              .mapToObj(i -> selectQueueRoute(new CellAddressCore("cell-A"), Optional.empty(),
                    false, i, 2))
              .collect(Collectors.toSet());

        assertEquals(Set.of(first, second), alternatives);
    }

    @Test
    public void testNoLocalQueueRouteDoesNotSelectDomainTarget() {
        routingTable.add(new CellRoute("cell-A", new CellAddressCore("*", "core"),
              Optional.empty(), CellRoute.QUEUE));

        assertNull(selectQueueRoute(new CellAddressCore("cell-A"), Optional.empty(), false, 0, 0));
    }

    @Test
    public void testExactRouteDoesNotAcquireRandomSource() {
        CellRoute exact = new CellRoute("cell-A", new CellAddressCore("gw-1", "core"),
              Optional.empty(), CellRoute.EXACT);
        routingTable.add(exact);
        routingTable.add(new CellRoute("cell-A", new CellAddressCore("gw-2", "core"),
              Optional.empty(), CellRoute.QUEUE));
        AtomicInteger acquisitions = new AtomicInteger();

        CellRoute selected = routingTable.find(new CellAddressCore("cell-A"), Optional.empty(),
              true, () -> {
                  acquisitions.incrementAndGet();
                  return new Random(0);
              });

        assertEquals(exact, selected);
        assertEquals(0, acquisitions.get());
    }

    @Test
    public void testDomainRouteDoesNotAcquireRandomSource() {
        CellRoute domain = new CellRoute("core", new CellAddressCore("gw", "other"),
              Optional.empty(), CellRoute.DOMAIN);
        routingTable.add(domain);
        AtomicInteger acquisitions = new AtomicInteger();

        CellRoute selected = routingTable.find(new CellAddressCore("cell-A", "core"),
              Optional.empty(), true, () -> {
                  acquisitions.incrementAndGet();
                  return new Random(0);
              });

        assertEquals(domain, selected);
        assertEquals(0, acquisitions.get());
    }

    @Test
    public void testQueueRouteAcquiresRandomSourceOnce() {
        CellRoute queue = new CellRoute("cell-A", new CellAddressCore("gw", "core"),
              Optional.empty(), CellRoute.QUEUE);
        routingTable.add(queue);
        AtomicInteger acquisitions = new AtomicInteger();

        CellRoute selected = routingTable.find(new CellAddressCore("cell-A"), Optional.empty(),
              true, () -> {
                  acquisitions.incrementAndGet();
                  return new Random(0);
              });

        assertEquals(queue, selected);
        assertEquals(1, acquisitions.get());
    }

    private CellRoute selectQueueRoute(CellAddressCore address, Optional<String> zone,
          boolean allowRemote, int index, int eligibleRoutes) {
        return routingTable.find(address, zone, allowRemote, () -> new Random(0) {
            @Override
            public int nextInt(int bound) {
                assertTrue("Selection requires an eligible queue route", eligibleRoutes > 0);
                assertEquals(eligibleRoutes, bound);
                return index;
            }
        });
    }
}
