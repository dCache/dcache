package org.dcache.restful.util.changeset;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static java.nio.charset.StandardCharsets.UTF_8;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import jakarta.ws.rs.ClientErrorException;
import jakarta.ws.rs.NotFoundException;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class ChangeSetStoreTest {

    private static final String APPLIED = "/dcache/frontend/changesets-applied";

    private TestingServer server;
    private CuratorFramework curator;
    private ChangeSetStore store;

    @Before
    public void setUp() throws Exception {
        server = new TestingServer(true);
        curator = CuratorFrameworkFactory.newClient(server.getConnectString(),
              new RetryOneTime(100));
        curator.start();
        store = new ChangeSetStore();
        store.setCuratorFramework(curator);
    }

    @After
    public void tearDown() throws Exception {
        curator.close();
        server.close();
    }

    @Test
    public void shouldReadCreatedChangeSet() {
        JSONObject changeSet = changeSet("DRAFT");

        long id = store.create(changeSet);

        ChangeSetStore.Stored stored = store.read(id).orElseThrow();
        assertTrue(stored.changeSet().similar(changeSet));
    }

    @Test
    public void shouldReadNothingForUnknownId() {
        assertEquals(Optional.empty(), store.read(161));
    }

    @Test
    public void shouldUpdateWithCurrentVersion() {
        long id = store.create(changeSet("DRAFT"));
        int version = store.read(id).orElseThrow().version();

        int newVersion = store.update(id, changeSet("APPLIED"), version);

        ChangeSetStore.Stored stored = store.read(id).orElseThrow();
        assertEquals(version + 1, newVersion);
        assertEquals(newVersion, stored.version());
        assertEquals("APPLIED", stored.changeSet().getString("status"));
    }

    @Test
    public void shouldRejectUpdateWithStaleVersion() {
        long id = store.create(changeSet("DRAFT"));
        int version = store.read(id).orElseThrow().version();
        store.update(id, changeSet("APPLYING"), version);

        ClientErrorException e = assertThrows(ClientErrorException.class,
              () -> store.update(id, changeSet("APPLIED"), version));

        assertEquals(409, e.getResponse().getStatus());
        assertEquals("APPLYING", store.read(id).orElseThrow().changeSet().getString("status"));
    }

    @Test
    public void shouldMoveAppliedChangeSet() throws Exception {
        long id = store.create(changeSet("DRAFT"));
        int version = store.read(id).orElseThrow().version();

        long appliedId = store.applied(id, changeSet("APPLIED"), version);

        assertEquals(Optional.empty(), store.read(id));
        JSONObject applied = new JSONObject(new String(curator.getData()
              .forPath(APPLIED + "/changeset-" + String.format("%010d", appliedId)), UTF_8));
        assertEquals("APPLIED", applied.getString("status"));
    }

    @Test
    public void shouldRejectApplyWithStaleVersion() throws Exception {
        long id = store.create(changeSet("DRAFT"));
        int version = store.read(id).orElseThrow().version();
        store.update(id, changeSet("APPLYING"), version);

        ClientErrorException e = assertThrows(ClientErrorException.class,
              () -> store.applied(id, changeSet("APPLIED"), version));

        assertEquals(409, e.getResponse().getStatus());
        assertEquals("APPLYING", store.read(id).orElseThrow().changeSet().getString("status"));
        assertTrue(curator.getChildren().forPath(APPLIED).isEmpty());
    }

    @Test
    public void shouldRejectApplyOfUnknownId() {
        assertThrows(NotFoundException.class,
              () -> store.applied(161, changeSet("APPLIED"), 0));
    }

    @Test
    public void shouldGetOpenAndAppliedChangeSetsSeparatelyWithIds() {
        long first = store.create(changeSet("DRAFT"));
        long toApply = store.create(changeSet("DRAFT"));
        long last = store.create(changeSet("DRAFT"));
        int version = store.read(toApply).orElseThrow().version();
        long appliedId = store.applied(toApply, changeSet("APPLIED"), version);

        List<JSONObject> open = store.getUnApplied();
        List<JSONObject> applied = store.getApplied();

        assertEquals(List.of(first, last), open.stream().map(c -> c.getLong("id")).toList());
        assertTrue(open.stream().allMatch(c -> c.getString("status").equals("DRAFT")));
        assertEquals(1, applied.size());
        assertEquals(appliedId, applied.getFirst().getLong("id"));
        assertEquals("APPLIED", applied.getFirst().getString("status"));
    }

    private static JSONObject changeSet(String status) {
        return new JSONObject()
              .put("status", status)
              .put("description", "test");
    }
}
