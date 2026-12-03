package org.dcache.restful.util.changeset;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import jakarta.ws.rs.ClientErrorException;
import jakarta.ws.rs.InternalServerErrorException;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.core.Response;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.api.transaction.CuratorTransactionResult;
import org.apache.curator.utils.ZKPaths;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.dcache.cells.CuratorFrameworkAware;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static java.nio.charset.StandardCharsets.UTF_8;

public class ChangeSetStore implements CuratorFrameworkAware {

    private static final Logger LOGGER = LoggerFactory.getLogger(ChangeSetStore.class);

    private static final String UNAPPLIED = "/dcache/frontend/changesets";
    private static final String APPLIED = "/dcache/frontend/changesets-applied";
    private static final String PREFIX = "changeset-";

    private CuratorFramework curator;

    @Override
    public void setCuratorFramework(CuratorFramework client) {
        curator = client;
    }

    /**
     * Stores a new change set.
     *
     * @return the id of the change set
     */
    public long create(JSONObject changeSet) {
        try {
            String path = curator.create()
                  .creatingParentsIfNeeded()
                  .withMode(CreateMode.PERSISTENT_SEQUENTIAL)
                  .forPath(ZKPaths.makePath(UNAPPLIED, PREFIX), changeSet.toString().getBytes(UTF_8));
            return Long.parseLong(ZKPaths.getNodeFromPath(path).substring(PREFIX.length()));
        } catch (Exception e) {
            LOGGER.warn("Failed to create change set: {}", e.toString());
            throw new InternalServerErrorException("Failed to create change set.", e);
        }
    }

    /**
     * A change set together with the version of its node, which a later {@link #update}
     * must match.
     */
    public record Stored(JSONObject changeSet, int version) {
    }

    /**
     * Returns the stored change set, or nothing if there is no change set with this id.
     */
    public Optional<Stored> read(long id) {
        try {
            Stat stat = new Stat();
            byte[] data = curator.getData().storingStatIn(stat).forPath(path(id));
            return Optional.of(new Stored(new JSONObject(new String(data, UTF_8)),
                  stat.getVersion()));
        } catch (KeeperException.NoNodeException e) {
            return Optional.empty();
        } catch (Exception e) {
            LOGGER.warn("Failed to read change set {}: {}", id, e.toString());
            throw new InternalServerErrorException("Failed to read change set " + id + ".", e);
        }
    }

    /**
     * Replaces a stored change set, provided nobody else changed it since it was read.
     *
     * @param version the version the change set was read with
     * @return the new version
     */
    public int update(long id, JSONObject changeSet, int version) {
        try {
            return curator.setData().withVersion(version)
                  .forPath(path(id), changeSet.toString().getBytes(UTF_8))
                  .getVersion();
        } catch (KeeperException.BadVersionException e) {
            throw new ClientErrorException("Change set " + id + " was changed concurrently",
                  Response.Status.CONFLICT);
        } catch (Exception e) {
            LOGGER.warn("Failed to update change set {}: {}", id, e.toString());
            throw new InternalServerErrorException("Failed to update change set " + id + ".", e);
        }
    }

    public void delete(long id) {
        try {
            curator.delete().forPath(path(id));
        } catch (KeeperException.NoNodeException e) {
            // ignore
        } catch (Exception e) {
            LOGGER.warn("Failed to delete change set {}: {}", id, e.toString());
            throw new InternalServerErrorException("Failed to delete change set " + id + ".", e);
        }
    }

    /**
     * Moves a change set to the applied change sets, provided nobody else changed it since
     * it was read.
     *
     * @param changeSet the change set as it should be stored among the applied change sets
     * @param version the version the change set was read with
     * @return the id of the applied change set
     */
    public long applied(long id, JSONObject changeSet, int version) {
        String oldPath = path(id);
        try {
            curator.createContainers(APPLIED);
            List<CuratorTransactionResult> results = curator.transaction().forOperations(
                    curator.transactionOp().create()
                            .withMode(CreateMode.PERSISTENT_SEQUENTIAL)
                            .forPath(ZKPaths.makePath(APPLIED, PREFIX),
                                  changeSet.toString().getBytes(UTF_8)),
                    curator.transactionOp().delete()
                            .withVersion(version)
                            .forPath(oldPath));
            String newPath = results.getFirst().getResultPath();
            return Long.parseLong(ZKPaths.getNodeFromPath(newPath).substring(PREFIX.length()));
        } catch (KeeperException.NoNodeException e) {
            throw new NotFoundException("Change set not found: " + id);
        } catch (KeeperException.BadVersionException e) {
            throw new ClientErrorException("Change set " + id + " was changed concurrently",
                  Response.Status.CONFLICT);
        } catch (Exception e) {
            LOGGER.warn("Failed to move change set {} to applied: {}", id, e.toString());
            throw new InternalServerErrorException(
                  "Failed to move change set " + id + " to applied.", e);
        }
    }

    /**
     * Returns the changes, oldest first, each with id.
     */
    private List<JSONObject> get(String path) {
        try {
            List<String> children;
            try {
                children = curator.getChildren().forPath(path);
            } catch (KeeperException.NoNodeException e) {
                // nothing applied yet, or the empty container was removed
                return List.of();
            }
            List<JSONObject> changes = new ArrayList<>();
            for (String child : children.stream().sorted().toList()) {
                byte[] data;
                try {
                    data = curator.getData().forPath(ZKPaths.makePath(path, child));
                } catch (KeeperException.NoNodeException e) {
                    // removed since the children were listed
                    continue;
                }
                long id = Long.parseLong(child.substring(PREFIX.length()));
                changes.add(new JSONObject(new String(data, UTF_8)).put("id", id));
            }
            return changes;
        } catch (Exception e) {
            LOGGER.warn("Failed to list changes: {}", e.toString());
            throw new InternalServerErrorException("Failed to list changes.", e);
        }
    }

    public List<JSONObject> getApplied() {
        return get(APPLIED);
    }

    public List<JSONObject> getUnApplied() {
        return get(UNAPPLIED);
    }

    private static String path(long id) {
        return ZKPaths.makePath(UNAPPLIED, PREFIX + String.format("%010d", id));
    }
}
