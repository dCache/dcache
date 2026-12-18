package org.dcache.pool.migration;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import diskCacheV111.pools.PoolV2Mode;
import diskCacheV111.util.CacheException;
import diskCacheV111.util.CacheFileAvailable;
import diskCacheV111.util.PnfsId;
import dmg.cells.nucleus.CellAddressCore;
import dmg.cells.nucleus.CellEndpoint;
import dmg.cells.nucleus.CellMessage;
import dmg.cells.nucleus.CellPath;
import java.io.IOException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import org.dcache.pool.p2p.P2PClient;
import org.dcache.pool.repository.ReplicaState;
import org.dcache.pool.repository.Repository;
import org.dcache.vehicles.FileAttributes;
import org.junit.Before;
import org.junit.Test;

public class MigrationModuleServerTest {

    private static final PnfsId PNFS_ID = new PnfsId("000000000000000000000001");

    private final UUID uuid = UUID.randomUUID();
    private final MigrationModuleServer server = new MigrationModuleServer();
    private final Repository repository = mock(Repository.class);
    private final P2PClient p2p = mock(P2PClient.class);
    private final ExecutorService executor = mock(ExecutorService.class);

    @Before
    public void setUp() {
        server.setRepository(repository);
        server.setPPClient(p2p);
        server.setExecutor(executor);
        server.setMigrationModule(mock(MigrationModule.class));
        server.setPoolMode(new PoolV2Mode());
    }

    @Test
    public void shouldRemoveRejectedMetadataOnlyRequest() throws Exception {
        when(repository.getState(PNFS_ID)).thenReturn(ReplicaState.NEW);

        CacheException failure = assertThrows(CacheException.class, () -> requestCopy(true));

        assertEquals(CacheException.FILE_NOT_IN_REPOSITORY, failure.getRc());
        assertNotRegistered();
    }

    @Test
    public void shouldRemoveRequestAfterCompanionStartupFails() throws Exception {
        when(repository.getState(PNFS_ID)).thenReturn(ReplicaState.NEW);
        IOException failure = new IOException("companion startup failed");
        when(p2p.newCompanion(anyString(), any(), any(), anyList(), any(), anyBoolean(), isNull()))
              .thenThrow(failure);

        assertSame(failure, assertThrows(IOException.class, () -> requestCopy(false)));
        assertNotRegistered();
    }

    @Test
    public void shouldRemoveRequestAfterUpdateSubmissionIsRejected() throws Exception {
        when(repository.getState(PNFS_ID)).thenReturn(ReplicaState.CACHED);
        RejectedExecutionException failure = new RejectedExecutionException("executor stopped");
        when(executor.submit(any(Runnable.class))).thenThrow(failure);

        assertSame(failure,
              assertThrows(RejectedExecutionException.class, () -> requestCopy(false)));
        assertNotRegistered();
    }

    @Test
    public void shouldRegisterBeforeStartingSuccessfulCompanion() throws Exception {
        when(repository.getState(PNFS_ID)).thenReturn(ReplicaState.NEW);
        when(p2p.newCompanion(anyString(), any(), any(), anyList(), any(), anyBoolean(), isNull()))
              .thenAnswer(invocation -> {
                  assertEquals(0, ping());
                  return 1;
              });

        assertEquals(0, requestCopy(false));
        assertEquals(0, ping());
    }

    @Test
    public void shouldNotRetainRequestThatFinishesDuringStartup() throws Exception {
        CellEndpoint endpoint = mock(CellEndpoint.class);
        server.setCellEndpoint(endpoint);
        when(repository.getState(PNFS_ID)).thenReturn(ReplicaState.NEW);
        when(p2p.newCompanion(anyString(), any(), any(), anyList(), any(), anyBoolean(), isNull()))
              .thenAnswer(invocation -> {
                  CacheFileAvailable callback = invocation.getArgument(4);
                  callback.cacheFileAvailable(PNFS_ID, null);
                  return 1;
              });

        assertEquals(0, requestCopy(false));
        assertNotRegistered();
        verify(endpoint).sendMessage(any(CellMessage.class));
    }

    private int requestCopy(boolean metaOnly) throws Exception {
        PoolMigrationCopyReplicaMessage copy = new PoolMigrationCopyReplicaMessage(uuid, "source",
              FileAttributes.ofPnfsId(PNFS_ID), ReplicaState.CACHED, List.of(), false, false, null,
              metaOnly);
        CellMessage envelope = new CellMessage(new CellPath("target"), copy);
        envelope.addSourceAddress(new CellAddressCore("source"));
        return server.messageArrived(envelope, copy).getReturnCode();
    }

    private int ping() {
        return server.messageArrived(new PoolMigrationPingMessage(uuid, "source", PNFS_ID))
              .getReturnCode();
    }

    private void assertNotRegistered() {
        assertEquals(Integer.valueOf(0), server.getDataObject().getServerRequests());
        assertEquals(CacheException.INVALID_ARGS, ping());
    }
}
