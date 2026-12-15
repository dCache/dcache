package org.dcache.qos.services.adjuster;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.util.concurrent.SettableFuture;
import diskCacheV111.util.CacheException;
import diskCacheV111.util.PnfsId;
import diskCacheV111.vehicles.PoolManagerPoolInformation;
import dmg.cells.nucleus.CellPath;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.dcache.cells.CellStub;
import org.dcache.pool.migration.PoolMigrationCancelMessage;
import org.dcache.pool.migration.PoolMigrationCopyFinishedMessage;
import org.dcache.pool.migration.PoolMigrationCopyReplicaMessage;
import org.dcache.qos.data.QoSAction;
import org.dcache.qos.data.QoSAdjustmentStatus;
import org.dcache.qos.listeners.QoSVerificationListener;
import org.dcache.qos.services.adjuster.adjusters.QoSAdjusterFactory;
import org.dcache.qos.services.adjuster.data.QoSAdjusterTaskMap;
import org.dcache.qos.services.adjuster.handlers.QoSAdjustTaskCompletionHandler;
import org.dcache.qos.services.adjuster.handlers.QoSAdjusterTaskHandler;
import org.dcache.qos.services.adjuster.util.QoSAdjusterCounters;
import org.dcache.qos.util.QoSHistory;
import org.dcache.qos.vehicles.QoSAdjustmentRequest;
import org.dcache.qos.vehicles.QoSAdjustmentResponse;
import org.dcache.vehicles.FileAttributes;
import org.junit.Before;
import org.junit.Test;

public class QoSCopyCancellationTest {

    private static final PnfsId PNFS_ID = new PnfsId("000000000000000000000001");

    private final QoSAdjusterTaskMap map = new QoSAdjusterTaskMap();
    private final CellStub pools = mock(CellStub.class);
    private final QoSAdjusterCounters counters = new QoSAdjusterCounters();
    private final QoSHistory history = new QoSHistory();
    private final Deque<Runnable> callbacks = new ArrayDeque<>();
    private final Deque<FutureTask<Void>> workers = new ArrayDeque<>();
    private final Deque<PoolMigrationCopyReplicaMessage> copies = new ArrayDeque<>();
    private final Deque<SettableFuture<PoolMigrationCopyReplicaMessage>> replies = new ArrayDeque<>();
    private final List<PoolMigrationCancelMessage> cancels = new ArrayList<>();
    private final List<QoSAdjustmentResponse> completed = new ArrayList<>();

    @Before
    public void setUp() throws Exception {
        ExecutorService workersExecutor = mock(ExecutorService.class);
        when(workersExecutor.submit(any(Runnable.class))).thenAnswer(invocation -> {
            FutureTask<Void> future = new FutureTask<>(invocation.getArgument(0), null);
            workers.add(future);
            return future;
        });
        ScheduledExecutorService migrationExecutor = mock(ScheduledExecutorService.class);
        doAnswer(invocation -> {
            callbacks.add(invocation.getArgument(0));
            return null;
        }).when(migrationExecutor).execute(any(Runnable.class));
        when(migrationExecutor.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
              .thenReturn(mock(ScheduledFuture.class));
        when(pools.getTimeoutInMillis()).thenReturn(60_000L);
        when(pools.send(any(CellPath.class), any(PoolMigrationCopyReplicaMessage.class)))
              .thenAnswer(invocation -> {
                  copies.add(invocation.getArgument(1));
                  SettableFuture<PoolMigrationCopyReplicaMessage> reply = SettableFuture.create();
                  replies.add(reply);
                  return reply;
              });
        when(pools.send(any(CellPath.class), any(PoolMigrationCancelMessage.class)))
              .thenAnswer(invocation -> {
                  PoolMigrationCancelMessage cancel = invocation.getArgument(1);
                  cancels.add(cancel);
                  SettableFuture<PoolMigrationCancelMessage> reply = SettableFuture.create();
                  reply.set(cancel);
                  return reply;
              });
        QoSAdjustTaskCompletionHandler callback = new QoSAdjustTaskCompletionHandler();
        callback.setMap(map);
        QoSAdjusterFactory factory = new QoSAdjusterFactory();
        factory.setCompletionHandler(callback);
        factory.setPools(pools);
        factory.setPinManager(mock(CellStub.class));
        factory.setScheduledExecutor(migrationExecutor);
        QoSAdjusterTaskHandler handler = new QoSAdjusterTaskHandler();
        QoSVerificationListener listener = mock(QoSVerificationListener.class);
        doAnswer(invocation -> {
            completed.add(invocation.getArgument(0));
            return null;
        }).when(listener).fileQoSAdjustmentCompleted(any());
        handler.setVerificationListener(listener);
        counters.initialize();
        history.initialize();
        map.setFactory(factory);
        map.setExecutorService(workersExecutor);
        map.setCounters(counters);
        map.setHistory(history);
        map.setHandler(handler);
    }

    @Test
    public void shouldCancelCopyOnceAndIgnoreLateFailureForReplacement() {
        cancelWithLateResult(QoSAction.COPY_REPLICA, CacheException.DEFAULT_ERROR_CODE);
    }

    @Test
    public void shouldCancelFlushOnceAndIgnoreLateSuccessForReplacement() {
        cancelWithLateResult(QoSAction.FLUSH, 0);
    }

    @Test
    public void shouldNotSendCopyWhenCancelledBeforeWorkerStarts() {
        map.register(request(QoSAction.COPY_REPLICA));
        map.scan();
        map.cancel(PNFS_ID);
        workers.remove().run();
        map.scan();
        assertCancelled();
        assertEquals(0, map.size());
        verifyNoInteractions(pools);
    }

    private void cancelWithLateResult(QoSAction action, int rc) {
        PoolMigrationCopyReplicaMessage original = start(action);
        map.cancel(PNFS_ID);
        map.cancel(task -> true);
        assertEquals(1, cancels.size());
        assertEquals(original.getUUID(), cancels.getFirst().getUUID());

        PoolMigrationCopyFinishedMessage late = finish(original, rc);
        map.scan();
        assertCancelled();
        assertEquals(0, map.size());

        PoolMigrationCopyReplicaMessage replacement = start(action);
        map.updateTask(late);
        runCallbacks();
        map.scan();
        assertEquals(1, completed.size());
        assertEquals(1, map.size());

        finish(replacement, 0);
        runCallbacks();
        map.scan();
        assertEquals(0, map.size());
        assertEquals(2, completed.size());
        assertEquals(QoSAdjustmentStatus.COMPLETED, completed.getLast().getStatus());
        assertNull(completed.getLast().getError());
        assertEquals(1, cancels.size());
    }

    private void assertCancelled() {
        assertEquals(1, completed.size());
        QoSAdjustmentResponse cancelled = completed.getFirst();
        assertEquals(QoSAdjustmentStatus.CANCELLED, cancelled.getStatus());
        assertNull(cancelled.getError());
        assertEquals(1, history.ascending(false).lines().count());
        assertTrue(history.ascending(true).isEmpty());
    }

    private PoolMigrationCopyReplicaMessage start(QoSAction action) {
        map.register(request(action));
        map.scan();
        FutureTask<Void> worker = workers.remove();
        worker.run();
        PoolMigrationCopyReplicaMessage copy = copies.remove();
        replies.remove().set(copy);
        runCallbacks();
        return copy;
    }

    private PoolMigrationCopyFinishedMessage finish(PoolMigrationCopyReplicaMessage copy, int rc) {
        PoolMigrationCopyFinishedMessage result = new PoolMigrationCopyFinishedMessage(
              copy.getUUID(), copy.getPool(), PNFS_ID);
        if (rc != 0) {
            result.setFailed(rc, "test copy failure");
        }
        map.updateTask(result);
        return result;
    }

    private QoSAdjustmentRequest request(QoSAction action) {
        QoSAdjustmentRequest request = new QoSAdjustmentRequest();
        request.setPnfsId(PNFS_ID);
        request.setAction(action);
        request.setSource("source");
        request.setTarget("target");
        FileAttributes attributes = FileAttributes.ofPnfsId(PNFS_ID);
        attributes.setAccessTime(0L);
        attributes.setSize(100L);
        attributes.setLocations(List.of("source"));
        request.setAttributes(attributes);
        PoolManagerPoolInformation target = mock(PoolManagerPoolInformation.class);
        when(target.getName()).thenReturn("target");
        request.setTargetInfo(target);
        return request;
    }

    private void runCallbacks() {
        int count = 0;
        while (!callbacks.isEmpty()) {
            assertTrue("Migration callbacks did not quiesce", count++ < 100);
            callbacks.remove().run();
        }
    }
}
