package org.dcache.pool.migration;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.SettableFuture;
import diskCacheV111.pools.PoolV2Mode;
import diskCacheV111.util.CacheException;
import diskCacheV111.util.PnfsId;
import diskCacheV111.util.TimeoutCacheException;
import diskCacheV111.vehicles.PnfsGetCacheLocationsMessage;
import diskCacheV111.vehicles.PoolManagerPoolInformation;
import dmg.cells.nucleus.CellAddressCore;
import dmg.cells.nucleus.CellEndpoint;
import dmg.cells.nucleus.CellMessage;
import dmg.cells.nucleus.CellPath;
import dmg.cells.nucleus.NoRouteToCellException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.dcache.cells.CellStub;
import org.dcache.pool.p2p.P2PClient;
import org.dcache.pool.repository.CacheEntry;
import org.dcache.pool.repository.ReplicaState;
import org.dcache.pool.repository.Repository;
import org.dcache.pool.repository.StickyRecord;
import org.dcache.services.pinmanager1.PinManagerMovePinMessage;
import org.dcache.vehicles.FileAttributes;
import org.junit.Test;

public class JobTest {

    private static final PnfsId PNFS_ID = new PnfsId("000000000000000000000001");

    private final Deque<Runnable> callbacks = new ArrayDeque<>();

    @Test
    public void shouldReleaseLocksAndRetryReciprocalMigrationsAfterSleeping() throws Exception {
        Pool a = new Pool("pool-a", "pool-b");
        Pool b = new Pool("pool-b", "pool-a");
        a.start();
        b.start();

        // Deliver both requests while both source tasks still hold their locks.
        a.deliverTo(b);
        b.deliverTo(a);
        runCallbacks();

        a.assertSleeping();
        b.assertSleeping();
        verify(a.pnfs).send(any(PnfsGetCacheLocationsMessage.class));
        verify(b.pnfs).send(any(PnfsGetCacheLocationsMessage.class));

        // A retry can update B's replica while B is between attempts.
        a.wake();
        a.deliverTo(b);
        runCallbacks();
        assertEquals(Job.State.FINISHED, a.job.getState());
        assertFalse(a.context.isActive(PNFS_ID));

        b.wake();
        b.deliverTo(a);
        runCallbacks();
        assertEquals(Job.State.FINISHED, b.job.getState());
        assertFalse(b.context.isActive(PNFS_ID));
        verifyNoInteractions(a.p2p, b.p2p);
    }

    @Test
    public void shouldBackOffOnOtherTransientFailures() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b");
        pool.start();
        pool.fail(new TimeoutCacheException("test timeout"));

        pool.assertSleeping();
        assertEquals(10_000L, pool.retryDelayMillis);
        pool.wake();
        assertEquals(Job.State.RUNNING, pool.job.getState());
        assertTrue(pool.context.isActive(PNFS_ID));
        assertEquals(1, pool.requests.size());
    }

    @Test
    public void shouldNotResumeSuspendedJobAfterFailure() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b");
        pool.start();
        pool.job.suspend();
        pool.fail(CacheException.LOCKED);

        assertEquals(Job.State.SUSPENDED, pool.job.getState());
        assertFalse(pool.context.isActive(PNFS_ID));
        assertTrue(pool.retries.isEmpty());

        pool.job.resume();
        runCallbacks();
        assertEquals(1, pool.requests.size());
    }

    @Test
    public void shouldFinishCancellationInsteadOfSleepingAfterFailure() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b");
        pool.start();
        pool.job.cancel(false, "test cancellation");
        pool.fail(CacheException.LOCKED);

        assertEquals(Job.State.CANCELLED, pool.job.getState());
        assertFalse(pool.context.isActive(PNFS_ID));
        assertTrue(pool.retries.isEmpty());
    }

    @Test
    public void shouldNotRestartCancelledJobWhenRetryTimerFires() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b");
        pool.start();
        pool.fail(CacheException.LOCKED);
        pool.assertSleeping();

        pool.job.cancel(false, "test cancellation");
        pool.wake();

        assertEquals(Job.State.CANCELLED, pool.job.getState());
        assertFalse(pool.context.isActive(PNFS_ID));
        assertTrue(pool.requests.isEmpty());
    }

    @Test
    public void shouldNotRestartOrExtendSleepWhenAnotherRunningTaskFails() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b");
        PnfsId otherId = new PnfsId("000000000000000000000002");
        CacheEntry otherEntry = mock(CacheEntry.class);
        when(otherEntry.getPnfsId()).thenReturn(otherId);
        when(otherEntry.getState()).thenReturn(ReplicaState.CACHED);
        when(otherEntry.getStickyRecords()).thenReturn(List.of());
        when(otherEntry.getFileAttributes()).thenReturn(FileAttributes.ofPnfsId(otherId));
        when(pool.repository.getEntry(otherId)).thenReturn(otherEntry);
        when(pool.repository.iterator()).thenReturn(List.of(PNFS_ID, otherId).iterator());
        pool.job.setConcurrency(2);
        pool.job.start();
        runCallbacks();
        assertEquals(2, pool.requests.size());

        pool.fail(CacheException.LOCKED);
        assertEquals(Job.State.SLEEPING, pool.job.getState());
        assertFalse(pool.context.isActive(PNFS_ID));
        assertTrue(pool.context.isActive(otherId));

        pool.fail(CacheException.LOCKED);
        pool.assertSleeping();
        assertFalse(pool.context.isActive(otherId));

        pool.wake();
        assertEquals(2, pool.requests.size());
        assertTrue(pool.context.isActive(PNFS_ID));
        assertTrue(pool.context.isActive(otherId));
    }

    @Test
    public void shouldPreserveSourceWhenLimitHasNoTargets() throws Exception {
        for (CacheEntryMode.State mode : CacheEntryMode.State.values()) {
            for (boolean locationsKnown : List.of(false, true)) {
                Pool pool = new Pool("pool-a", "pool-b", mode, 1, false);
                if (locationsKnown) {
                    pool.attributes.setLocations(List.of("pool-a"));
                }
                when(pool.poolList.getPools()).thenReturn(ImmutableList.of());
                pool.job.start();
                runCallbacks();

                pool.assertSourceUnchanged();
                pool.assertSkipped();
            }
        }
    }

    @Test
    public void shouldPreserveSourceWhenAllTargetsAreFull() throws Exception {
        for (CacheEntryMode.State mode : CacheEntryMode.State.values()) {
            for (boolean locationsKnown : List.of(false, true)) {
                Pool pool = new Pool("pool-a", "pool-b", mode, 1, false);
                if (locationsKnown) {
                    pool.attributes.setLocations(List.of("pool-a"));
                } else {
                    when(pool.pnfs.send(any(PnfsGetCacheLocationsMessage.class)))
                          .thenAnswer(invocation -> {
                              PnfsGetCacheLocationsMessage message = invocation.getArgument(0);
                              message.setCacheLocations(List.of("pool-a"));
                              return Futures.immediateFuture(message);
                          });
                }
                pool.job.start();
                runCallbacks();

                pool.assertSourceUnchanged();
                pool.assertSkipped();
            }
        }
    }

    @Test
    public void shouldPreservePinnedSourceWhenLimitHasNoTargets() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 1, false);
        when(pool.entry.getStickyRecords()).thenReturn(List.of(
              new StickyRecord("PinManager-1", -1), new StickyRecord("owner", -1)));
        when(pool.poolList.getPools()).thenReturn(ImmutableList.of());
        pool.job.start();
        runCallbacks();

        pool.assertSourceUnchanged();
        pool.assertSkipped();
    }

    @Test
    public void shouldWaitWithoutRemovingSourceWhenNoTargetsExist() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 1, true);
        when(pool.poolList.getPools()).thenReturn(ImmutableList.of());
        pool.job.start();
        runCallbacks();

        pool.assertSourceUnchanged();
        pool.assertSleeping();
        verify(pool.pnfs, never()).send(any(PnfsGetCacheLocationsMessage.class));
    }

    @Test
    public void shouldWaitWithoutRemovingSourceWhenAllTargetsAreFull() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 1, true);
        pool.attributes.setLocations(List.of("pool-a"));
        pool.job.start();
        runCallbacks();

        pool.assertSourceUnchanged();
        pool.assertSleeping();
    }

    @Test
    public void shouldRetryWaitModeAfterTargetsBecomeAvailable() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 1, true);
        pool.attributes.setLocations(List.of("pool-a"));
        ImmutableList<PoolManagerPoolInformation> targets = pool.poolList.getPools();
        when(pool.poolList.getPools()).thenReturn(ImmutableList.of());
        pool.job.start();
        runCallbacks();
        pool.assertSourceUnchanged();
        pool.assertSleeping();

        when(pool.poolList.getPools()).thenReturn(targets);
        pool.allowCopies();
        pool.wake();
        assertEquals(1, pool.requests.size());
        pool.complete(false);

        pool.assertSourceRemoved();
        assertTrue(pool.info().contains("Attempts   : 1"));
    }

    @Test
    public void shouldContinueWithNextFileAfterZeroCopyDeficit() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 1, false);
        pool.attributes.setLocations(List.of("pool-a"));
        PnfsId otherId = new PnfsId("000000000000000000000002");
        CacheEntry other = mock(CacheEntry.class);
        FileAttributes attributes = FileAttributes.ofPnfsId(otherId);
        attributes.setLocations(List.of("pool-b"));
        when(other.getPnfsId()).thenReturn(otherId);
        when(other.getState()).thenReturn(ReplicaState.PRECIOUS);
        when(other.getStickyRecords()).thenReturn(List.of());
        when(other.getFileAttributes()).thenReturn(attributes);
        when(other.getReplicaSize()).thenReturn(200L);
        when(pool.repository.getEntry(otherId)).thenReturn(other);
        when(pool.repository.iterator()).thenReturn(List.of(PNFS_ID, otherId).iterator());
        pool.job.start();
        runCallbacks();

        pool.assertSourceUnchanged();
        assertFalse(pool.context.isActive(PNFS_ID));
        assertTrue(pool.context.isActive(otherId));
        assertEquals(otherId, pool.requests.getFirst().getPnfsId());
        assertTrue(pool.retries.isEmpty());

        pool.complete(false);
        verify(pool.repository).setState(otherId, ReplicaState.REMOVED,
              "migration job deleting source");
        assertEquals(Job.State.FINISHED, pool.job.getState());
        assertFalse(pool.context.isActive(otherId));
        assertTrue(pool.info().contains("Completed  : 1 files; 200 bytes"));
        verify(pool.repository, never()).setState(eq(PNFS_ID), any(), any());
    }

    @Test
    public void shouldTreatSkippedTasksAsFailuresForHandlersThatRequireCopies() {
        TaskCompletionHandler callbacks = mock(TaskCompletionHandler.class);
        TaskCompletionHandler handler = new TaskCompletionHandler() {
            @Override
            public void taskCancelled(Task task) {
                callbacks.taskCancelled(task);
            }

            @Override
            public void taskFailed(Task task, int rc, String msg) {
                callbacks.taskFailed(task, rc, msg);
            }

            @Override
            public void taskFailedPermanently(Task task, int rc, String msg) {
                callbacks.taskFailedPermanently(task, rc, msg);
            }

            @Override
            public void taskCompleted(Task task) {
                callbacks.taskCompleted(task);
            }
        };
        Task task = mock(Task.class);
        handler.taskSkipped(task, "no target replica");

        verify(callbacks).taskFailedPermanently(task, CacheException.NO_POOL_ONLINE,
              "no target replica");
        verify(callbacks, never()).taskCompleted(task);
    }

    @Test
    public void shouldMovePinsBeforeCompletingNonzeroLimitDeficit() throws Exception {
        for (boolean fullCandidates : List.of(false, true)) {
            for (boolean finishedFirst : List.of(false, true)) {
                Pool pool = pinnedPool(2, false);
                if (fullCandidates) {
                    PoolManagerPoolInformation other = mock(PoolManagerPoolInformation.class);
                    when(other.getName()).thenReturn("pool-c");
                    PoolManagerPoolInformation first = pool.poolList.getPools().getFirst();
                    when(pool.poolList.getPools()).thenReturn(ImmutableList.of(first, other));
                }
                pool.start();
                PoolMigrationCopyReplicaMessage request = pool.requests.remove();
                SettableFuture<PoolMigrationCopyReplicaMessage> acknowledgment = pool.replies.remove();
                if (finishedFirst) {
                    pool.job.messageArrived(new PoolMigrationCopyFinishedMessage(
                          request.getUUID(), request.getPool(), PNFS_ID));
                    runCallbacks();
                    assertTrue("Deficit pin movement must wait for the copy acknowledgment",
                          pool.pinRequests.isEmpty());
                    acknowledgment.set(request);
                    runCallbacks();
                } else {
                    acknowledgment.set(request);
                    runCallbacks();
                    pool.job.messageArrived(new PoolMigrationCopyFinishedMessage(
                          request.getUUID(), request.getPool(), PNFS_ID));
                    runCallbacks();
                }
                assertPinsPending(pool, "pool-b");
                finishPins(pool);
                pool.assertSourceRemoved();
                assertTrue(pool.info().contains("File replicas truncated at 1"));
                assertEquals(2, pool.info().split("File replicas truncated at 1", -1).length);
            }
        }
    }

    @Test
    public void shouldMovePinsAfterNonzeroDeficitsInRecoveryStates() throws Exception {
        for (String state : List.of("pinging", "no-response", "waiting-for-finished")) {
            Pool pool = pinnedPool(2, false);
            pool.start();
            PoolMigrationCopyReplicaMessage request = pool.requests.remove();
            pool.replies.remove().set(request);
            runCallbacks();
            pool.taskTimers.removeLast().run();
            runCallbacks();
            if (state.equals("no-response")) {
                pool.pingReplies.remove().setException(new TimeoutCacheException("ping timeout"));
            } else if (state.equals("waiting-for-finished")) {
                pool.pingReplies.remove().setException(
                      new CacheException(CacheException.INVALID_ARGS, "request gone"));
            }
            runCallbacks();
            pool.job.messageArrived(new PoolMigrationCopyFinishedMessage(
                  request.getUUID(), request.getPool(), PNFS_ID));
            runCallbacks();

            assertPinsPending(pool, "pool-b");
            finishPins(pool);
            pool.assertSourceRemoved();
            assertTrue(pool.info().contains("File replicas truncated at 1"));
        }
    }

    @Test
    public void shouldMovePinsWhenPoolsRefreshDuringCopyingDeficit() throws Exception {
        assertPinsMovedAfterAvailabilityRefresh("copying");
    }

    @Test
    public void shouldMovePinsWhenPoolsRefreshDuringPingingDeficit() throws Exception {
        assertPinsMovedAfterAvailabilityRefresh("pinging");
    }

    @Test
    public void shouldMovePinsWhenPoolsRefreshDuringNoResponseDeficit() throws Exception {
        assertPinsMovedAfterAvailabilityRefresh("no-response");
    }

    @Test
    public void shouldMovePinsWhenPoolsRefreshWhileWaitingForFinished() throws Exception {
        assertPinsMovedAfterAvailabilityRefresh("waiting-for-finished");
    }

    private void assertPinsMovedAfterAvailabilityRefresh(String state) throws Exception {
        Pool pool = pinnedPool(2, false);
        pool.start();
        PoolMigrationCopyReplicaMessage request = pool.requests.remove();
        pool.replies.remove().set(request);
        runCallbacks();
        if (!state.equals("copying")) {
            pool.taskTimers.removeLast().run();
            runCallbacks();
            if (state.equals("no-response")) {
                pool.pingReplies.remove().setException(new TimeoutCacheException("ping timeout"));
            } else if (state.equals("waiting-for-finished")) {
                pool.pingReplies.remove().setException(
                      new CacheException(CacheException.INVALID_ARGS, "request gone"));
            }
            runCallbacks();
        }
        PoolManagerPoolInformation first = pool.poolList.getPools().getFirst();
        PoolManagerPoolInformation other = mock(PoolManagerPoolInformation.class);
        when(other.getName()).thenReturn("pool-c");
        when(pool.poolList.getPools()).thenReturn(ImmutableList.of(first, other),
              ImmutableList.of(first));
        pool.job.messageArrived(new PoolMigrationCopyFinishedMessage(
              request.getUUID(), request.getPool(), PNFS_ID));
        runCallbacks();

        assertPinsPending(pool, "pool-b");
        finishPins(pool);
        pool.assertSourceRemoved();
        assertTrue(pool.info().contains("File replicas truncated at 1"));
    }

    @Test
    public void shouldRetainSourceIfDeficitPinMovementFails() throws Exception {
        NoRouteToCellException noRoute = mock(NoRouteToCellException.class);
        when(noRoute.getDestinationPath()).thenReturn(new CellPath("PinManager"));
        for (Throwable failure : List.of(
              new CacheException(CacheException.DEFAULT_ERROR_CODE, "pin failed"),
              new TimeoutCacheException("pin timeout"), noRoute)) {
            Pool pool = pinnedPool(2, false);
            pool.start();
            pool.complete(false);
            assertPinsPending(pool, "pool-b");
            pool.pinReplies.remove().setException(failure);
            runCallbacks();

            pool.assertSourceUnchanged();
            pool.assertSleeping();
            assertTrue(pool.info().contains("Completed  : 0 files; 0 bytes"));
            assertFalse(pool.info().contains("File replicas truncated"));
        }
    }

    @Test
    public void shouldRetainSourceAfterCancellationDuringDeficitPinMovement() throws Exception {
        Pool pool = pinnedPool(2, false);
        pool.start();
        pool.complete(false);
        assertPinsPending(pool, "pool-b");
        pool.job.cancel(true, "cancel pending pin movement");
        runCallbacks();
        pool.pinReplies.remove().set(pool.pinRequests.remove());
        runCallbacks();

        pool.assertSourceUnchanged();
        assertEquals(Job.State.CANCELLED, pool.job.getState());
        assertFalse(pool.context.isActive(PNFS_ID));
        assertTrue(pool.info().contains("Completed  : 0 files; 0 bytes"));
        assertFalse(pool.info().contains("File replicas truncated"));
    }

    @Test
    public void shouldNotMovePinsForZeroCopyLimitDeficit() throws Exception {
        Pool pool = pinnedPool(2, false);
        when(pool.poolList.getPools()).thenReturn(ImmutableList.of());
        pool.job.start();
        runCallbacks();

        pool.assertSourceUnchanged();
        assertEquals(Job.State.FINISHED, pool.job.getState());
        assertFalse(pool.context.isActive(PNFS_ID));
        assertTrue(pool.pinRequests.isEmpty());
        assertTrue(pool.info().contains("No target replicas established"));
        assertTrue(pool.info().contains("Completed  : 0 files; 0 bytes"));
    }

    @Test
    public void shouldMovePinsToLastEstablishedDestinationWhenReplicaCountIsMet() throws Exception {
        Pool pool = pinnedPool(2, true);
        PoolManagerPoolInformation other = mock(PoolManagerPoolInformation.class);
        when(other.getName()).thenReturn("pool-c");
        PoolManagerPoolInformation first = pool.poolList.getPools().getFirst();
        when(pool.poolList.getPools()).thenReturn(ImmutableList.of(first, other));
        pool.attributes.setLocations(List.of("pool-a", "pool-b", "pool-c"));
        pool.start();
        pool.complete(false);
        assertTrue(pool.pinRequests.isEmpty());
        pool.complete(false);

        assertPinsPending(pool, "pool-c");
        finishPins(pool);
        pool.assertSourceRemoved();
        assertFalse(pool.info().contains("truncated"));
    }

    @Test
    public void shouldNotMovePinsWhileWaitingForAdditionalReplicas() throws Exception {
        Pool pool = pinnedPool(2, true);
        pool.start();
        pool.complete(false);

        pool.assertSourceUnchanged();
        pool.assertSleeping();
        assertTrue(pool.pinRequests.isEmpty());
        assertTrue(pool.info().contains("Completed  : 0 files; 0 bytes"));
    }

    private Pool pinnedPool(int replicas, boolean wait) throws Exception {
        Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, replicas, wait, true);
        when(pool.entry.getStickyRecords()).thenReturn(List.of(
              new StickyRecord("PinManager-1", -1), new StickyRecord("owner", -1)));
        return pool;
    }

    private void assertPinsPending(Pool pool, String target) throws Exception {
        assertEquals("Exactly one pin-move request is needed", 1, pool.pinRequests.size());
        PinManagerMovePinMessage message = pool.pinRequests.getFirst();
        assertEquals(PNFS_ID, message.getPnfsId());
        assertEquals("pool-a", message.getSourcePool());
        assertEquals(target, message.getTargetPool());
        assertEquals(1, message.getRecords().size());
        assertEquals("PinManager-1", message.getRecords().iterator().next().owner());
        pool.assertSourceUnchanged();
        assertTrue(pool.context.isActive(PNFS_ID));
        assertEquals(Job.State.RUNNING, pool.job.getState());
        assertTrue(pool.info().contains("Completed  : 0 files; 0 bytes"));
        assertFalse(pool.info().contains("File replicas truncated"));
    }

    private void finishPins(Pool pool) {
        // A successful pin-manager reply guarantees removal of the source pin records.
        when(pool.entry.getStickyRecords()).thenReturn(List.of(new StickyRecord("owner", -1)));
        pool.pinReplies.remove().set(pool.pinRequests.remove());
        runCallbacks();
    }

    @Test
    public void shouldRemoveSourceAfterUpdatingExistingReplica() throws Exception {
        for (boolean finishedFirst : List.of(false, true)) {
            Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 1, false);
            pool.start();
            pool.complete(finishedFirst);

            pool.assertSourceRemoved();
            assertFalse(pool.info().contains("truncated"));
        }
    }

    @Test
    public void shouldAllowNonzeroPartialSuccessInLimitMode() throws Exception {
        for (boolean finishedFirst : List.of(false, true)) {
            Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 2, false);
            pool.start();
            pool.complete(finishedFirst);

            pool.assertSourceRemoved();
            assertTrue(pool.info().contains("File replicas truncated at 1"));
        }
    }

    @Test
    public void shouldAllowPartialSuccessWhenRemainingTargetsAreFull() throws Exception {
        for (boolean finishedFirst : List.of(false, true)) {
            Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 2, false);
            PoolManagerPoolInformation other = mock(PoolManagerPoolInformation.class);
            when(other.getName()).thenReturn("pool-c");
            PoolManagerPoolInformation firstTarget = pool.poolList.getPools().get(0);
            when(pool.poolList.getPools()).thenReturn(ImmutableList.of(firstTarget, other));
            pool.start();
            pool.complete(finishedFirst);

            pool.assertSourceRemoved();
            assertTrue(pool.info().contains("File replicas truncated at 1"));
        }
    }

    @Test
    public void shouldRetainSourceAfterPartialSuccessInWaitMode() throws Exception {
        for (boolean finishedFirst : List.of(false, true)) {
            Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 2, true);
            pool.start();
            pool.complete(finishedFirst);

            pool.assertSourceUnchanged();
            pool.assertSleeping();
        }
    }

    @Test
    public void shouldHandleReplicaDeficitsWhilePingingOrWaitingForFinished() throws Exception {
        for (boolean wait : List.of(false, true)) {
            for (String state : List.of("pinging", "no-response", "waiting-for-finished")) {
                Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 2, wait);
                pool.start();
                PoolMigrationCopyReplicaMessage request = pool.requests.remove();
                pool.replies.remove().set(request);
                runCallbacks();
                pool.taskTimers.removeLast().run();
                runCallbacks();
                if (state.equals("no-response")) {
                    pool.pingReplies.remove().setException(
                          new TimeoutCacheException("ping timeout"));
                } else if (state.equals("waiting-for-finished")) {
                    pool.pingReplies.remove().setException(
                          new CacheException(CacheException.INVALID_ARGS, "request gone"));
                }
                runCallbacks();
                pool.job.messageArrived(new PoolMigrationCopyFinishedMessage(
                      request.getUUID(), request.getPool(), PNFS_ID));
                runCallbacks();

                if (wait) {
                    pool.assertSourceUnchanged();
                    pool.assertSleeping();
                } else {
                    pool.assertSourceRemoved();
                    assertTrue(pool.info().contains("File replicas truncated at 1"));
                }
            }
        }
    }

    @Test
    public void shouldNotCountFailedCopyFinishedMessages() throws Exception {
        for (int rc : List.of(CacheException.LOCKED, CacheException.FILE_NOT_FOUND,
              CacheException.FILE_CORRUPTED)) {
            for (boolean finishedFirst : List.of(false, true)) {
                Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 2, false);
                pool.start();
                PoolMigrationCopyReplicaMessage request = pool.requests.remove();
                SettableFuture<PoolMigrationCopyReplicaMessage> reply = pool.replies.remove();
                PoolMigrationCopyFinishedMessage finished = new PoolMigrationCopyFinishedMessage(
                      request.getUUID(), request.getPool(), PNFS_ID);
                finished.setFailed(rc, "test copy failure");
                if (!finishedFirst) {
                    reply.set(request);
                    runCallbacks();
                }
                pool.job.messageArrived(finished);
                if (finishedFirst) {
                    reply.set(request);
                }
                runCallbacks();

                pool.assertSourceUnchanged();
                assertFalse(pool.info().contains("truncated"));
            }
        }
    }

    @Test
    public void shouldIgnoreDuplicateAndStaleCopyFinishedMessages() throws Exception {
        Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 2, false);
        PoolManagerPoolInformation other = mock(PoolManagerPoolInformation.class);
        when(other.getName()).thenReturn("pool-c");
        PoolManagerPoolInformation firstTarget = pool.poolList.getPools().get(0);
        when(pool.poolList.getPools()).thenReturn(ImmutableList.of(firstTarget, other));
        pool.allowCopies();
        pool.start();
        PoolMigrationCopyReplicaMessage first = pool.requests.remove();
        SettableFuture<PoolMigrationCopyReplicaMessage> reply = pool.replies.remove();
        PoolMigrationCopyFinishedMessage finished = new PoolMigrationCopyFinishedMessage(
              first.getUUID(), first.getPool(), PNFS_ID);
        pool.job.messageArrived(finished);
        pool.job.messageArrived(finished);
        runCallbacks();
        pool.assertSourceUnchanged();
        assertTrue(pool.requests.isEmpty());

        reply.set(first);
        runCallbacks();
        assertEquals(1, pool.requests.size());
        assertNotEquals(first.getUUID(), pool.requests.getFirst().getUUID());
        pool.job.messageArrived(finished);
        finished.setFailed(CacheException.FILE_NOT_FOUND, "late failure");
        pool.job.messageArrived(finished);
        pool.job.messageArrived(new PoolMigrationCopyFinishedMessage(
              UUID.randomUUID(), "pool-a", PNFS_ID));
        runCallbacks();
        pool.assertSourceUnchanged();
        assertEquals(Job.State.RUNNING, pool.job.getState());

        PoolMigrationCopyFinishedMessage second = pool.complete(false);
        pool.job.messageArrived(second);
        runCallbacks();
        pool.assertSourceRemoved();
    }

    @Test
    public void shouldNotRemoveSourceWhenCancellationRacesWithZeroTargetCompletion()
          throws Exception {
        Pool pool = new Pool("pool-a", "pool-b", CacheEntryMode.State.DELETE, 1, false);
        when(pool.poolList.getPools()).thenReturn(ImmutableList.of());
        pool.job.start(List.of(pool.entry));
        pool.job.cancel(false, "test cancellation");
        runCallbacks();

        pool.assertSourceUnchanged();
        assertEquals(Job.State.CANCELLED, pool.job.getState());
        assertFalse(pool.context.isActive(PNFS_ID));
        assertTrue(pool.retries.isEmpty());
    }

    private void runCallbacks() {
        int count = 0;
        while (!callbacks.isEmpty()) {
            assertTrue("Callbacks must quiesce without an immediate retry loop", count++ < 100);
            callbacks.remove().run();
        }
    }

    /**
     * Real jobs, tasks, state machines and migration servers, with manually delivered messages and
     * timers so contention is reproducible without threads or wall-clock sleeps.
     */
    private class Pool {

        private final MigrationContextImpl context = new MigrationContextImpl();
        private final MigrationModuleServer server = new MigrationModuleServer();
        private final ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        private final CellStub pnfs = mock(CellStub.class);
        private final CellStub pinManager = mock(CellStub.class);
        private final P2PClient p2p = mock(P2PClient.class);
        private final Repository repository = mock(Repository.class);
        private final RefreshablePoolList poolList = mock(RefreshablePoolList.class);
        private final PoolSelectionStrategy selectionStrategy = mock(PoolSelectionStrategy.class);
        private final Deque<PoolMigrationCopyReplicaMessage> requests = new ArrayDeque<>();
        private final Deque<SettableFuture<PoolMigrationCopyReplicaMessage>> replies = new ArrayDeque<>();
        private final Deque<Runnable> retries = new ArrayDeque<>();
        private final Deque<Runnable> taskTimers = new ArrayDeque<>();
        private final Deque<SettableFuture<PoolMigrationPingMessage>> pingReplies = new ArrayDeque<>();
        private final Deque<PinManagerMovePinMessage> pinRequests = new ArrayDeque<>();
        private final Deque<SettableFuture<PinManagerMovePinMessage>> pinReplies = new ArrayDeque<>();
        private final CacheEntry entry = mock(CacheEntry.class);
        private final FileAttributes attributes = new FileAttributes();
        private final Job job;
        private long retryDelayMillis;

        private Pool(String name, String target) throws Exception {
            this(name, target, CacheEntryMode.State.SAME, 1, false);
        }

        private Pool(String name, String target, CacheEntryMode.State sourceState,
              int replicas, boolean waitForTargets) throws Exception {
            this(name, target, sourceState, replicas, waitForTargets, false);
        }

        private Pool(String name, String target, CacheEntryMode.State sourceState,
              int replicas, boolean waitForTargets, boolean mustMovePins) throws Exception {
            doAnswer(invocation -> {
                callbacks.add(invocation.getArgument(0));
                return null;
            }).when(executor).execute(any(Runnable.class));
            when(executor.submit(any(Runnable.class))).thenAnswer(invocation -> {
                FutureTask<Void> task = new FutureTask<>(invocation.getArgument(0), null);
                callbacks.add(task);
                return task;
            });
            when(executor.scheduleWithFixedDelay(any(), anyLong(), anyLong(), any()))
                  .thenReturn(mock(ScheduledFuture.class));
            when(executor.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
                  .thenAnswer(invocation -> {
                      assertEquals(TimeUnit.MILLISECONDS, invocation.getArgument(2));
                      long delay = invocation.getArgument(1);
                      if (delay >= 60_000L) {
                          taskTimers.add(invocation.getArgument(0));
                      } else {
                          assertTrue("Retry delay must be bounded", delay >= 10_000 && delay < 20_000);
                          retryDelayMillis = delay;
                          retries.add(invocation.getArgument(0));
                      }
                      return mock(ScheduledFuture.class);
                  });

            attributes.setPnfsId(PNFS_ID);
            when(entry.getPnfsId()).thenReturn(PNFS_ID);
            when(entry.getState()).thenReturn(ReplicaState.CACHED);
            if (sourceState != CacheEntryMode.State.SAME) {
                when(entry.getState()).thenReturn(ReplicaState.PRECIOUS);
            }
            when(entry.getReplicaSize()).thenReturn(100L);
            when(entry.getFileAttributes()).thenReturn(attributes);
            when(entry.getStickyRecords()).thenReturn(List.of());
            when(repository.iterator()).thenReturn(List.of(PNFS_ID).iterator());
            when(repository.getEntry(PNFS_ID)).thenReturn(entry);
            when(repository.getState(PNFS_ID)).thenReturn(ReplicaState.CACHED);
            when(pnfs.send(any(PnfsGetCacheLocationsMessage.class))).thenAnswer(invocation -> {
                PnfsGetCacheLocationsMessage message = invocation.getArgument(0);
                message.setCacheLocations(List.of(name, target));
                return Futures.immediateFuture(message);
            });
            CellStub poolStub = mock(CellStub.class);
            when(poolStub.getTimeoutInMillis()).thenReturn(60_000L);
            when(poolStub.send(any(CellPath.class), any(PoolMigrationCopyReplicaMessage.class)))
                  .thenAnswer(invocation -> {
                      requests.add(invocation.getArgument(1));
                      SettableFuture<PoolMigrationCopyReplicaMessage> reply = SettableFuture.create();
                      replies.add(reply);
                      return reply;
                  });
            when(poolStub.send(any(CellPath.class), any(PoolMigrationPingMessage.class)))
                  .thenAnswer(invocation -> {
                      SettableFuture<PoolMigrationPingMessage> reply = SettableFuture.create();
                      pingReplies.add(reply);
                      return reply;
                  });
            when(pinManager.send(any(PinManagerMovePinMessage.class))).thenAnswer(invocation -> {
                pinRequests.add(invocation.getArgument(0));
                SettableFuture<PinManagerMovePinMessage> reply = SettableFuture.create();
                pinReplies.add(reply);
                return reply;
            });
            when(pinManager.getDestinationPath()).thenReturn(new CellPath("PinManager"));
            context.setCellAddress(new CellAddressCore(name));
            context.setExecutor(executor);
            context.setRepository(repository);
            context.setPoolStub(poolStub);
            context.setPnfsStub(pnfs);
            context.setPinManagerStub(pinManager);

            RefreshablePoolList sourceList = mock(RefreshablePoolList.class);
            when(sourceList.isValid()).thenReturn(true);
            when(poolList.isValid()).thenReturn(true);
            PoolManagerPoolInformation targetInfo = mock(PoolManagerPoolInformation.class);
            when(targetInfo.getName()).thenReturn(target);
            when(poolList.getPools()).thenReturn(ImmutableList.of(targetInfo));
            when(poolList.getOfflinePools()).thenReturn(ImmutableList.of());
            CacheEntryMode sourceMode = new CacheEntryMode(sourceState, List.of());
            CacheEntryMode targetMode = new CacheEntryMode(CacheEntryMode.State.CACHED, List.of());
            job = new Job(context, new JobDefinition(e -> true, sourceMode, targetMode,
                  selectionStrategy, null, sourceList, poolList, 60_000,
                  false, false, false, replicas, mustMovePins, false, true, null, null, false,
                  waitForTargets));

            server.setMigrationModule(new MigrationModule(context));
            server.setPoolMode(new PoolV2Mode());
            server.setRepository(repository);
            server.setExecutor(executor);
            server.setPPClient(p2p);
        }

        private void start() {
            job.start();
            runCallbacks();
            assertEquals(Job.State.RUNNING, job.getState());
            assertTrue(context.isActive(PNFS_ID));
            assertEquals(1, requests.size());
        }

        private void deliverTo(Pool target) throws Exception {
            PoolMigrationCopyReplicaMessage request = requests.remove();
            SettableFuture<PoolMigrationCopyReplicaMessage> reply = replies.remove();
            CellEndpoint endpoint = mock(CellEndpoint.class);
            doAnswer(invocation -> {
                CellMessage envelope = invocation.getArgument(0);
                callbacks.add(() -> job.messageArrived(
                      (PoolMigrationCopyFinishedMessage) envelope.getMessageObject()));
                return null;
            }).when(endpoint).sendMessage(any(CellMessage.class));
            target.server.setCellEndpoint(endpoint);
            CellMessage envelope = new CellMessage(new CellPath(target.context.getPoolName()), request);
            envelope.addSourceAddress(new CellAddressCore(context.getPoolName()));
            try {
                target.server.messageArrived(envelope, request);
                reply.set(request);
            } catch (CacheException e) {
                assertEquals(CacheException.LOCKED, e.getRc());
                reply.setException(e);
            }
        }

        private void fail(int rc) {
            fail(new CacheException(rc, "test failure"));
        }

        private void fail(CacheException failure) {
            requests.remove();
            replies.remove().setException(failure);
            runCallbacks();
        }

        private void allowCopies() {
            when(selectionStrategy.select(any())).thenAnswer(invocation -> {
                List<PoolManagerPoolInformation> pools = invocation.getArgument(0);
                return pools.isEmpty() ? null : pools.getFirst();
            });
        }

        private PoolMigrationCopyFinishedMessage complete(boolean finishedFirst) {
            PoolMigrationCopyReplicaMessage request = requests.remove();
            SettableFuture<PoolMigrationCopyReplicaMessage> reply = replies.remove();
            PoolMigrationCopyFinishedMessage finished = new PoolMigrationCopyFinishedMessage(
                  request.getUUID(), request.getPool(), request.getPnfsId());
            if (!finishedFirst) {
                reply.set(request);
                runCallbacks();
            }
            job.messageArrived(finished);
            if (finishedFirst) {
                reply.set(request);
            }
            runCallbacks();
            return finished;
        }

        private String info() {
            StringWriter output = new StringWriter();
            job.getInfo(new PrintWriter(output));
            return output.toString();
        }

        private void assertSourceUnchanged() throws Exception {
            verify(repository, never()).setState(any(), any(), any());
            verify(repository, never()).setSticky(any(), any(), anyLong(), anyBoolean());
            assertTrue(info().contains("Completed  : 0 files; 0 bytes"));
        }

        private void assertSourceRemoved() throws Exception {
            verify(repository).setState(PNFS_ID, ReplicaState.REMOVED,
                  "migration job deleting source");
            assertEquals(Job.State.FINISHED, job.getState());
            assertFalse(context.isActive(PNFS_ID));
            assertTrue(info().contains("Completed  : 1 files; 100 bytes"));
        }

        private void assertSkipped() {
            assertEquals(Job.State.FINISHED, job.getState());
            assertFalse(context.isActive(PNFS_ID));
            assertTrue(requests.isEmpty());
            assertTrue(retries.isEmpty());
            assertTrue(info().contains(
                  "No target replicas established (1 requested); source unchanged"));
        }

        private void assertSleeping() {
            assertEquals(Job.State.SLEEPING, job.getState());
            assertFalse(context.isActive(PNFS_ID));
            assertTrue(requests.isEmpty());
            assertEquals(1, retries.size());
        }

        private void wake() {
            retries.remove().run();
            runCallbacks();
        }
    }
}
