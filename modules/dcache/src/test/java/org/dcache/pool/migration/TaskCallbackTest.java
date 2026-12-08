package org.dcache.pool.migration;

import static diskCacheV111.util.CacheException.DEFAULT_ERROR_CODE;
import static diskCacheV111.util.CacheException.INVALID_ARGS;
import static diskCacheV111.util.CacheException.SERVICE_UNAVAILABLE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import diskCacheV111.util.CacheException;
import diskCacheV111.util.TimeoutCacheException;
import dmg.cells.nucleus.CellPath;
import dmg.cells.nucleus.NoRouteToCellException;
import org.junit.Test;

public class TaskCallbackTest {

    @Test
    public void shouldIgnorePingFailureFromPreviousDestination() {
        TaskTestFixture fixture = new TaskTestFixture(2, true);
        PoolMigrationCopyReplicaMessage first = fixture.startAndAcceptFirstCopy();
        fixture.timers.getFirst().runnable.run();
        fixture.finish(first);
        PoolMigrationCopyReplicaMessage second = fixture.acceptNextCopy();
        fixture.timers.get(1).runnable.run();
        assertTrue(fixture.info().contains("Pinging"));
        assertTrue(fixture.info().contains("pool-b"));

        fixture.pingReplies.getFirst().setException(new CacheException(INVALID_ARGS, "old ping"));
        fixture.runCallbacks();
        assertTrue("stale ping must not advance the new destination state",
              fixture.info().contains("Pinging"));
        assertFalse(fixture.pingReplies.get(1).isDone());
        verifyNoInteractions(fixture.completionHandler);

        fixture.pingReplies.get(1).set(new PoolMigrationPingMessage(
              second.getUUID(), second.getPool(), TaskTestFixture.PNFS_ID));
        fixture.runCallbacks();
        assertTrue(fixture.info().contains("Copying"));
        fixture.finish(second);
        verify(fixture.completionHandler).taskCompleted(fixture.task);
        verifyNoMoreInteractions(fixture.completionHandler);
    }

    @Test
    public void shouldIgnoreCancellationReplyFromPreviousDestination() {
        TaskTestFixture fixture = new TaskTestFixture(2, true);
        fixture.task.run();
        PoolMigrationCopyReplicaMessage first = fixture.copyRequests.getFirst();
        fixture.copyReplies.getFirst().setException(new TimeoutCacheException("copy acknowledgment"));
        fixture.runCallbacks();
        assertTrue(fixture.info().contains("WaitingForCopyFinishedMessage"));
        assertEquals(first.getUUID(), fixture.cancelRequests.getFirst().getUUID());
        fixture.finish(first);
        PoolMigrationCopyReplicaMessage second = fixture.acceptNextCopy();
        assertNotEquals(first.getUUID(), second.getUUID());
        fixture.task.cancel("cancel the second destination");
        assertEquals(second.getUUID(), fixture.cancelRequests.get(1).getUUID());

        fixture.cancelReplies.getFirst().setException(noRoute("pool-a"));
        fixture.runCallbacks();
        assertTrue("old cancellation must not fail the current cancellation",
              fixture.info().contains("Cancelling"));
        assertTrue(fixture.info().contains("pool-b"));
        assertFalse(fixture.cancelReplies.get(1).isDone());
        verifyNoInteractions(fixture.completionHandler);

        PoolMigrationCopyFinishedMessage finished = new PoolMigrationCopyFinishedMessage(
              second.getUUID(), second.getPool(), TaskTestFixture.PNFS_ID);
        finished.setFailed(DEFAULT_ERROR_CODE, "transfer was cancelled");
        fixture.task.messageArrived(finished);
        fixture.runCallbacks();
        verify(fixture.completionHandler).taskCancelled(fixture.task);
        verifyNoMoreInteractions(fixture.completionHandler);
    }

    @Test
    public void shouldProcessCurrentCancellationReply() {
        TaskTestFixture fixture = new TaskTestFixture(1, true);
        fixture.startAndAcceptFirstCopy();
        fixture.task.cancel("current cancellation");
        fixture.cancelReplies.getFirst().setException(noRoute("pool-a"));
        fixture.runCallbacks();

        assertTrue(fixture.info().contains("Failed"));
        verify(fixture.completionHandler).taskFailed(
              eq(fixture.task), eq(SERVICE_UNAVAILABLE), anyString());
        verifyNoMoreInteractions(fixture.completionHandler);
    }

    @Test
    public void shouldProcessCopyAcknowledgmentAfterEarlyFinishedMessage() {
        TaskTestFixture fixture = new TaskTestFixture(2, true);
        fixture.task.run();
        fixture.finish(fixture.copyRequests.getFirst());
        assertTrue(fixture.info().contains("WaitingForCopyReplicaReply"));
        assertEquals(1, fixture.copyRequests.size());
        fixture.acceptNextCopy();
        assertEquals(2, fixture.copyRequests.size());
        PoolMigrationCopyReplicaMessage second = fixture.acceptNextCopy();
        fixture.finish(second);

        verify(fixture.completionHandler).taskCompleted(fixture.task);
        verifyNoMoreInteractions(fixture.completionHandler);
    }

    private static NoRouteToCellException noRoute(String destination) {
        NoRouteToCellException exception = mock(NoRouteToCellException.class);
        when(exception.getDestinationPath()).thenReturn(new CellPath(destination));
        return exception;
    }
}
