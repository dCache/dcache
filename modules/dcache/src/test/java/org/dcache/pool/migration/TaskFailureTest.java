package org.dcache.pool.migration;

import static diskCacheV111.util.CacheException.LOCKED;
import static diskCacheV111.util.CacheException.SERVICE_UNAVAILABLE;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import diskCacheV111.vehicles.PnfsGetCacheLocationsMessage;
import java.util.concurrent.atomic.AtomicReference;
import org.dcache.namespace.FileAttribute;
import org.junit.Test;

public class TaskFailureTest {

    @Test
    public void shouldReportLockedCopyReplyWithNullErrorObject() {
        TaskTestFixture fixture = new TaskTestFixture(1, false);
        fixture.task.run();
        PoolMigrationCopyReplicaMessage request = fixture.copyRequests.getFirst();
        request.setFailed(LOCKED, null);
        assertHandledFailure(fixture, LOCKED, () -> fixture.copyReplies.getFirst().set(request));
    }

    @Test
    public void shouldReportNamespaceReplyWithNullErrorObject() {
        TaskTestFixture fixture = new TaskTestFixture(1, false);
        fixture.attributes.undefine(FileAttribute.LOCATIONS);
        fixture.task.run();
        assertTrue(fixture.info().contains("GettingLocations"));
        PnfsGetCacheLocationsMessage request = fixture.queryRequests.getFirst();
        request.setFailed(SERVICE_UNAVAILABLE, null);
        assertHandledFailure(fixture, SERVICE_UNAVAILABLE,
              () -> fixture.queryReplies.getFirst().set(request));
    }

    @Test
    public void shouldContinueReportingNonNullCopyFailures() {
        TaskTestFixture fixture = new TaskTestFixture(1, false);
        fixture.task.run();
        PoolMigrationCopyReplicaMessage request = fixture.copyRequests.getFirst();
        request.setFailed(LOCKED, "replica locked");
        assertHandledFailure(fixture, LOCKED, () -> fixture.copyReplies.getFirst().set(request));
    }

    @Test
    public void shouldContinueCompletingSuccessfulCopies() {
        TaskTestFixture fixture = new TaskTestFixture(1, true);
        fixture.finish(fixture.startAndAcceptFirstCopy());

        assertTrue(fixture.info().contains("Done"));
        verify(fixture.completionHandler).taskCompleted(fixture.task);
        verifyNoMoreInteractions(fixture.completionHandler);
    }

    private static void assertHandledFailure(TaskTestFixture fixture, int rc, Runnable reply) {
        Thread thread = Thread.currentThread();
        Thread.UncaughtExceptionHandler previous = thread.getUncaughtExceptionHandler();
        AtomicReference<Throwable> uncaught = new AtomicReference<>();
        thread.setUncaughtExceptionHandler((ignored, error) -> uncaught.compareAndSet(null, error));
        try {
            reply.run();
            fixture.runCallbacks();
        } finally {
            thread.setUncaughtExceptionHandler(previous);
        }
        assertNull("failure dispatch must not throw for an allowed error object", uncaught.get());
        assertTrue(fixture.info().contains("Failed"));
        verify(fixture.completionHandler).taskFailed(eq(fixture.task), eq(rc), anyString());
        verifyNoMoreInteractions(fixture.completionHandler);
    }
}
