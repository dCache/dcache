package org.dcache.pool.migration;

import static diskCacheV111.util.CacheException.TIMEOUT;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;

public class TaskTimerTest {

    @Test
    public void shouldIgnoreTimerAlreadyDispatchedBeforeCancellation() throws Exception {
        TaskTestFixture fixture = new TaskTestFixture(1, true);
        fixture.startAndAcceptFirstCopy();
        TaskTestFixture.Timer firstTimer = fixture.timers.getFirst();
        CountDownLatch workerStarted = new CountDownLatch(1);
        AtomicReference<Throwable> workerFailure = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            workerStarted.countDown();
            try {
                firstTimer.runnable.run();
            } catch (Throwable error) {
                workerFailure.set(error);
            }
        }, "task-stale-timer-test");
        worker.setUncaughtExceptionHandler((ignored, error) -> workerFailure.compareAndSet(null, error));

        try {
            synchronized (fixture.task) {
                worker.start();
                assertTrue("timer worker did not start", workerStarted.await(5, TimeUnit.SECONDS));
                assertTrue("timer worker must be blocked on the Task monitor", awaitBlocked(worker));
                fixture.task.cancel("test cancellation");
                assertTrue("cancellation must start a replacement deadline", fixture.timers.size() == 2);
            }
        } finally {
            if (worker.getState() != Thread.State.NEW) {
                worker.join(TimeUnit.SECONDS.toMillis(5));
                if (worker.isAlive()) {
                    worker.interrupt();
                    worker.join(TimeUnit.SECONDS.toMillis(5));
                }
            }
        }
        assertFalse("timer worker must terminate", worker.isAlive());
        assertNull("timer worker failed", workerFailure.get());
        fixture.runCallbacks();
        assertTrue("old timer must not expire the Cancelling deadline",
              fixture.info().contains("Cancelling"));
        verify(firstTimer.future).cancel(false);
        TaskTestFixture.Timer replacement = fixture.timers.get(1);
        verify(replacement.future, never()).cancel(false);
        verifyNoInteractions(fixture.completionHandler);

        replacement.runnable.run();
        fixture.runCallbacks();
        assertTrue(fixture.info().contains("Failed"));
        verify(fixture.completionHandler).taskFailed(eq(fixture.task), eq(TIMEOUT), anyString());
        verifyNoMoreInteractions(fixture.completionHandler);
    }

    @Test
    public void shouldIgnoreStoppedTimerAfterSuccessfulCompletion() {
        TaskTestFixture fixture = new TaskTestFixture(1, true);
        PoolMigrationCopyReplicaMessage request = fixture.startAndAcceptFirstCopy();
        TaskTestFixture.Timer timer = fixture.timers.getFirst();
        fixture.finish(request);
        timer.runnable.run();
        fixture.runCallbacks();

        assertTrue(fixture.info().contains("Done"));
        verify(fixture.completionHandler).taskCompleted(fixture.task);
        verifyNoMoreInteractions(fixture.completionHandler);
    }

    private static boolean awaitBlocked(Thread thread) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.isAlive() && thread.getState() != Thread.State.BLOCKED
              && System.nanoTime() < deadline) {
            Thread.yield();
        }
        return thread.getState() == Thread.State.BLOCKED;
    }
}
