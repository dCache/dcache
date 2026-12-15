package org.dcache.pool.migration;

import static diskCacheV111.util.CacheException.NO_POOL_ONLINE;

/**
 * Callback interface for migration Task completion.
 */
public interface TaskCompletionHandler {

    /**
     * The task was cancelled.
     *
     * @see Task#cancel()
     */
    void taskCancelled(Task task);

    /**
     * The task failed with a transient error.
     */
    void taskFailed(Task task, int rc, String msg);

    /**
     * The task failed with a permanent error and should not be retried.
     */
    void taskFailedPermanently(Task task, int rc, String msg);

    /**
     * The task completed without error.
     */
    void taskCompleted(Task task);
    default void taskCompletedWithNote(Task task, String msg) { taskCompleted(task); }

    /**
     * No target replica was established. Handlers that require a copy treat this as a failure.
     */
    default void taskSkipped(Task task, String msg) {
        taskFailedPermanently(task, NO_POOL_ONLINE, msg);
    }
}
