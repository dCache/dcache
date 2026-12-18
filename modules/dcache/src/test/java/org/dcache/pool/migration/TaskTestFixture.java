/* dCache - http://www.dcache.org/
 *
 * Copyright (C) 2026 Deutsches Elektronen-Synchrotron
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */
package org.dcache.pool.migration;

import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.SettableFuture;
import diskCacheV111.util.PnfsId;
import diskCacheV111.vehicles.PnfsGetCacheLocationsMessage;
import diskCacheV111.vehicles.PoolManagerPoolInformation;
import dmg.cells.nucleus.CellPath;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.dcache.cells.CellStub;
import org.dcache.pool.repository.ReplicaState;
import org.dcache.vehicles.FileAttributes;

final class TaskTestFixture {

    static final PnfsId PNFS_ID = new PnfsId("000000000000000000000001");

    final ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
    final CellStub pnfs = mock(CellStub.class);
    final CellStub poolStub = mock(CellStub.class);
    final CellStub pinManager = mock(CellStub.class);
    final RefreshablePoolList poolList = mock(RefreshablePoolList.class);
    final PoolSelectionStrategy selectionStrategy = mock(PoolSelectionStrategy.class);
    final TaskCompletionHandler completionHandler = mock(TaskCompletionHandler.class);
    final ConcurrentLinkedQueue<Runnable> callbacks = new ConcurrentLinkedQueue<>();
    final List<Timer> timers = new ArrayList<>();
    final List<PoolMigrationCopyReplicaMessage> copyRequests = new ArrayList<>();
    final List<SettableFuture<PoolMigrationCopyReplicaMessage>> copyReplies = new ArrayList<>();
    final List<SettableFuture<PoolMigrationPingMessage>> pingReplies = new ArrayList<>();
    final List<PoolMigrationCancelMessage> cancelRequests = new ArrayList<>();
    final List<SettableFuture<PoolMigrationCancelMessage>> cancelReplies = new ArrayList<>();
    final List<PnfsGetCacheLocationsMessage> queryRequests = new ArrayList<>();
    final List<SettableFuture<PnfsGetCacheLocationsMessage>> queryReplies = new ArrayList<>();
    final FileAttributes attributes = new FileAttributes();
    final Task task;

    TaskTestFixture(int replicas, boolean waitForTargets) {
        PoolManagerPoolInformation first = pool("pool-a");
        PoolManagerPoolInformation second = pool("pool-b");
        when(poolList.getPools()).thenReturn(ImmutableList.of(first, second));
        when(poolList.getOfflinePools()).thenReturn(ImmutableList.of());
        when(selectionStrategy.select(any())).thenAnswer(invocation -> {
            List<PoolManagerPoolInformation> available = invocation.getArgument(0);
            return available.isEmpty() ? null : available.getFirst();
        });
        doAnswer(invocation -> {
            callbacks.add(invocation.getArgument(0));
            return null;
        }).when(executor).execute(any(Runnable.class));
        when(executor.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
              .thenAnswer(invocation -> {
                  ScheduledFuture<?> future = mock(ScheduledFuture.class);
                  // A scheduled action that has already begun cannot be stopped by cancel(false).
                  when(future.cancel(false)).thenReturn(false);
                  timers.add(new Timer(invocation.getArgument(0), future));
                  return future;
              });
        when(poolStub.getTimeoutInMillis()).thenReturn(60_000L);
        when(poolStub.send(any(CellPath.class), any(PoolMigrationCopyReplicaMessage.class)))
              .thenAnswer(invocation -> {
                  copyRequests.add(invocation.getArgument(1));
                  SettableFuture<PoolMigrationCopyReplicaMessage> reply = SettableFuture.create();
                  copyReplies.add(reply);
                  return reply;
              });
        when(poolStub.send(any(CellPath.class), any(PoolMigrationPingMessage.class)))
              .thenAnswer(invocation -> {
                  SettableFuture<PoolMigrationPingMessage> reply = SettableFuture.create();
                  pingReplies.add(reply);
                  return reply;
              });
        when(poolStub.send(any(CellPath.class), any(PoolMigrationCancelMessage.class)))
              .thenAnswer(invocation -> {
                  cancelRequests.add(invocation.getArgument(1));
                  SettableFuture<PoolMigrationCancelMessage> reply = SettableFuture.create();
                  cancelReplies.add(reply);
                  return reply;
              });
        when(pnfs.send(any(PnfsGetCacheLocationsMessage.class))).thenAnswer(invocation -> {
            queryRequests.add(invocation.getArgument(0));
            SettableFuture<PnfsGetCacheLocationsMessage> reply = SettableFuture.create();
            queryReplies.add(reply);
            return reply;
        });
        attributes.setPnfsId(PNFS_ID);
        attributes.setLocations(List.of("source-only"));
        TaskParameters parameters = new TaskParameters(poolStub, pnfs, pinManager, executor,
              selectionStrategy, poolList, false, false, false, false, false, replicas,
              waitForTargets);
        task = new Task(parameters, completionHandler, "source", PNFS_ID, ReplicaState.CACHED,
              List.of(), List.of(), attributes, 0L);
    }

    PoolMigrationCopyReplicaMessage startAndAcceptFirstCopy() {
        task.run();
        return acceptNextCopy();
    }

    PoolMigrationCopyReplicaMessage acceptNextCopy() {
        int index = copyRequests.size() - 1;
        PoolMigrationCopyReplicaMessage request = copyRequests.get(index);
        copyReplies.get(index).set(request);
        runCallbacks();
        return request;
    }

    void finish(PoolMigrationCopyReplicaMessage request) {
        task.messageArrived(new PoolMigrationCopyFinishedMessage(
              request.getUUID(), request.getPool(), PNFS_ID));
        runCallbacks();
    }

    void runCallbacks() {
        int count = 0;
        Runnable callback;
        while ((callback = callbacks.poll()) != null) {
            assertTrue("callbacks must quiesce without an immediate retry loop", count++ < 100);
            callback.run();
        }
    }

    String info() {
        StringWriter output = new StringWriter();
        task.getInfo(new PrintWriter(output));
        return output.toString();
    }

    private static PoolManagerPoolInformation pool(String name) {
        PoolManagerPoolInformation pool = mock(PoolManagerPoolInformation.class);
        when(pool.getName()).thenReturn(name);
        return pool;
    }

    static final class Timer {
        final Runnable runnable;
        final ScheduledFuture<?> future;

        Timer(Runnable runnable, ScheduledFuture<?> future) {
            this.runnable = runnable;
            this.future = future;
        }
    }
}
