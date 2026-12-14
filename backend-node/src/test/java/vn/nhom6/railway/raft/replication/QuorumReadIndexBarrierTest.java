package vn.nhom6.railway.raft.replication;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import vn.nhom6.railway.booking.BookingRequestHandler.NotLeaderException;
import vn.nhom6.railway.booking.BookingRequestHandler.ReadBarrierResult;

class QuorumReadIndexBarrierTest {

    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();

    private final RaftReplicationService.Scheduler scheduler = (task, delayMillis) -> {
        ScheduledFuture<?> f = executor.schedule(task, delayMillis, TimeUnit.MILLISECONDS);
        return () -> f.cancel(false);
    };

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
    }

    @Test
    void succeedsOnQuorumHeartbeatAcksWithoutAppendingNoOp() throws Exception {
        AtomicReference<QuorumReadIndexBarrier.LeaderSnapshot> snap = new AtomicReference<>(
                new QuorumReadIndexBarrier.LeaderSnapshot(true, 3L, "node-1", 10L, 3L));
        AtomicInteger heartbeats = new AtomicInteger();

        QuorumReadIndexBarrier barrier = new QuorumReadIndexBarrier(
                "node-1", 5, snap::get, heartbeats::incrementAndGet,
                idx -> CompletableFuture.completedFuture(null), scheduler);

        CompletionStage<ReadBarrierResult> stage = barrier.appendAndAwaitNoOp(Duration.ofSeconds(2));
        assertEquals(1, heartbeats.get());
        assertFalse(stage.toCompletableFuture().isDone());

        barrier.onPeerAck("node-2", 3L, 10L, 3L);
        assertFalse(stage.toCompletableFuture().isDone(), "2/5 is minority; must wait for 3/5");

        barrier.onPeerAck("node-3", 3L, 10L, 3L);
        ReadBarrierResult res = stage.toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertEquals(10L, res.readIndex());
        assertEquals("node-1", res.leaderId());
        assertEquals(0, barrier.pendingCount());
    }

    @Test
    void timesOutInMinorityAndNeverReturnsStaleData() {
        AtomicReference<QuorumReadIndexBarrier.LeaderSnapshot> snap = new AtomicReference<>(
                new QuorumReadIndexBarrier.LeaderSnapshot(true, 3L, "node-1", 10L, 3L));

        QuorumReadIndexBarrier barrier = new QuorumReadIndexBarrier(
                "node-1", 5, snap::get, () -> {},
                idx -> CompletableFuture.completedFuture(null), scheduler);

        CompletionStage<ReadBarrierResult> stage = barrier.appendAndAwaitNoOp(Duration.ofMillis(120));
        barrier.onPeerAck("node-2", 3L, 10L, 3L); // only 2/5

        ExecutionException ex = assertThrows(ExecutionException.class,
                () -> stage.toCompletableFuture().get(1, TimeUnit.SECONDS));
        assertInstanceOf(TimeoutException.class, ex.getCause());
        assertEquals(0, barrier.pendingCount());
    }

    @Test
    void rejectsFollowerImmediatelyWithLeaderHint() {
        QuorumReadIndexBarrier barrier = new QuorumReadIndexBarrier(
                "node-2", 5,
                () -> new QuorumReadIndexBarrier.LeaderSnapshot(false, 3L, "node-1", 10L, 3L),
                () -> fail("must not trigger heartbeat on follower"),
                idx -> CompletableFuture.completedFuture(null), scheduler);

        ExecutionException ex = assertThrows(ExecutionException.class,
                () -> barrier.appendAndAwaitNoOp(Duration.ofSeconds(1)).toCompletableFuture().get());
        assertInstanceOf(NotLeaderException.class, ex.getCause());
        assertEquals("node-1", ((NotLeaderException) ex.getCause()).leaderHint());
    }

    @Test
    void failsPendingReadsWhenLeadershipIsLost() {
        AtomicReference<QuorumReadIndexBarrier.LeaderSnapshot> snap = new AtomicReference<>(
                new QuorumReadIndexBarrier.LeaderSnapshot(true, 3L, "node-1", 10L, 3L));

        QuorumReadIndexBarrier barrier = new QuorumReadIndexBarrier(
                "node-1", 5, snap::get, () -> {},
                idx -> CompletableFuture.completedFuture(null), scheduler);

        CompletionStage<ReadBarrierResult> stage = barrier.appendAndAwaitNoOp(Duration.ofSeconds(2));
        barrier.onLeadershipLost();

        ExecutionException ex = assertThrows(ExecutionException.class,
                () -> stage.toCompletableFuture().get(1, TimeUnit.SECONDS));
        assertInstanceOf(NotLeaderException.class, ex.getCause());
        assertEquals(0, barrier.pendingCount());
    }

    @Test
    void waitsUntilElectionNoOpCommitsWhenStartCommitIndexIsZero() throws Exception {
        AtomicReference<QuorumReadIndexBarrier.LeaderSnapshot> snap = new AtomicReference<>(
                new QuorumReadIndexBarrier.LeaderSnapshot(true, 1L, "node-1", 0L, 0L));

        QuorumReadIndexBarrier barrier = new QuorumReadIndexBarrier(
                "node-1", 5, snap::get, () -> {},
                idx -> CompletableFuture.completedFuture(null), scheduler);

        CompletionStage<ReadBarrierResult> stage = barrier.appendAndAwaitNoOp(Duration.ofSeconds(2));
        barrier.onPeerAck("node-2", 1L, 0L, 0L);
        assertFalse(stage.toCompletableFuture().isDone());

        // Election NO_OP at index 1 commits on 2nd peer ACK
        snap.set(new QuorumReadIndexBarrier.LeaderSnapshot(true, 1L, "node-1", 1L, 1L));
        barrier.onPeerAck("node-3", 1L, 1L, 1L);

        ReadBarrierResult res = stage.toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertEquals(1L, res.readIndex());
        assertEquals("node-1", res.leaderId());
    }

    @Test
    void doesNotDeadlockWhenOnPeerAckRunsOnSingleThreadedRaftLoop() throws Exception {
        // Simulates ElectionRuntime's single-threaded raftLoop where snapshotSupplier submits to raftLoop
        AtomicReference<QuorumReadIndexBarrier.LeaderSnapshot> snap = new AtomicReference<>(
                new QuorumReadIndexBarrier.LeaderSnapshot(true, 3L, "node-1", 8L, 3L));
        QuorumReadIndexBarrier barrier = new QuorumReadIndexBarrier(
                "node-1", 5,
                () -> {
                    try {
                        return executor.submit(snap::get).get(2, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                },
                () -> {},
                idx -> CompletableFuture.completedFuture(null),
                scheduler);

        CompletionStage<ReadBarrierResult> stage = barrier.appendAndAwaitNoOp(Duration.ofSeconds(2));
        // Deliver peer ACKs ON the single-threaded raftLoop (executor)
        executor.submit(() -> {
            barrier.onPeerAck("node-2", 3L, 8L, 3L);
            barrier.onPeerAck("node-3", 3L, 8L, 3L);
        }).get(1, TimeUnit.SECONDS);

        ReadBarrierResult res = stage.toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertEquals(8L, res.readIndex());
        assertEquals("node-1", res.leaderId());
    }
}
