package vn.nhom6.railway.raft.replication;

import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import vn.nhom6.railway.booking.BookingRequestHandler;
import vn.nhom6.railway.booking.BookingRequestHandler.NotLeaderException;
import vn.nhom6.railway.booking.BookingRequestHandler.ReadBarrierResult;
import vn.nhom6.railway.booking.BookingRequestHandler.ReadUnavailableException;

/**
 * Leader-side RAM-only Raft ReadIndex barrier (Raft thesis §6.4).
 *
 * <p>Guarantees linearizable reads without appending a {@code NO_OP} entry to {@code raft_log}
 * on every read:
 * <ol>
 *   <li>Verifies this node is currently {@code LEADER} in {@code currentTerm}.</li>
 *   <li>Triggers an empty heartbeat round ({@code replicateAll}) to confirm a majority quorum
 *       still recognizes this leader in {@code currentTerm}.</li>
 *   <li>Ensures at least one entry from {@code currentTerm} has been committed
 *       ({@code commitIndex >= 1 && commitTerm == currentTerm}).</li>
 *   <li>Awaits local state-machine apply up to {@code readIndex}, then returns
 *       {@link ReadBarrierResult}.</li>
 * </ol>
 */
public final class QuorumReadIndexBarrier implements BookingRequestHandler.ReadBarrier {

    public record LeaderSnapshot(
            boolean isLeader,
            long currentTerm,
            String leaderId,
            long commitIndex,
            long commitTerm) {}

    private final String localId;
    private final int requiredPeerAcks;
    private final Supplier<LeaderSnapshot> snapshotSupplier;
    private final Runnable heartbeatTrigger;
    private final RaftReadBarrier.AppliedAwaiter awaiter;
    private final RaftReplicationService.Scheduler scheduler;
    private final Set<PendingRead> pending = ConcurrentHashMap.newKeySet();

    public QuorumReadIndexBarrier(
            String localId,
            int clusterSize,
            Supplier<LeaderSnapshot> snapshotSupplier,
            Runnable heartbeatTrigger,
            RaftReadBarrier.AppliedAwaiter awaiter,
            RaftReplicationService.Scheduler scheduler) {
        this.localId = Objects.requireNonNull(localId, "localId");
        if (clusterSize < 1) {
            throw new IllegalArgumentException("clusterSize must be >= 1");
        }
        this.requiredPeerAcks = clusterSize / 2;
        this.snapshotSupplier = Objects.requireNonNull(snapshotSupplier, "snapshotSupplier");
        this.heartbeatTrigger = Objects.requireNonNull(heartbeatTrigger, "heartbeatTrigger");
        this.awaiter = Objects.requireNonNull(awaiter, "awaiter");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
    }

    @Override
    public CompletionStage<ReadBarrierResult> appendAndAwaitNoOp(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must be positive");
        }

        LeaderSnapshot snap = snapshotSupplier.get();
        if (!snap.isLeader()) {
            return CompletableFuture.failedFuture(new NotLeaderException(snap.leaderId()));
        }

        if (requiredPeerAcks == 0 && snap.commitIndex() >= 1 && snap.commitTerm() == snap.currentTerm()) {
            return awaitLocalApply(snap.currentTerm(), snap.commitIndex());
        }

        PendingRead request = new PendingRead(snap.currentTerm(), snap.commitIndex());
        pending.add(request);

        request.timeoutHandle = scheduler.schedule(() -> {
            if (request.finish()) {
                pending.remove(request);
                request.future.completeExceptionally(
                        new TimeoutException("ReadIndex quorum heartbeat timed out after " + timeout.toMillis() + "ms"));
            }
        }, timeout.toMillis());

        try {
            heartbeatTrigger.run();
        } catch (RuntimeException ex) {
            if (request.finish()) {
                pending.remove(request);
                request.cancelTimeout();
                request.future.completeExceptionally(
                        new ReadUnavailableException("Failed to trigger ReadIndex heartbeat: " + ex.getMessage()));
            }
        }

        return request.future;
    }

    /**
     * Called on the Raft event loop whenever a peer ACKs an AppendEntries (heartbeat or log batch)
     * in the Leader's current term.
     */
    public void onPeerAck(String peerId, long term, long commitIndex, long commitTerm) {
        if (pending.isEmpty()) {
            return;
        }
        for (PendingRead req : pending) {
            if (term != req.term) {
                if (req.finish()) {
                    pending.remove(req);
                    req.cancelTimeout();
                    req.future.completeExceptionally(new NotLeaderException(null));
                }
                continue;
            }
            req.ackedPeers.add(peerId);
            if (req.ackedPeers.size() >= requiredPeerAcks
                    && commitIndex >= 1
                    && commitTerm == req.term) {
                if (req.finish()) {
                    pending.remove(req);
                    req.cancelTimeout();
                    long effectiveReadIndex = req.startReadIndex >= 1 ? req.startReadIndex : commitIndex;
                    CompletableFuture<Void> applyFuture = awaiter.awaitIndex(effectiveReadIndex).toCompletableFuture();
                    if (applyFuture.isDone() && !applyFuture.isCompletedExceptionally()) {
                        // Already on Raft event loop with verified leadership, term, quorum, and local apply.
                        req.future.complete(new ReadBarrierResult(effectiveReadIndex, localId));
                    } else {
                        // Complete verification off the Raft loop thread to avoid self-deadlock on single-threaded loop.
                        applyFuture.thenApplyAsync(ignored -> {
                            LeaderSnapshot after = snapshotSupplier.get();
                            if (!after.isLeader() || after.currentTerm() != req.term) {
                                throw new java.util.concurrent.CompletionException(new NotLeaderException(after.leaderId()));
                            }
                            if (after.commitIndex() < effectiveReadIndex) {
                                throw new java.util.concurrent.CompletionException(
                                        new ReadUnavailableException("commitIndex behind readIndex"));
                            }
                            return new ReadBarrierResult(effectiveReadIndex, localId);
                        }).whenComplete((res, err) -> {
                            if (err != null) {
                                req.future.completeExceptionally(err);
                            } else {
                                req.future.complete(res);
                            }
                        });
                    }
                }
            }
        }
    }

    /** Called on the Raft event loop when this node steps down from Leader. */
    public void onLeadershipLost() {
        for (PendingRead req : pending) {
            if (req.finish()) {
                pending.remove(req);
                req.cancelTimeout();
                req.future.completeExceptionally(new NotLeaderException(null));
            }
        }
    }

    public int pendingCount() {
        return pending.size();
    }

    private CompletionStage<ReadBarrierResult> awaitLocalApply(long expectedTerm, long readIndex) {
        return awaiter.awaitIndex(readIndex).thenApplyAsync(ignored -> {
            LeaderSnapshot after = snapshotSupplier.get();
            if (!after.isLeader() || after.currentTerm() != expectedTerm) {
                throw new java.util.concurrent.CompletionException(new NotLeaderException(after.leaderId()));
            }
            if (after.commitIndex() < readIndex) {
                throw new java.util.concurrent.CompletionException(
                        new ReadUnavailableException("commitIndex behind readIndex"));
            }
            return new ReadBarrierResult(readIndex, localId);
        });
    }

    private static final class PendingRead {
        final long term;
        final long startReadIndex;
        final Set<String> ackedPeers = ConcurrentHashMap.newKeySet();
        final CompletableFuture<ReadBarrierResult> future = new CompletableFuture<>();
        final AtomicBoolean done = new AtomicBoolean(false);
        volatile RaftReplicationService.Scheduler.Cancellable timeoutHandle;

        PendingRead(long term, long startReadIndex) {
            this.term = term;
            this.startReadIndex = startReadIndex;
        }

        boolean finish() {
            return done.compareAndSet(false, true);
        }

        void cancelTimeout() {
            RaftReplicationService.Scheduler.Cancellable h = timeoutHandle;
            if (h != null) {
                h.cancel();
            }
        }
    }
}
