package vn.nhom6.railway.raft.election;

import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.JsonNode;
import vn.nhom6.railway.networking.HandlerRegistry;
import vn.nhom6.railway.protocol.codec.MessageCodec;
import vn.nhom6.railway.protocol.dto.MessageEnvelope;
import vn.nhom6.railway.protocol.dto.MessageType;
import vn.nhom6.railway.protocol.dto.RequestVoteRequestDto;
import vn.nhom6.railway.raft.core.RaftNode;
import vn.nhom6.railway.raft.core.PersistentRaftNode;
import vn.nhom6.railway.protocol.dto.AppendEntriesRequestDto;
import vn.nhom6.railway.raft.core.RaftState;
import vn.nhom6.railway.raft.core.RaftStorage;
import vn.nhom6.railway.raft.core.RaftNode.AppendEntriesResponse;

/** Per-node election lifecycle. Core and transport adapters remain owned by their modules. */
public final class RaftElectionComponent implements AutoCloseable {
    private final String localId;
    private final ScheduledThreadPoolExecutor loop;
    private final CandidateElection election;
    private final ElectionTimer timer;
    private final RaftState state;
    private final RaftNode core;
    private final HigherTermHandler higherTermHandler;
    private LeaderHeartbeatScheduler heartbeat;
    private HeartbeatStateCoordinator heartbeatCoordinator;
    private boolean heartbeatActive;
    private final ElectionConfig config;
    private final Consumer<Exception> onFailure;
    private Runnable onBecomeLeaderHook = () -> {};
    private Runnable onStepDownHook = () -> {};
    private boolean failed;
    private volatile boolean closed;
    private volatile Thread raftThread;

    /** Loop-serialized wiring view used by ElectionRuntime to compose replication/commit/apply. */
    public record WiringContext(
            RaftState state,
            RaftNode core,
            ScheduledThreadPoolExecutor loop,
            HigherTermHandler higherTermHandler,
            Consumer<Exception> onFailure) { }

    /** Factory must retain exactly the restored state passed here, without reloading storage. */
    @FunctionalInterface
    public interface CoreFactory {
        RaftNode create(RaftState state, RaftStorage storage) throws Exception;
    }

    public RaftElectionComponent(String localId, RaftStorage storage, CoreFactory coreFactory,
            CandidateElection.VoteTransport transport, ElectionConfig config,
            Consumer<Exception> onFailure, Runnable onLeader) throws Exception {
        this.localId = Objects.requireNonNull(localId);
        this.onFailure = Objects.requireNonNull(onFailure);
        Objects.requireNonNull(storage);
        var persisted = storage.load();
        state = RaftState.restore(persisted.currentTerm(), persisted.votedFor(),
                persisted.log(), persisted.lastApplied());
        core = Objects.requireNonNull(coreFactory.create(state, storage));
        this.config = Objects.requireNonNull(config);
        var persistence = core instanceof PersistentRaftNode durable
                ? durable.persistence() : new PersistentElectionState(state, storage);
        loop = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, "raft-election-" + localId);
            raftThread = thread;
            thread.setDaemon(true);
            return thread;
        });
        loop.setRemoveOnCancelPolicy(true);
        higherTermHandler = new HigherTermHandler(state, term -> {
            long prevTerm = state.currentTerm();
            if (core instanceof PersistentRaftNode durable) durable.observeHigherTerm(term);
            else persistence.observeHigherTerm(term);
            System.out.println("[RAFT-VOTE] node=" + localId + " STEP_DOWN term="
                    + prevTerm + "->" + term + " role=FOLLOWER");
        }, this::stopHeartbeat, this::timerStart);
        // Commit propagation hook for the replication module (TV4-D16)
        HeartbeatStateCoordinator.CommitPropagationHook commitHook = newCommitIndex -> {
            // The heartbeat scheduler reads state.commitIndex() directly at send time,
            // but we track it here for visibility and potential future use.
        };

        election = new CandidateElection(localId, core, state, (peer, request, reply) ->
                transport.requestVote(peer, request, response -> {
                    if (closed) return;
                    try {
                        loop.execute(() -> {
                            if (closed || failed) return;
                            try { reply.receive(response); }
                            catch (Exception failure) { fail(failure); }
                        });
                    } catch (java.util.concurrent.RejectedExecutionException shutdown) {
                        if (!closed) throw shutdown;
                    }
                }), higherTermHandler, () -> {
                    timerStop();
                    System.out.println("[RAFT] node=" + localId + " role=LEADER term=" + state.currentTerm());
                    onBecomeLeaderHook.run();
                    if (heartbeatCoordinator != null) {
                        heartbeatActive = true;
                        heartbeatCoordinator.start();
                    } else if (heartbeat != null) {
                        heartbeatActive = true;
                        heartbeat.start();
                    }
                    onLeader.run();
                });
        timer = new ElectionTimer(election, loop, config, this::fail);
        if (core instanceof PersistentRaftNode durable) durable.bindLifecycle(timer, this::stopHeartbeat);
    }

    private void timerStart() { timer.start(); }
    private void timerStop() { timer.stop(); }

    /** Register only in NodeMain's peer registry, never its client registry. */
    public void register(HandlerRegistry peerRegistry) {
        peerRegistry.register(MessageType.REQUEST_VOTE, this::handleVote);
        if (core instanceof PersistentRaftNode) {
            peerRegistry.register(MessageType.APPEND_ENTRIES, this::handleAppend);
        }
    }

    /** Runtime adapters enqueue callbacks onto this same serialized loop. */
    public void execute(Runnable task) {
        if (closed) return;
        try {
            loop.execute(() -> {
                if (closed || failed) return;
                try { task.run(); }
                catch (RuntimeException failure) { fail(failure); }
            });
        } catch (java.util.concurrent.RejectedExecutionException shutdown) {
            if (!closed) throw shutdown;
        }
    }

    public void configureHeartbeat(LeaderHeartbeatScheduler.HeartbeatTransport transport) throws Exception {
        call(() -> {
            if (heartbeat != null) throw new IllegalStateException("heartbeat already configured");
            heartbeat = new LeaderHeartbeatScheduler(localId, state, loop, config, transport,
                    higherTermHandler, this::fail);
            heartbeatCoordinator = new HeartbeatStateCoordinator(localId, state, heartbeat,
                    newCommitIndex -> { /* tracked for visibility */ },
                    higherTermHandler, this::fail);
            return null;
        });
    }

    /**
     * Composes replication/commit/apply hooks on this component's serialized Raft event loop.
     */
    public void configureWiring(
            Consumer<WiringContext> configurator,
            Runnable onBecomeLeader,
            Runnable onStepDown) throws Exception {
        Objects.requireNonNull(configurator, "configurator");
        Objects.requireNonNull(onBecomeLeader, "onBecomeLeader");
        Objects.requireNonNull(onStepDown, "onStepDown");
        call(() -> {
            requireHealthy();
            this.onBecomeLeaderHook = onBecomeLeader;
            this.onStepDownHook = onStepDown;
            configurator.accept(new WiringContext(state, core, loop, higherTermHandler, this::fail));
            return null;
        });
    }

    /**
     * Executes a task synchronously on this component's single serialized Raft event loop.
     * Safe to invoke from client TCP threads; if already on the Raft thread, runs inline.
     */
    public <T> T submitOnLoop(Callable<T> task) throws Exception {
        Objects.requireNonNull(task, "task");
        if (Thread.currentThread() == raftThread) {
            if (closed) throw new IllegalStateException("Election component closed");
            return task.call();
        }
        return call(task);
    }

    /**
     * Surfaces a higher term discovered by replication onto the shared HigherTermHandler.
     * Must be invoked on the serialized Raft event loop.
     */
    public void observeHigherTermFromReplication(long term) {
        if (closed || failed) return;
        try {
            if (term > state.currentTerm()) {
                higherTermHandler.observe(term);
            }
        } catch (Exception failure) {
            fail(failure);
        }
    }

    /**
     * Called by the replication module (TV4-D16) when commitIndex advances.
     * Ensures the next heartbeat carries the updated leaderCommit.
     */
    public void onCommitIndexAdvanced(long newCommitIndex) {
        if (heartbeatCoordinator != null) {
            heartbeatCoordinator.onCommitIndexAdvanced(newCommitIndex);
        }
    }

    private void stopHeartbeat() {
        if (heartbeatCoordinator != null) {
            heartbeatCoordinator.stop();
        } else if (heartbeat != null) {
            heartbeat.stop();
        }
        onStepDownHook.run();
        if (heartbeatActive) {
            heartbeatActive = false;
            System.out.println("[RAFT] node=" + localId + " heartbeat=STOPPED term=" + state.currentTerm());
        }
    }

    private MessageEnvelope<?> handleAppend(MessageEnvelope<JsonNode> request) throws Exception {
        var dto = MessageCodec.decodePayload(request, AppendEntriesRequestDto.class);
        dto.validate();
        if (!election.isVoter(request.getSenderId()) || localId.equals(request.getSenderId())
                || !request.getSenderId().equals(dto.getLeaderId())) {
            throw new IllegalArgumentException("AppendEntries sender must be the remote leader voter");
        }
        return call(() -> {
            requireHealthy();
            try {
                var response = ((PersistentRaftNode) core).handleAppendEntries(dto, request.getSenderId());
                return MessageEnvelope.createResponse(request.getMessageId(),
                        MessageType.APPEND_ENTRIES_RESPONSE, localId, response);
            } catch (RaftStorage.RaftStorageException | IllegalStateException failure) {
                fail(failure);
                throw failure;
            }
        });
    }

    private MessageEnvelope<?> handleVote(MessageEnvelope<JsonNode> request) throws Exception {
        RequestVoteRequestDto dto;
        try { dto = MessageCodec.decodePayload(request, RequestVoteRequestDto.class); }
        catch (com.fasterxml.jackson.core.JsonProcessingException invalid) {
            throw new IllegalArgumentException("Invalid RequestVote payload", invalid);
        }
        dto.validate();
        if (!election.isVoter(request.getSenderId())
                || !request.getSenderId().equals(dto.getCandidateId())
                || localId.equals(request.getSenderId())) {
            throw new IllegalArgumentException("RequestVote sender must be the remote candidate voter");
        }
        return call(() -> {
            requireHealthy();
            try {
                var response = election.handleRequestVote(dto);
                System.out.println("[RAFT-VOTE] node=" + localId
                        + (response.voteGranted() ? " VOTE_GRANTED" : " VOTE_DENIED")
                        + " to=" + dto.getCandidateId()
                        + " term=" + dto.getTerm()
                        + " currentTerm=" + state.currentTerm());
                if (state.role() != vn.nhom6.railway.raft.core.Role.LEADER) stopHeartbeat();
                timer.onVoteDecision(dto.getTerm(), response.voteGranted());
                // A leader's stopped timer must be armed even when a higher-term vote is denied.
                if (state.role() == vn.nhom6.railway.raft.core.Role.FOLLOWER) timer.start();
                return MessageEnvelope.createResponse(request.getMessageId(),
                        MessageType.REQUEST_VOTE_RESPONSE, localId, response);
            } catch (RaftStorage.RaftStorageException failure) {
                fail(failure);
                throw failure;
            }
        });
    }

    public void start() throws Exception {
        call(() -> { requireHealthy(); timer.start(); return null; });
    }

    /** Coherent snapshot for the monitor, read on the same Raft loop as mutations. */
    public Status status() throws Exception {
        return call(() -> new Status(state.role().name(), state.currentTerm(),
                state.commitIndex(), state.lastApplied(), !failed));
    }

    /** Extended coherent snapshot including leaderId and lastLogIndex for NODE_STATUS & LeaderRouter. */
    public DetailedStatus detailedStatus() throws Exception {
        return submitOnLoop(() -> {
            String knownLeader = state.role() == vn.nhom6.railway.raft.core.Role.LEADER
                    ? localId
                    : state.leaderId();
            return new DetailedStatus(
                    state.role().name(),
                    state.currentTerm(),
                    knownLeader,
                    state.lastLogIndex(),
                    state.commitIndex(),
                    state.lastApplied(),
                    !failed);
        });
    }

    public record Status(String role, long currentTerm, long commitIndex,
            long lastApplied, boolean storageHealthy) { }

    public record DetailedStatus(String role, long currentTerm, String leaderId,
            long lastLogIndex, long commitIndex, long lastApplied, boolean storageHealthy) { }

    private void fail(Exception failure) {
        if (failed) return;
        failed = true;
        timer.close();
        if (heartbeatCoordinator != null) {
            heartbeatCoordinator.close();
        } else if (heartbeat != null) {
            heartbeat.close();
        }
        try {
            onStepDownHook.run();
        } catch (RuntimeException ignored) { }
        onFailure.accept(failure);
    }

    private void requireHealthy() {
        if (failed || closed) throw new IllegalStateException("Election unavailable; reload storage before reuse");
    }

    private <T> T call(Callable<T> task) throws Exception {
        if (closed) throw new IllegalStateException("Election component closed");
        try { return loop.submit(task).get(); }
        catch (ExecutionException failure) {
            if (failure.getCause() instanceof Exception cause) throw cause;
            throw new IllegalStateException(failure.getCause());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        }
    }

    @Override public synchronized void close() {
        if (closed) return;
        // Cancellation is safe from the event-loop failure callback as well as NodeMain.stop.
        try {
            if (Thread.currentThread() == raftThread) {
                timer.close();
                if (heartbeatCoordinator != null) {
                    heartbeatCoordinator.close();
                } else if (heartbeat != null) {
                    heartbeat.close();
                }
            } else {
                call(() -> {
                    timer.close();
                    if (heartbeatCoordinator != null) {
                        heartbeatCoordinator.close();
                    } else if (heartbeat != null) {
                        heartbeat.close();
                    }
                    return null;
                });
            }
        } catch (Exception shutdown) {
            onFailure.accept(shutdown);
        } finally {
            closed = true;
            loop.shutdownNow();
        }
    }
}
