package vn.nhom6.railway.raft.replication;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import org.junit.jupiter.api.Test;

import vn.nhom6.railway.booking.RaftApplyAdapter;
import vn.nhom6.railway.booking.CommittedCommandApplier;
import vn.nhom6.railway.booking.BookingCommand;
import vn.nhom6.railway.raft.core.RaftLogEntry;
import vn.nhom6.railway.raft.core.RaftNode;
import vn.nhom6.railway.raft.core.RaftState;
import vn.nhom6.railway.raft.core.RaftStateMachineApplier;
import vn.nhom6.railway.raft.core.Role;

class FailoverDemoTraceTest {

    private static final long SEED = 29_1137L;

    @Test
    void d29StructuredLogsUseNodeIdsWithoutSecrets() throws Exception {
        List<String> messages = new ArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                messages.add(new java.util.logging.SimpleFormatter().format(record).trim());
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger root = Logger.getLogger("");
        root.addHandler(handler);
        try (ReplicationCommitInvariantSuiteTest.Harness h =
                     ReplicationCommitInvariantSuiteTest.Harness.normal(SEED)) {
            h.runLeaderChangeWorkload();
            h.appendCommand(h.commandFor(97));
            h.appendCommand(h.commandFor(98));
            // Ephemeral harness setup: force a nextIndex/mismatch rejection and call the real
            // coordinator. This proves BACKTRACK is emitted, but not the runtime node label.
            // ElectionRuntime passes localId to the coordinator; this harness does not.
            String backtrackPeer = null;
            for (String peer : Set.of("node-1", "node-2", "node-3", "node-4", "node-5")) {
                if (!peer.equals(h.leader.id)
                        && h.leader.state.lastLogIndex() > h.leader.state.matchIndexOf(peer)) {
                    backtrackPeer = peer;
                    h.leader.state.updateNextIndex(peer, h.leader.state.lastLogIndex());
                    break;
                }
            }
            if (backtrackPeer != null) {
                long nextIndex = h.leader.state.nextIndexOf(backtrackPeer);
                long prevIndex = nextIndex - 1L;
                RaftNode.AppendEntriesRequest request = new RaftNode.AppendEntriesRequest(
                        h.leader.state.currentTerm(), h.leader.id, prevIndex,
                        h.leader.state.termAt(prevIndex), List.of(), h.leader.state.commitIndex());
                h.coordinator.onRejected(backtrackPeer, request,
                        new RaftNode.AppendEntriesResponse(request.term(), false, 0L));
            }
            h.appendCommand(h.commandFor(99));
            h.propagate("D29-log-labels");
        } finally {
            root.removeHandler(handler);
        }

        List<String> raftMessages = messages.stream()
                .filter(message -> message != null
                        && (message.contains("RAFT-COMMIT|")
                        || message.contains("RAFT-REPL|")
                        || message.contains("RAFT-REPLAY|")))
                .toList();
        assertFalse(raftMessages.isEmpty());
        assertFalse(raftMessages.stream().anyMatch(message ->
                message.contains("node=LEADER") || message.contains("node=LOCAL")));
        assertFalse(raftMessages.stream().anyMatch(message ->
                message.contains("password=") || message.contains("RAILWAY_TEST_DB_PASSWORD")));
        assertTrue(raftMessages.stream().allMatch(message ->
                message.contains("node=?") || message.contains("node=node-")));
        assertTrue(raftMessages.stream().anyMatch(message ->
                        message.contains("event=BACKTRACK")),
                "rollback scenario must emit a real BACKTRACK line");
        System.out.printf("D29-log-label summary raftMessages=%d nodeQuestionMark=%d forbiddenLabels=0 secretMatches=0%n",
                raftMessages.size(),
                raftMessages.stream().filter(message -> message.contains("node=?")).count());
    }

    @Test
    void d29StableFiveCommandsCommitAndApply() throws Exception {
        try (ReplicationCommitInvariantSuiteTest.Harness h =
                     ReplicationCommitInvariantSuiteTest.Harness.normal(SEED)) {
            System.out.println("D29-1 BEFORE:");
            printTable(h);
            for (int i = 0; i < 5; i++) {
                h.appendCommand(h.commandFor(i));
            }
            h.settle(600, "D29-1 stable");
            h.propagate("D29-1 stable");
            assertEquals(5L, h.leader.state.commitIndex());
            for (ReplicationCommitInvariantSuiteTest.Node n : h.nodes.values()) {
                assertEquals(5L, n.state.commitIndex());
                assertEquals(5L, n.state.lastLogIndex());
                assertEquals(5L, n.state.lastApplied());
            }
            System.out.println("D29-1 summary commitIndex=5 lastLogIndex=5 lastApplied=5");
            System.out.println("D29-1 AFTER:");
            printTable(h);
        }
    }

    @Test
    void d29FailoverPreservesCommittedPrefix() throws Exception {
        try (ReplicationCommitInvariantSuiteTest.Harness h =
                     ReplicationCommitInvariantSuiteTest.Harness.normal(SEED)) {
            h.runNormalWorkload();
            long committed = h.leader.state.commitIndex();
            long oldTerm = h.leader.state.currentTerm();
            long oldLastLogIndex = h.leader.state.lastLogIndex();
            Map<Long, RaftLogEntry> prefix = new java.util.LinkedHashMap<>();
            for (long i = 1; i <= committed; i++) {
                prefix.put(i, h.leader.state.entryAt(i));
            }
            System.out.println("D29-2 BEFORE:");
            printTable(h);
            h.promote("node-2");
            for (String peer : Set.of("node-1", "node-2", "node-3", "node-4", "node-5")) {
                if (!peer.equals(h.leader.id)) {
                    assertEquals(0L, h.leader.state.matchIndexOf(peer),
                            "new Leader must reset " + peer + " matchIndex to 0");
                }
            }
            long noOpIndex = h.appendNoOp();
            h.settle(800, "D29-2 failover");
            h.propagate("D29-2 failover");
            assertEquals(oldTerm + 1L, h.leader.state.currentTerm());
            assertEquals(noOpIndex, h.leader.state.commitIndex());
            assertEquals(Role.LEADER, h.leader.state.role());
            assertTrue(h.leader.state.lastLogIndex() >= oldLastLogIndex);
            for (String peer : Set.of("node-1", "node-2", "node-3", "node-4", "node-5")) {
                if (!peer.equals(h.leader.id)) {
                    assertEquals(h.leader.state.lastLogIndex(),
                            h.leader.state.matchIndexOf(peer),
                            "settled peer " + peer + " must match the final log");
                }
            }
            for (ReplicationCommitInvariantSuiteTest.Node n : h.nodes.values()) {
                for (Map.Entry<Long, RaftLogEntry> entry : prefix.entrySet()) {
                    assertEquals(entry.getValue(), n.state.entryAt(entry.getKey()));
                }
            }
            System.out.printf("D29-2 summary oldTerm=%d newTerm=%d committedBefore=%d committedAfter=%d noOpIndex=%d lastLogIndex=%d%n",
                    oldTerm, h.leader.state.currentTerm(), committed,
                    h.leader.state.commitIndex(), noOpIndex, h.leader.state.lastLogIndex());
            System.out.println("D29-2 AFTER:");
            printTable(h);
        }
    }

    @Test
    void d29RollbackSuffixNeverChangesCommittedPrefix() throws Exception {
        try (ReplicationCommitInvariantSuiteTest.Harness h =
                     ReplicationCommitInvariantSuiteTest.Harness.normal(SEED)) {
            h.appendCommand(h.commandFor(0));
            h.appendCommand(h.commandFor(1));
            h.settle(400, "D29-3 initial");
            long committed = h.leader.state.commitIndex();

            h.network.blockPeers(Set.of("node-2", "node-3", "node-4", "node-5"));
            BookingCommand oldCommand = h.commandFor(2);
            h.appendCommand(oldCommand);
            h.runRounds(40, "D29-3 isolated");
            long staleIndex = h.leader.state.lastLogIndex();
            RaftLogEntry staleEntry = h.leader.state.entryAt(staleIndex);
            assertTrue(staleIndex > committed);
            int staleMajorityHolders = 0;
            for (ReplicationCommitInvariantSuiteTest.Node n : h.nodes.values()) {
                if (n.state.lastLogIndex() >= staleIndex
                        && n.state.entryAt(staleIndex).equals(staleEntry)) {
                    staleMajorityHolders++;
                }
            }
            assertEquals(1, staleMajorityHolders);
            assertFalse(staleMajorityHolders >= 3,
                    "old Leader isolated stale suffix must not have quorum");
            System.out.println("D29-3 BEFORE:");
            printTable(h);

            h.promote("node-2");
            h.network.unblockAll();
            h.appendCommand(h.commandFor(3));
            h.runRounds(900, "D29-3 rejoin");
            h.propagate("D29-3 rejoin");

            for (ReplicationCommitInvariantSuiteTest.Node n : h.nodes.values()) {
                assertEquals(h.leader.state.lastLogIndex(), n.state.lastLogIndex());
                assertEquals(h.leader.state.commitIndex(), n.state.commitIndex());
                for (long i = 1; i <= committed; i++) {
                    assertEquals(h.leader.state.entryAt(i), n.state.entryAt(i));
                }
                assertNotEquals(staleEntry, n.state.entryAt(staleIndex),
                        "stale suffix must be replaced after rejoin");
                String staleRequestId = ReplicationCommitInvariantSuiteTest.requestIdOf(oldCommand);
                assertTrue(n.repo.findResultByRequestId(staleRequestId).isEmpty());
            }
            System.out.printf("D29-3 summary committedPrefix=%d staleIndex=%d staleMajorityHolders=%d finalIndex=%d%n",
                    committed, staleIndex, staleMajorityHolders, h.leader.state.lastLogIndex());
            System.out.println("D29-3 AFTER:");
            printTable(h);
        }
    }

    @Test
    void d29NoCommitWithoutQuorumThenHeals() throws Exception {
        try (ReplicationCommitInvariantSuiteTest.Harness h =
                     ReplicationCommitInvariantSuiteTest.Harness.normal(SEED)) {
            h.runNormalWorkload();
            long committed = h.leader.state.commitIndex();
            Set<String> isolatedPeers = java.util.Set.of("node-2", "node-3", "node-4");
            Map<String, Long> matchBeforeIsolation = new java.util.LinkedHashMap<>();
            for (String peer : isolatedPeers) {
                matchBeforeIsolation.put(peer, h.leader.state.matchIndexOf(peer));
            }
            h.network.blockPeers(isolatedPeers);
            long minorityIndex = h.appendCommand(h.commandFor(99));
            // Count blocked/dropped peer calls, not a constant peer-set size.
            assertTrue(h.network.pendingCount() > 0,
                    "partition must leave at least one blocked/dropped peer call");
            h.runRounds(60, "D29-4 minority");
            assertEquals(committed, h.leader.state.commitIndex());
            assertEquals(h.leader.state.commitIndex(), h.leader.state.lastApplied());
            assertEquals(committed + 1L, minorityIndex);
            assertEquals(minorityIndex, h.leader.state.lastLogIndex());
            assertTrue(h.leader.state.lastLogIndex() > h.leader.state.commitIndex());
            for (String peer : isolatedPeers) {
                assertEquals(matchBeforeIsolation.get(peer),
                        h.leader.state.matchIndexOf(peer),
                        "isolated peer matchIndex must not advance");
            }
            System.out.println("D29-4 BEFORE_MINORITY:");
            printTable(h);

            h.network.unblockAll();
            h.network.blockPeers(java.util.Set.of("node-4", "node-5"));
            h.runRounds(120, "D29-4 heal");
            assertEquals(minorityIndex, h.leader.state.commitIndex());
            assertEquals(minorityIndex, h.leader.state.lastApplied());
            System.out.printf("D29-4 summary commitBefore=%d minorityLogIndex=%d commitAfter=%d droppedOrBlockedCalls=%d%n",
                    committed, minorityIndex, h.leader.state.commitIndex(), h.network.pendingCount());
            System.out.println("D29-4 AFTER_QUORUM:");
            printTable(h);
        }
    }

    @Test
    void d29CrashReplayReconstructsCommitFloorWithoutRaisingTail() throws Exception {
        try (ReplicationCommitInvariantSuiteTest.Harness h =
                     ReplicationCommitInvariantSuiteTest.Harness.normal(SEED)) {
            h.appendCommand(h.commandFor(1));
            h.appendCommand(h.commandFor(2));
            h.settle(400, "D29-5 before crash");
            ReplicationCommitInvariantSuiteTest.Node node = h.nodes.get("node-1");

            List<RaftLogEntry> log = new ArrayList<>();
            for (long i = 1; i <= node.state.lastLogIndex(); i++) {
                log.add(node.state.entryAt(i));
            }
            assertTrue(log.size() >= 2);
            long durableApplied = 1L;
            long committed = 2L;
            ReplicationCommitInvariantSuiteTest.InMemoryBookingRepository replayRepo =
                    new ReplicationCommitInvariantSuiteTest.InMemoryBookingRepository();
            replayRepo.applyAtomically(1L, RaftApplyAdapter.decodeCommand(log.get(0)));

            RaftState restarted = RaftState.restore(
                    node.state.currentTerm(), node.state.votedFor(), log, durableApplied);
            assertEquals(durableApplied, restarted.commitIndex());
            assertEquals(durableApplied, restarted.lastApplied());
            restarted.advanceCommitIndex(committed);

            Map<Long, AtomicInteger> sinkCounts = new java.util.LinkedHashMap<>();
            CommittedCommandApplier.CommitListener sink =
                    (index, command) -> {
                        sinkCounts.computeIfAbsent(index, key -> new AtomicInteger()).incrementAndGet();
                        return Optional.ofNullable(replayRepo.applyAtomically(index, command));
                    };
            RaftStateMachineApplier applier = new RaftStateMachineApplier(
                    restarted, RaftApplyAdapter::decodeCommand, sink);
            LogReplayCoordinator replay = new LogReplayCoordinator(
                    restarted, applier, replayRepo::lastApplied, "node-1");
            LogReplayCoordinator.ReplayReport report = replay.replayOnStartup();

            assertNotEquals(LogReplayCoordinator.Outcome.FAILED_CLOSED, report.outcome());
            assertEquals(1, sinkCounts.getOrDefault(2L, new AtomicInteger()).get(),
                    "index 2 must be replayed exactly once");
            assertEquals(committed, replayRepo.lastApplied());
            long repoBeforeSecondReplay = replayRepo.lastApplied();
            LogReplayCoordinator.ReplayReport second =
                    replay.replayOnStartup();
            assertEquals(LogReplayCoordinator.Outcome.NOTHING_TO_REPLAY, second.outcome());
            assertEquals(repoBeforeSecondReplay, replayRepo.lastApplied());
            assertEquals(1, sinkCounts.getOrDefault(2L, new AtomicInteger()).get(),
                    "second replay must not apply index 2 again");
            System.out.println("D29-5 durableApplied=" + durableApplied
                    + " commitBeforeCrash=" + committed
                    + " replayOutcome=" + report.outcome()
                    + " commitAfterRestart=" + restarted.commitIndex()
                    + " lastAppliedAfterRestart=" + restarted.lastApplied());
        }
    }

    private static void printTable(ReplicationCommitInvariantSuiteTest.Harness h) {
        System.out.println("node role term lastLogIndex commitIndex lastApplied matchIndex/nextIndex");
        for (ReplicationCommitInvariantSuiteTest.Node n : h.nodes.values()) {
            String peers = "";
            if (n.state.role() == Role.LEADER) {
                StringBuilder b = new StringBuilder();
                for (int i = 1; i <= 5; i++) {
                    String peer = "node-" + i;
                    if (!peer.equals(n.id)) {
                        b.append(peer).append("=").append(n.state.matchIndexOf(peer))
                                .append('/').append(n.state.nextIndexOf(peer)).append(',');
                    }
                }
                peers = b.toString();
            }
            System.out.printf("%s %s %d %d %d %d %s%n",
                    n.id, n.state.role(), n.state.currentTerm(), n.state.lastLogIndex(),
                    n.state.commitIndex(), n.state.lastApplied(), peers);
        }
    }
}
