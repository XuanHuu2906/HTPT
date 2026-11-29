package vn.nhom6.railway.raft.replication;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import vn.nhom6.railway.booking.RaftApplyAdapter;
import vn.nhom6.railway.booking.CommittedCommandApplier;
import vn.nhom6.railway.raft.core.RaftLogEntry;
import vn.nhom6.railway.raft.core.RaftState;
import vn.nhom6.railway.raft.core.RaftStateMachineApplier;
import vn.nhom6.railway.raft.core.Role;

class FailoverDemoTraceTest {

    private static final long SEED = 29_1137L;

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
                assertEquals(5L, n.state.lastApplied());
            }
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
            System.out.println("D29-2 BEFORE:");
            printTable(h);
            h.promote("node-2");
            h.appendNoOp();
            h.settle(800, "D29-2 failover");
            h.propagate("D29-2 failover");
            assertTrue(h.leader.state.currentTerm() >= 2L);
            assertTrue(h.leader.state.commitIndex() >= committed);
            assertEquals(Role.LEADER, h.leader.state.role());
            System.out.println("D29-2 AFTER:");
            printTable(h);
        }
    }

    @Test
    void d29RollbackSuffixNeverChangesCommittedPrefix() throws Exception {
        try (ReplicationCommitInvariantSuiteTest.Harness h =
                     ReplicationCommitInvariantSuiteTest.Harness.normal(SEED)) {
            h.runLeaderChangeWorkload();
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
            h.network.blockPeers(java.util.Set.of("node-2", "node-3", "node-4"));
            h.appendCommand(h.commandFor(99));
            h.runRounds(60, "D29-4 minority");
            assertEquals(committed, h.leader.state.commitIndex());
            assertEquals(h.leader.state.commitIndex(), h.leader.state.lastApplied());
            System.out.println("D29-4 BEFORE_MINORITY:");
            printTable(h);

            h.network.unblockAll();
            h.network.blockPeers(java.util.Set.of("node-4", "node-5"));
            h.runRounds(120, "D29-4 heal");
            h.settle(800, "D29-4 heal");
            h.propagate("D29-4 heal");
            assertTrue(h.leader.state.commitIndex() > committed);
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
            long durableApplied = h.nodes.get("node-1").repo.lastApplied();
            long committed = h.nodes.get("node-1").state.commitIndex();
            ReplicationCommitInvariantSuiteTest.Node node = h.nodes.get("node-1");

            List<RaftLogEntry> log = new ArrayList<>();
            for (long i = 1; i <= node.state.lastLogIndex(); i++) {
                log.add(node.state.entryAt(i));
            }
            RaftState restarted = RaftState.restore(
                    node.state.currentTerm(), node.state.votedFor(), log, durableApplied);
            assertEquals(durableApplied, restarted.commitIndex());
            assertEquals(durableApplied, restarted.lastApplied());

            CommittedCommandApplier sink =
                    new CommittedCommandApplier(node.repo);
            RaftStateMachineApplier applier = new RaftStateMachineApplier(
                    restarted, RaftApplyAdapter::decodeCommand, sink.commitListener());
            LogReplayCoordinator replay = new LogReplayCoordinator(
                    restarted, applier, node.repo::lastApplied, "node-1");
            LogReplayCoordinator.ReplayReport report = replay.replayOnStartup();

            assertFalse(report.outcome() == LogReplayCoordinator.Outcome.FAILED_CLOSED);
            assertEquals(committed, restarted.commitIndex());
            assertEquals(committed, restarted.lastApplied());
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
