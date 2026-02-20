package com.raft_consensus.core;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Phase 4: Fault Tolerance Tests
 *
 * Tests the core RAFT fault-tolerance properties against RaftNode directly
 * (no Spring context — RaftNode is framework-agnostic).
 *
 * Scenarios covered:
 *  1. Leader steps down when a higher term is observed
 *  2. New leader elected with majority votes
 *  3. Commit requires majority acknowledgement
 *  4. Old leader cannot accept commands after stepping down
 *  5. Follower catches up after missing entries (log replication)
 *  6. Log conflict resolution (stale entries are overwritten)
 *  7. Vote denied to candidate with stale term
 *  8. Vote denied to candidate with stale log
 *  9. Split-brain prevention (minority leader cannot commit)
 * 10. Rejoining node catches up via new leader's AppendEntries
 * 11. Term monotonically increases through elections and step-downs
 */
class RaftFaultToleranceTest {

    // ── Helpers ──────────────────────────────────────────────────────────────

    /** Create a node and immediately promote it to LEADER at term 1. */
    private RaftNode makeLeader(String id, List<String> peers) {
        RaftNode node = new RaftNode(id, peers);
        node.startElection();  // term → 1, state → CANDIDATE
        node.becomeLeader();   // state → LEADER, nextIndex/matchIndex initialised
        return node;
    }

    // ── Test 1 ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Leader steps down to FOLLOWER when it sees a higher term")
    void testLeaderStepsDownOnHigherTerm() {
        RaftNode leader = makeLeader("leader", List.of("peer1", "peer2"));
        assertThat(leader.getState()).isEqualTo(NodeState.LEADER);

        // A valid AppendEntries from a node with a higher term forces step-down
        leader.handleAppendEntries(5, "newLeader", 0, 0, List.of(), 0);

        assertThat(leader.getState()).isEqualTo(NodeState.FOLLOWER);
        assertThat(leader.getCurrentTerm()).isEqualTo(5);
        assertThat(leader.getCurrentLeaderId()).isEqualTo("newLeader");
    }

    // ── Test 2 ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Candidate wins election and becomes leader with majority votes")
    void testElectionWinWithMajority() {
        // 3-node cluster: candidate + 2 peers; majority = 2
        RaftNode candidate = new RaftNode("candidate", List.of("peer1", "peer2"));
        int term = candidate.startElection();

        assertThat(candidate.getState()).isEqualTo(NodeState.CANDIDATE);
        assertThat(term).isEqualTo(1);

        // Simulate one peer granting a vote (candidate already voted for itself = 2/2)
        boolean voteCounted = candidate.processVoteResponse(1, true);
        assertThat(voteCounted).isTrue();

        candidate.becomeLeader();
        assertThat(candidate.getState()).isEqualTo(NodeState.LEADER);
        assertThat(candidate.getCurrentTerm()).isEqualTo(1);
    }

    // ── Test 3 ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Leader commits only after a majority of nodes acknowledge the entry")
    void testCommitRequiresMajority() {
        // 5-node cluster: leader + 4 peers; majority = 3
        RaftNode leader = makeLeader("leader", List.of("p1", "p2", "p3", "p4"));
        leader.appendCommand("SET x 1");  // index 1

        // 1 ack → leader + p1 = 2 nodes, still short of majority (3)
        leader.handleAppendEntriesResponse("p1", true, 1, 1);
        assertThat(leader.getCommitIndex())
                .as("Should NOT be committed with only 2/5 nodes")
                .isEqualTo(0);

        // 2nd ack → leader + p1 + p2 = 3 nodes = majority → COMMITTED
        leader.handleAppendEntriesResponse("p2", true, 1, 1);
        assertThat(leader.getCommitIndex())
                .as("Should be committed once majority (3/5) acks")
                .isEqualTo(1);
        assertThat(leader.getStateMachine().getSnapshot()).containsEntry("x", "1");
    }

    // ── Test 4 ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Old leader rejects client commands after stepping down")
    void testOldLeaderCannotAcceptCommandsAfterStepDown() {
        RaftNode oldLeader = makeLeader("oldLeader", List.of("peer1", "peer2"));
        assertThat(oldLeader.getState()).isEqualTo(NodeState.LEADER);

        // New leader at higher term announces itself
        oldLeader.handleAppendEntries(2, "newLeader", 0, 0, List.of(), 0);
        assertThat(oldLeader.getState()).isEqualTo(NodeState.FOLLOWER);

        // appendCommand must return null for non-leaders
        RaftLogEntry entry = oldLeader.appendCommand("SET x 1");
        assertThat(entry).isNull();
    }

    // ── Test 5 ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Follower that was offline catches up via AppendEntries after rejoining")
    void testFollowerCatchesUpAfterMissingEntries() {
        // Leader commits entries 1-3 with help from one follower
        RaftNode leader = makeLeader("leader", List.of("peer1", "lateFollower"));
        leader.appendCommand("SET a 1");  // index 1
        leader.appendCommand("SET b 2");  // index 2
        leader.appendCommand("SET c 3");  // index 3

        // peer1 acks all 3: leader + peer1 = 2/3 = majority → committed
        leader.handleAppendEntriesResponse("peer1", true, 1, 3);
        assertThat(leader.getCommitIndex()).isEqualTo(3);

        // "lateFollower" was offline; it has no log
        RaftNode lateFollower = new RaftNode("lateFollower", List.of("leader", "peer1"));
        assertThat(lateFollower.getLogEntries()).isEmpty();

        // Leader's next heartbeat sends all 3 entries from index 1 (prevLogIndex=0)
        lateFollower.handleAppendEntries(
                leader.getCurrentTerm(), "leader",
                0, 0,
                leader.getLogEntries(),
                leader.getCommitIndex()
        );

        assertThat(lateFollower.getLogEntries()).hasSize(3);
        assertThat(lateFollower.getCommitIndex()).isEqualTo(3);
        assertThat(lateFollower.getStateMachine().getSnapshot())
                .containsEntry("a", "1")
                .containsEntry("b", "2")
                .containsEntry("c", "3");
    }

    // ── Test 6 ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Conflicting follower log entries are overwritten by the leader's correct entries")
    void testLogConflictResolution() {
        RaftNode follower = new RaftNode("follower", List.of("leader", "peer2"));

        // Follower received entries from an old leader (term 1)
        follower.handleAppendEntries(1, "oldLeader", 0, 0, List.of(
                new RaftLogEntry(1, 1, "SET x 1"),
                new RaftLogEntry(1, 2, "SET x STALE")
        ), 0);
        assertThat(follower.getLogEntries()).hasSize(2);

        // New leader (term 2) sends the correct entry for index 2.
        // prevLogIndex=1, prevLogTerm=1 matches → entry at index 2 conflicts → overwritten.
        follower.handleAppendEntries(2, "newLeader", 1, 1, List.of(
                new RaftLogEntry(2, 2, "SET x CORRECT")
        ), 2);

        assertThat(follower.getLogEntries()).hasSize(2);
        assertThat(follower.getLogEntries().get(1).getCommand()).isEqualTo("SET x CORRECT");
        // commitIndex=2 → both entries applied; last write wins
        assertThat(follower.getStateMachine().getSnapshot()).containsEntry("x", "CORRECT");
    }

    // ── Test 7 ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Vote is denied to a candidate with a stale term")
    void testVoteDeniedStaleTerm() {
        RaftNode voter = new RaftNode("voter", List.of("peer1", "peer2"));
        voter.startElection();  // voter is now at term 1

        // Candidate presents term 0 (older than voter's term 1)
        RaftNode.VoteResult result = voter.handleRequestVote(0, "staleCandidate", 0, 0);

        assertThat(result.voteGranted()).isFalse();
        assertThat(result.term()).isEqualTo(1);  // voter tells candidate its real term
    }

    // ── Test 8 ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Vote is denied to a candidate whose log is less up-to-date")
    void testVoteDeniedStaleLog() {
        RaftNode voter = new RaftNode("voter", List.of("peer1", "peer2"));

        // Voter has a 2-entry log at term 1
        voter.handleAppendEntries(1, "leader", 0, 0, List.of(
                new RaftLogEntry(1, 1, "SET a 1"),
                new RaftLogEntry(1, 2, "SET b 2")
        ), 0);
        // voter: lastLogIndex=2, lastLogTerm=1

        // Candidate at higher term (2) but empty log (lastLogIndex=0, lastLogTerm=0)
        // → its log is less up-to-date → vote denied
        RaftNode.VoteResult result = voter.handleRequestVote(2, "staleCandidate", 0, 0);

        assertThat(result.voteGranted()).isFalse();
    }

    // ── Test 9 ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Split-brain: isolated leader cannot commit (minority partition)")
    void testSplitBrainPrevention() {
        // 3-node cluster; majority = 2
        // Old leader is isolated — it cannot reach either peer.
        RaftNode isolatedLeader = makeLeader("oldLeader", List.of("peer1", "peer2"));
        isolatedLeader.appendCommand("SET danger splitBrain");

        // Zero acks received (isolated) → commit index stays at 0
        assertThat(isolatedLeader.getCommitIndex())
                .as("Isolated leader must not commit without majority")
                .isEqualTo(0);
        assertThat(isolatedLeader.getStateMachine().getSnapshot())
                .doesNotContainKey("danger");

        // Meanwhile the two peers elect a new leader at term 1
        RaftNode newLeader = new RaftNode("peer1", List.of("oldLeader", "peer2"));
        newLeader.startElection();                        // term → 1, CANDIDATE
        newLeader.processVoteResponse(1, true);           // peer2 grants vote
        newLeader.becomeLeader();
        assertThat(newLeader.getState()).isEqualTo(NodeState.LEADER);

        // Old leader eventually receives a heartbeat from the new leader → steps down
        isolatedLeader.handleAppendEntries(
                newLeader.getCurrentTerm(), "peer1", 0, 0, List.of(), 0);
        assertThat(isolatedLeader.getState()).isEqualTo(NodeState.FOLLOWER);

        // The uncommitted entry must never have been applied
        assertThat(isolatedLeader.getCommitIndex()).isEqualTo(0);
        assertThat(isolatedLeader.getStateMachine().getSnapshot()).isEmpty();
    }

    // ── Test 10 ──────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Old leader rejoins as follower and catches up with new leader's committed entries")
    void testOldLeaderCatchesUpAfterRejoining() {
        // New leader commits two entries while old leader was partitioned
        RaftNode newLeader = makeLeader("newLeader", List.of("oldLeader", "peer2"));
        newLeader.appendCommand("SET newKey value1");  // index 1
        newLeader.appendCommand("SET newKey value2");  // index 2

        // peer2 acks index 2: newLeader + peer2 = 2/3 = majority → committed
        newLeader.handleAppendEntriesResponse("peer2", true, 1, 2);
        assertThat(newLeader.getCommitIndex()).isEqualTo(2);

        // Old leader reconnects as a bare follower (no log)
        RaftNode rejoinedOldLeader = new RaftNode("oldLeader", List.of("newLeader", "peer2"));

        // New leader's next heartbeat/replication sends both entries from index 1
        rejoinedOldLeader.handleAppendEntries(
                newLeader.getCurrentTerm(), "newLeader",
                0, 0,
                newLeader.getLogEntries(),
                newLeader.getCommitIndex()
        );

        assertThat(rejoinedOldLeader.getState()).isEqualTo(NodeState.FOLLOWER);
        assertThat(rejoinedOldLeader.getCommitIndex()).isEqualTo(2);
        assertThat(rejoinedOldLeader.getStateMachine().getSnapshot())
                .containsEntry("newKey", "value2");
    }

    // ── Test 11 ──────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Term number increases monotonically across elections and step-downs")
    void testTermMonotonicallyIncreases() {
        RaftNode node = new RaftNode("node", List.of("peer1", "peer2"));
        assertThat(node.getCurrentTerm()).isEqualTo(0);

        node.startElection();
        assertThat(node.getCurrentTerm()).isEqualTo(1);

        // Step down on observing term 5
        node.handleAppendEntries(5, "someLeader", 0, 0, List.of(), 0);
        assertThat(node.getCurrentTerm()).isEqualTo(5);

        // Next election must use term 6 — never repeat or regress
        node.startElection();
        assertThat(node.getCurrentTerm()).isEqualTo(6);
    }
}
