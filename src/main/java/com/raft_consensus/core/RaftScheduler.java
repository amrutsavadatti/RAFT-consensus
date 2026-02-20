package com.raft_consensus.core;

import com.raft_consensus.config.RaftProperties;
import com.raft_consensus.grpc.*;
import com.raft_consensus.grpc.client.RaftGrpcClient;
import com.raft_consensus.grpc.server.RaftGrpcService;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Manages RAFT election timeouts and leader heartbeats.
 * This is the "tick" that drives the RAFT algorithm.
 */
@Component
public class RaftScheduler implements RaftGrpcService.ElectionTimerResetter {

    private static final Logger log = LoggerFactory.getLogger(RaftScheduler.class);

    private final RaftNode raftNode;
    private final RaftGrpcClient grpcClient;
    private final RaftProperties properties;
    private final Random random = new Random();

    /** Timestamp of the last valid heartbeat or vote grant */
    private final AtomicLong lastHeartbeat = new AtomicLong(System.currentTimeMillis());

    /** Current election timeout (randomized). Volatile so REST threads can safely read it. */
    private volatile long electionTimeout;

    public RaftScheduler(RaftNode raftNode, RaftGrpcClient grpcClient, RaftProperties properties) {
        this.raftNode = raftNode;
        this.grpcClient = grpcClient;
        this.properties = properties;
    }

    @PostConstruct
    public void init() {
        randomizeElectionTimeout();
        log.info("[{}] Scheduler started. Election timeout: {}ms",
                raftNode.getNodeId(), electionTimeout);
    }

    @Override
    public void resetElectionTimer() {
        lastHeartbeat.set(System.currentTimeMillis());
        randomizeElectionTimeout();
    }

    private void randomizeElectionTimeout() {
        electionTimeout = properties.getElectionTimeoutMin() +
                random.nextInt(properties.getElectionTimeoutMax() - properties.getElectionTimeoutMin());
    }

    /**
     * Runs every 100ms to check if election timeout has expired.
     * If this node is a follower/candidate and hasn't heard from a leader,
     * it starts an election.
     */
    @Scheduled(fixedRate = 100)
    public void electionTick() {
        if (raftNode.getState() == NodeState.LEADER) {
            return;  // Leaders don't need election timeouts
        }

        long elapsed = System.currentTimeMillis() - lastHeartbeat.get();
        if (elapsed >= electionTimeout) {
            log.info("[{}] Election timeout expired ({}ms >= {}ms). Starting election...",
                    raftNode.getNodeId(), elapsed, electionTimeout);
            startElection();
        }
    }

    /**
     * Leaders send per-peer AppendEntries with tailored log entries.
     * This serves as both heartbeat and log replication.
     */
    @Scheduled(fixedRateString = "${raft.heartbeat-interval:500}")
    public void heartbeatTick() {
        if (raftNode.getState() != NodeState.LEADER) {
            return;
        }

        for (String peer : properties.getPeers()) {
            // Get per-peer replication data (entries + prevLog info)
            RaftNode.ReplicationData data = raftNode.getReplicationData(peer);

            // Build per-peer AppendEntries with actual log entries
            AppendEntriesRequest.Builder builder = AppendEntriesRequest.newBuilder()
                    .setTerm(raftNode.getCurrentTerm())
                    .setLeaderId(raftNode.getNodeId())
                    .setPrevLogIndex(data.prevLogIndex())
                    .setPrevLogTerm(data.prevLogTerm())
                    .setLeaderCommit(data.leaderCommit());

            // Convert core RaftLogEntry -> protobuf LogEntry
            for (RaftLogEntry entry : data.entries()) {
                builder.addEntries(LogEntry.newBuilder()
                        .setTerm(entry.getTerm())
                        .setIndex(entry.getIndex())
                        .setCommand(entry.getCommand())
                        .build());
            }

            AppendEntriesRequest request = builder.build();
            AppendEntriesResponse response = grpcClient.appendEntries(peer, request);

            if (response == null) {
                continue; // Peer unreachable
            }

            if (response.getTerm() > raftNode.getCurrentTerm()) {
                log.info("[{}] Peer {} has higher term {}. Stepping down.",
                        raftNode.getNodeId(), peer, response.getTerm());
                raftNode.processVoteResponse(response.getTerm(), false); // triggers stepDown
                return;
            }

            // Compute lastEntryIndex: the index of the last entry we sent
            List<RaftLogEntry> sentEntries = data.entries();
            int lastEntryIndex = sentEntries.isEmpty()
                    ? data.prevLogIndex()
                    : sentEntries.get(sentEntries.size() - 1).getIndex();

            raftNode.handleAppendEntriesResponse(peer, response.getSuccess(), response.getTerm(), lastEntryIndex);
        }
    }

    /**
     * Returns the remaining time before this node starts an election.
     * Called by the REST layer to feed the frontend countdown visualizer.
     * Leaders have no countdown — they drive heartbeats instead.
     */
    public Map<String, Object> getElectionTimerInfo() {
        Map<String, Object> info = new LinkedHashMap<>();
        if (raftNode.getState() == NodeState.LEADER) {
            info.put("active", false);
            info.put("remaining", 0);
            info.put("timeout", 0);
            info.put("fraction", 1.0);
            return info;
        }
        long elapsed   = System.currentTimeMillis() - lastHeartbeat.get();
        long remaining = Math.max(0, electionTimeout - elapsed);
        double fraction = electionTimeout > 0 ? (double) remaining / electionTimeout : 0.0;
        info.put("active",    true);
        info.put("remaining", remaining);
        info.put("timeout",   electionTimeout);
        info.put("fraction",  fraction);
        return info;
    }

    /**
     * Run an election: increment term, vote for self, request votes from peers.
     */
    private void startElection() {
        int term = raftNode.startElection();
        resetElectionTimer();

        VoteRequest request = VoteRequest.newBuilder()
                .setTerm(term)
                .setCandidateId(raftNode.getNodeId())
                .setLastLogIndex(raftNode.getLastLogIndex())
                .setLastLogTerm(raftNode.getLastLogTerm())
                .build();

        int votesReceived = 1;  // vote for self
        int totalNodes = properties.getPeers().size() + 1;
        int majority = (totalNodes / 2) + 1;

        for (String peer : properties.getPeers()) {
            VoteResponse response = grpcClient.requestVote(peer, request);
            if (response == null) continue;

            if (raftNode.processVoteResponse(response.getTerm(), response.getVoteGranted())) {
                votesReceived++;
                log.info("[{}] Got vote from {} ({}/{})",
                        raftNode.getNodeId(), peer, votesReceived, majority);
            }

            // Check if we won
            if (votesReceived >= majority) {
                raftNode.becomeLeader();
                heartbeatTick();  // Send immediate heartbeat
                return;
            }
        }

        log.info("[{}] Election for term {} failed. Got {}/{} votes.",
                raftNode.getNodeId(), term, votesReceived, majority);
    }
}
