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

    /** Current election timeout (randomized) */
    private long electionTimeout;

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
     * Leaders send heartbeats to all peers at a fixed interval.
     */
    @Scheduled(fixedRateString = "${raft.heartbeat-interval:500}")
    public void heartbeatTick() {
        if (raftNode.getState() != NodeState.LEADER) {
            return;
        }

        // Build heartbeat (empty AppendEntries)
        AppendEntriesRequest heartbeat = AppendEntriesRequest.newBuilder()
                .setTerm(raftNode.getCurrentTerm())
                .setLeaderId(raftNode.getNodeId())
                .setPrevLogIndex(raftNode.getLastLogIndex())
                .setPrevLogTerm(raftNode.getLastLogTerm())
                .setLeaderCommit(raftNode.getCommitIndex())
                // entries is empty — this is a heartbeat
                .build();

        for (String peer : properties.getPeers()) {
            AppendEntriesResponse response = grpcClient.appendEntries(peer, heartbeat);
            if (response != null && response.getTerm() > raftNode.getCurrentTerm()) {
                // A peer has a higher term — we're no longer the leader
                log.info("[{}] Peer {} has higher term {}. Stepping down.",
                        raftNode.getNodeId(), peer, response.getTerm());
                raftNode.processVoteResponse(response.getTerm(), false); // triggers stepDown
                return;
            }
        }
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
