package com.raft_consensus.grpc.server;

import com.raft_consensus.core.RaftLogEntry;
import com.raft_consensus.core.RaftNode;
import com.raft_consensus.grpc.*;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.stream.Collectors;

import net.devh.boot.grpc.server.service.GrpcService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * gRPC service that handles incoming RAFT RPCs.
 * This is a thin adapter — all logic lives in RaftNode.
 */
@GrpcService
public class RaftGrpcService extends RaftServiceGrpc.RaftServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(
        RaftGrpcService.class
    );

    private final RaftNode raftNode;
    private final ElectionTimerResetter electionTimerResetter;

    /**
     * Interface to reset the election timer when we hear from a valid leader.
     * Implemented by the Spring scheduling layer.
     */
    public interface ElectionTimerResetter {
        void resetElectionTimer();
    }

    public RaftGrpcService(
        RaftNode raftNode,
        ElectionTimerResetter electionTimerResetter
    ) {
        this.raftNode = raftNode;
        this.electionTimerResetter = electionTimerResetter;
    }

    @Override
    public void requestVote(
        VoteRequest request,
        StreamObserver<VoteResponse> responseObserver
    ) {
        RaftNode.VoteResult result = raftNode.handleRequestVote(
            request.getTerm(),
            request.getCandidateId(),
            request.getLastLogIndex(),
            request.getLastLogTerm()
        );

        VoteResponse response = VoteResponse.newBuilder()
            .setTerm(result.term())
            .setVoteGranted(result.voteGranted())
            .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    @Override
    public void appendEntries(
        AppendEntriesRequest request,
        StreamObserver<AppendEntriesResponse> responseObserver
    ) {
        // Convert protobuf LogEntry -> core RaftLogEntry
        List<RaftLogEntry> entries = request
            .getEntriesList()
            .stream()
            .map(e ->
                new RaftLogEntry(e.getTerm(), e.getIndex(), e.getCommand())
            )
            .collect(Collectors.toList());

        RaftNode.AppendResult result = raftNode.handleAppendEntries(
            request.getTerm(),
            request.getLeaderId(),
            request.getPrevLogIndex(),
            request.getPrevLogTerm(),
            entries,
            request.getLeaderCommit()
        );

        // If the append was successful, the leader is valid — reset election timer
        if (result.success()) {
            electionTimerResetter.resetElectionTimer();
        }

        AppendEntriesResponse response = AppendEntriesResponse.newBuilder()
            .setTerm(result.term())
            .setSuccess(result.success())
            .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
