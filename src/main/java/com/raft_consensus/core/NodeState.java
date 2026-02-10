package com.raft_consensus.core;

/**
 * The three possible states of a RAFT node.
 */
public enum NodeState {
    FOLLOWER,
    CANDIDATE,
    LEADER
}
