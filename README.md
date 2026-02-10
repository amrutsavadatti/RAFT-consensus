# RAFT Consensus Key-Value Store

A distributed key-value store built with the RAFT consensus algorithm, using **Java 17**, **Spring Boot**, **gRPC**, and **Docker**.

## Architecture

```
┌───────────────────────────────────────────────────┐
│                  Docker Network                   │
│                                                   │
│  ┌───────────┐   ┌───────────┐   ┌───────────┐    │
│  │  Node 1   │   │  Node 2   │   │  Node 3   │    │
│  │ REST:8081 │   │ REST:8082 │   │ REST:8083 │    │
│  │ gRPC:9091 │   │ gRPC:9092 │   │ gRPC:9093 │    │
│  └─────┬─────┘   └─────┬─────┘   └─────┬─────┘    │
│        │    gRPC RPCs  │               │          │
│        └───────────────┴───────────────┘          │
└───────────────────────────────────────────────────┘
```

- **gRPC** = node-to-node (RequestVote, AppendEntries)
- **REST** = external API (status, health, future: KV operations)

## Quick Start

```bash
# Build and start 3-node cluster
docker-compose up --build

# Check node status
curl http://localhost:8081/api/status   # Node 1
curl http://localhost:8082/api/status   # Node 2
curl http://localhost:8083/api/status   # Node 3
```

## Testing Fault Tolerance

```bash
# Kill the leader
docker stop raft-node1

# Watch a new leader get elected
curl http://localhost:8082/api/status

# Bring it back
docker start raft-node1
```

## Project Structure

```
src/main/
├── proto/
│   └── raft.proto                  # gRPC service + message definitions
├── java/com/raft/
│   ├── RaftApplication.java        # Spring Boot entry point
│   ├── config/
│   │   ├── RaftConfig.java         # Bean wiring
│   │   └── RaftProperties.java     # Configuration properties
│   ├── core/
│   │   ├── NodeState.java          # FOLLOWER | CANDIDATE | LEADER
│   │   ├── RaftLogEntry.java       # Log entry POJO
│   │   ├── RaftNode.java           # Core RAFT algorithm (framework-agnostic)
│   │   └── RaftScheduler.java      # Election & heartbeat timers
│   ├── grpc/
│   │   ├── server/
│   │   │   └── RaftGrpcService.java # Handles incoming RPCs
│   │   └── client/
│   │       └── RaftGrpcClient.java  # Sends RPCs to peers
│   └── rest/
│       └── RaftController.java      # REST API for status/health
└── resources/
    └── application.yml              # Config (overridden by env vars)
```

## Phases

- [x] Phase 1: Spring Boot + gRPC skeleton with Docker
- [x] Phase 2: Leader election (terms, voting, heartbeats)
- [ ] Phase 3: Log replication
- [ ] Phase 4: Fault tolerance testing
- [ ] Phase 5: Frontend visualization
