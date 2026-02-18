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
- **REST** = external API (status, health, KV operations)

## Quick Start

```bash
# Build and start 3-node cluster
docker-compose up --build

# Check node status
curl http://localhost:8081/api/status   # Node 1
curl http://localhost:8082/api/status   # Node 2
curl http://localhost:8083/api/status   # Node 3
```

## Log Replication & Key-Value Store

Once the cluster elects a leader, you can submit commands to it. The leader replicates entries to followers and commits once a majority acknowledges.

```bash
# 1. Find the leader
curl localhost:8081/api/status | jq .state
curl localhost:8082/api/status | jq .state
curl localhost:8083/api/status | jq .state

# 2. Submit commands to the leader (replace 808X with the leader's port)
curl -X POST http://localhost:808X/api/command \
  -H 'Content-Type: application/json' \
  -d '{"command": "SET name raft"}'

curl -X POST http://localhost:808X/api/command \
  -H 'Content-Type: application/json' \
  -d '{"command": "SET version 1.0"}'

# 3. Verify all nodes have the same state (after a heartbeat cycle)
curl localhost:8081/api/store
curl localhost:8082/api/store
curl localhost:8083/api/store
# All should return: {"name": "raft", "version": "1.0"}

# 4. Submitting to a follower returns the leader's ID
curl -X POST http://localhost:808Y/api/command \
  -H 'Content-Type: application/json' \
  -d '{"command": "SET foo bar"}'
# Returns: {"success": false, "error": "Not the leader", "leaderId": "..."}
```

### Supported Commands

| Command | Example         | Description                                     |
|---------|-----------------|-------------------------------------------------|
| `SET`   | `SET key value` | Store a key-value pair                          |
| `GET`   | `GET key`       | Retrieve a value (applied locally, not via log) |
| `DELETE`| `DELETE key`    | Remove a key                                    |

## Testing Fault Tolerance

```bash
# Kill the leader
docker stop raft-node1

# Watch a new leader get elected
curl http://localhost:8082/api/status

# Submit commands to the new leader while node1 is down
curl -X POST http://localhost:808X/api/command \
  -H 'Content-Type: application/json' \
  -d '{"command": "SET missed-by-node1 catch-up"}'

# Bring it back — it will catch up automatically via log replication
docker start raft-node1

# After a few heartbeats, node1 has the same store
curl localhost:8081/api/store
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
│   │   ├── RaftScheduler.java      # Election & heartbeat timers
│   │   └── StateMachine.java       # In-memory key-value state machine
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
- [x] Phase 3: Log replication
- [ ] Phase 4: Fault tolerance testing
- [ ] Phase 5: Frontend visualization
