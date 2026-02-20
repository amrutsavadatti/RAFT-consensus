# RAFT Consensus Key-Value Store

A distributed key-value store built with the RAFT consensus algorithm, using **Java 17**, **Spring Boot**, **gRPC**, and **Docker**.

## Video Demo 

[![Watch Demo](https://img.youtube.com/vi/O5GhTJy6ZoI/hqdefault.jpg)](https://youtu.be/O5GhTJy6ZoI)

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                        Docker Network                        │
│                                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐       │
│  │    Node 1    │  │    Node 2    │  │    Node 3    │  ...   │
│  │  REST :8081  │  │  REST :8082  │  │  REST :8083  │       │
│  │  gRPC :9091  │  │  gRPC :9092  │  │  gRPC :9093  │       │
│  │  WS   :8081  │  │  WS   :8082  │  │  WS   :8083  │       │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘       │
│         │   gRPC RPCs     │                 │               │
│         └─────────────────┴─────────────────┘               │
└──────────────────────────────────────────────────────────────┘
         ▲ WebSocket /ws/state (push every 300 ms)
         │
  ┌──────┴──────┐
  │  Frontend   │  http://localhost:3000
  │  (nginx)    │
  └─────────────┘
```

- **gRPC** = node-to-node consensus RPCs (RequestVote, AppendEntries)
- **REST** = external client API (status, health, KV operations, command submit)
- **WebSocket** = server-push to the frontend dashboard (`/ws/state`, one connection per node)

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

### Unit Tests

Fault tolerance properties are verified by `RaftFaultToleranceTest` — 11 JUnit 5 tests that run directly against `RaftNode` (no Spring context, no Docker required, completes in ~60ms).

```bash
./mvnw test -Dtest=RaftFaultToleranceTest
```

| # | Test | RAFT Property Verified |
|---|------|------------------------|
| 1 | `testLeaderStepsDownOnHigherTerm` | Leader reverts to FOLLOWER immediately on seeing a higher term |
| 2 | `testElectionWinWithMajority` | Candidate becomes LEADER only after collecting a majority of votes |
| 3 | `testCommitRequiresMajority` | Entry is committed only once a majority of nodes acknowledge it |
| 4 | `testOldLeaderCannotAcceptCommandsAfterStepDown` | Demoted leader rejects client writes |
| 5 | `testFollowerCatchesUpAfterMissingEntries` | Offline node receives and applies all missing log entries on reconnect |
| 6 | `testLogConflictResolution` | Follower's conflicting entries are overwritten by the leader's correct entries |
| 7 | `testVoteDeniedStaleTerm` | Vote rejected when candidate's term is older than the voter's |
| 8 | `testVoteDeniedStaleLog` | Vote rejected when candidate's log is less up-to-date (§5.4 safety) |
| 9 | `testSplitBrainPrevention` | Isolated leader cannot commit; steps down on first heartbeat from new leader |
| 10 | `testOldLeaderCatchesUpAfterRejoining` | Rejoining ex-leader catches up via the new leader's AppendEntries |
| 11 | `testTermMonotonicallyIncreases` | Term number only ever increases across elections and step-downs |

### Manual / Docker Testing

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

## Frontend Visualization

Open **http://localhost:3000** after starting the cluster.

```bash
docker-compose up --build
# then visit http://localhost:3000
```

The dashboard opens a persistent WebSocket (`/ws/state`) to each node and receives push updates every 300 ms — 5× more responsive than polling.

| Panel | What it shows |
|-------|---------------|
| **Node Cards** | State badge (LEADER / FOLLOWER / CANDIDATE / OFFLINE), term, commit index, log size, leader ID, voted-for, and matchIndex (leader only). The leader card glows and pulses. |
| **Log Replication** | Per-node log blocks coloured by term; green ring = committed. Hover a block to see the command. |
| **KV Store** | Live key-value snapshot pushed from the leader's WebSocket payload. |
| **Submit Command** | Text input + quick buttons that POST to the leader automatically (REST). |
| **Event Feed** | Real-time state changes pushed over WebSocket (role transitions, term bumps, new commits, nodes going offline/online). |
| **Connection status** | Per-node dots in the header (green = live, yellow = connecting, red = disconnected). Auto-reconnects after 2 s. |

## Project Structure

```
├── frontend/
│   ├── index.html                      # Tailwind + vanilla JS dashboard (Phase 5 & 6)
│   └── nginx.conf                      # Served on port 3000 via nginx
├── src/
│   ├── main/
│   │   ├── proto/
│   │   │   └── raft.proto              # gRPC service + message definitions
│   │   ├── java/com/raft_consensus/
│   │   │   ├── RaftConsensusApplication.java  # Spring Boot entry point
│   │   │   ├── config/
│   │   │   │   ├── RaftConfig.java            # Bean wiring
│   │   │   │   └── RaftProperties.java        # Configuration properties
│   │   │   ├── core/
│   │   │   │   ├── NodeState.java             # FOLLOWER | CANDIDATE | LEADER
│   │   │   │   ├── RaftLogEntry.java          # Log entry POJO
│   │   │   │   ├── RaftNode.java              # Core RAFT algorithm (framework-agnostic)
│   │   │   │   ├── RaftScheduler.java         # Election & heartbeat timers
│   │   │   │   └── StateMachine.java          # In-memory key-value state machine
│   │   │   ├── grpc/
│   │   │   │   ├── server/
│   │   │   │   │   └── RaftGrpcService.java   # Handles incoming RPCs
│   │   │   │   └── client/
│   │   │   │       └── RaftGrpcClient.java    # Sends RPCs to peers
│   │   │   ├── rest/
│   │   │   │   └── RaftController.java        # REST API (status, store, log, command, health)
│   │   │   └── websocket/
│   │   │       ├── RaftWebSocketConfig.java   # Registers /ws/state endpoint (@EnableWebSocket)
│   │   │       ├── RaftWebSocketHandler.java  # Manages sessions; exposes broadcast()
│   │   │       └── RaftWebSocketBroadcaster.java  # @Scheduled 300 ms push of full node state
│   │   └── resources/
│   │       └── application.properties  # Config (overridden by env vars in Docker)
│   └── test/
│       └── java/com/raft_consensus/core/
│           └── RaftFaultToleranceTest.java    # 11 fault tolerance unit tests (Phase 4)
└── docker-compose.yml                  # 4 RAFT nodes + frontend nginx service
```

## WebSocket Push Protocol

Each node exposes a WebSocket endpoint at `/ws/state`. The backend (`RaftWebSocketBroadcaster`) pushes a single JSON message every **300 ms** to all connected clients. The message is a superset of the three REST endpoints, bundled into one frame:

```json
{
  "nodeId": "node1",
  "state": "LEADER",
  "currentTerm": 3,
  "votedFor": "node1",
  "leaderId": "node1",
  "commitIndex": 5,
  "lastApplied": 5,
  "logSize": 5,
  "storeSize": 2,
  "nextIndex":  { "node2": 6, "node3": 6, "node4": 6 },
  "matchIndex": { "node2": 5, "node3": 5, "node4": 5 },
  "peers": ["node2:9090", "node3:9090", "node4:9090"],
  "electionTimer": { "active": false, "remaining": 0, "timeout": 0, "fraction": 1.0 },
  "log":   [ { "index": 1, "term": 1, "command": "SET key val" }, ... ],
  "store": { "key": "val" }
}
```

The frontend opens **4 persistent WebSocket connections** (one per node) and updates the UI reactively on each message. Command submission (`POST /api/command`) remains a plain REST call.

## Phases

- [x] Phase 1: Spring Boot + gRPC skeleton with Docker
- [x] Phase 2: Leader election (terms, voting, heartbeats)
- [x] Phase 3: Log replication
- [x] Phase 4: Fault tolerance testing
- [x] Phase 5: Frontend visualization
- [x] Phase 6: WebSocket live push (replaced REST polling)
