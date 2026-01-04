# Design Document: SyncText – CRDT-Based Collaborative Text Editor

## Table of Contents
1. [Introduction](#1-introduction)
2. [Objectives](#2-objectives)
3. [System Architecture](#3-system-architecture)
4. [Data Structures](#4-data-structures)
5. [Communication Flow](#5-communication-flow)
6. [Conflict Resolution Strategy (CRDT)](#6-conflict-resolution-strategy-crdt)
7. [Execution Flow](#7-execution-flow)
8. [Threading and Synchronization Architecture](#8-threading-and-synchronization-architecture)
9. [Performance and Scalability Characteristics](#9-performance-and-scalability-characteristics)
10. [Error Handling and Resource Cleanup](#10-error-handling-and-resource-cleanup)
11. [Limitations and Future Enhancement Opportunities](#11-limitations-and-future-enhancement-opportunities)
12. [Conclusion](#12-conclusion)

---

## 1. Introduction

This document describes the design and architecture of **SyncText**, a lock-free, CRDT-based real-time collaborative text editor built using **System V shared memory** and **System V message queues**. The system enables 3–5 users to edit text files concurrently while achieving **strong eventual consistency** using Conflict-Free Replicated Data Types (CRDTs) and a deterministic Last-Writer-Wins (LWW) policy for tie-breaking.

The goal of SyncText is to demonstrate core CRDT properties (commutativity, associativity, idempotency) and how low-level IPC primitives can be used to build a collaborative editing experience without locks or centralized coordination.

---

## 2. Objectives

- Enable multiple users to edit local copies of a document concurrently.
- Automatically detect and synchronize edits across all users in real time.
- Resolve conflicts deterministically without locks or centralized coordination.
- Exhibit CRDT fundamental properties: **commutativity**, **associativity**, and **idempotency**.

---

## 3. System Architecture

### Components Overview

| Component | Responsibility |
|-----------|----------------|
| **Document Manager** | Handles local file content, detects changes, timestamps updates, and persists new versions. |
| **User Registry (Shared Memory)** | Tracks active users and their message queue IDs for interprocess discovery. |
| **Message Queues** | Dedicated System V message queue per user to receive `Update` messages. |
| **Collaborative Editor Controller** | Coordinates change detection, broadcasting, buffering, and merge triggering. |
| **CRDT Merger** | Conflict resolution layer that applies LWW policy and produces a consistent merged state. |

---

## 4. Data Structures

### 4.1 Update Object

Encapsulates a single document modification.

```cpp
enum OperationType { INSERT, DELETE, REPLACE };

struct Update {
    OperationType operation_type; // INSERT, DELETE, REPLACE
    int line_number;
    int start_column;
    int end_column;
    std::string old_content;
    std::string new_content;
    long long timestamp;        // epoch milliseconds
    std::string user_identifier;
};
```

### 4.2 Message Structure (IPC payload)

A fixed-size structure suitable for System V message queues. Strings are represented as char arrays to fit the message buffer constraints.

```cpp
struct Message {
    long message_type;                // required by msgsnd/msgrcv
    OperationType operation_type;
    int line_number;
    int start_column;
    int end_column;
    char old_content[256];
    char new_content[256];
    long long timestamp;              // epoch milliseconds
    char user_identifier[32];
    char sender_identifier[32];
};
```

> Note: Content length and identifier sizes are tunable constants; choose sizes to balance memory and collision risk.

### 4.3 Shared Registry (Shared Memory)

Tracks currently registered users and associated metadata for discovery and broadcast targets.

```cpp
#define MAX_USERS 8

struct UserInfo {
    char user_identifier[32];
    key_t msg_queue_key; // System V message queue key
    pid_t pid;           // optional: process id for diagnostics
    bool active;
};

struct SharedRegistry {
    UserInfo registered_users[MAX_USERS];
    int active_user_count;
};
```

---

## 5. Communication Flow

### 5.1 User Registration Process

1. On startup each user obtains/attaches the shared memory segment using `shmget`/`shmat`.
2. The user creates or opens a dedicated System V message queue (ftok + `msgget`) and registers their `msg_queue_key` and `user_identifier` in the `SharedRegistry`.
3. The `active_user_count` is incremented. Registration is best-effort and designed to tolerate stale entries (cleanup on shutdown).

### 5.2 Change Detection Mechanism

- Each process polls the local document file using `stat()` at a configurable interval (default: 2 seconds).
- On a modification timestamp change, the Document Manager diffs the previous and current versions to extract a list of `Update` objects (line-based granularity in current implementation).

### 5.3 Update Broadcasting

- Detected `Update` objects are serialized into `Message` structs and broadcasted to every active user in the `SharedRegistry` via `msgsnd`.
- Broadcast is O(N) with N = number of active users.

### 5.4 Message Reception

- A dedicated listener thread runs `msgrcv` in blocking or timed mode to fetch incoming `Message`s.
- Incoming updates are validated and appended to the local operation buffer.

### 5.5 Operation Merging Process

- When the operation buffer reaches a threshold (configurable number of buffered operations) or time-based trigger occurs, the CRDT Merger is invoked.
- The merger deterministically resolves conflicts and applies the final operations to the local document file.

---

## 6. Conflict Resolution Strategy (CRDT)

### 6.1 Conflict Detection Criteria

Two operations conflict when **both** conditions hold:
- They target the same line number.
- Their column ranges overlap (i.e., `start_column..end_column` intersect).

### 6.2 Conflict Resolution Algorithm (LWW)

- If `op_A.timestamp` &gt; `op_B.timestamp` → `op_A` prevails.
- If timestamps are identical → choose the operation whose `user_identifier` is lexicographically smaller.

This deterministic tie-breaker guarantees a total ordering between conflicting operations and preserves eventual consistency.

### 6.3 CRDT Mathematical Properties

- **Commutativity**: Because each operation carries a deterministic order (timestamp + tie-breaker), the merged result is invariant to the order of delivery.
- **Associativity**: Grouping operations for batch merges yields identical final states.
- **Idempotency**: Re-applying the same update (e.g., due to duplicate messages) is a no-op — tracked using operation identifiers/timestamps.

---

## 7. Execution Flow

Example run sequence:

1. User runs: `./editor user_1`.
2. Shared memory segment is attached and the user registers in `SharedRegistry`.
3. A dedicated message queue is created for this user.
4. The document file `user_1_doc.txt` is initialized or opened.
5. The system starts periodic file polling (default 2s).
6. On local edits:
   - Create `Update` object(s).
   - Broadcast updates to other active users.
7. Each process receives incoming updates and appends them to the operation buffer.
8. When buffer threshold is reached, the CRDT merger runs, applies merged operations, and the local document is updated.
9. The UI or console displays the merged document state.

---

## 8. Threading and Synchronization Architecture

- SyncText is designed to be **lock-free** at the application level (no mutexes for global state), relying instead on CRDT properties to ensure correctness under asynchronous updates.
- Threads per process:
  - **Main thread**: file polling, local change extraction, broadcast triggering.
  - **Listener thread**: blocking `msgrcv` loop to populate the operation buffer.
  - **Merger worker** (optional): handles the merge when buffer thresholds or timeouts occur.

> Rationale: Using threads allows blocking IPC (`msgrcv`) without stalling change detection and broadcasting paths.

---

## 9. Performance and Scalability Characteristics

- Current implementation supports up to 5 concurrent users (configurable via `MAX_USERS`).
- Discovery via shared memory is O(1) (direct read), broadcasting is O(N) per update.
- Merge complexity scales linearly with number of operations buffered and the number of conflicting edits.
- Polling interval and buffer thresholds are tunable knobs to trade latency vs CPU usage.

---

## 10. Error Handling and Resource Cleanup

- Graceful shutdown captured via `SIGINT` (Ctrl+C) — handlers unregister the user and optionally remove the message queue.
- On abnormal termination, stale registry entries may remain; provide a `cleanup` utility to purge orphaned message queues and shared memory segments.
- Message validation and sanity checks are applied on receipt (e.g., timestamp sanity, content length limits).

---

## 11. Limitations and Future Enhancement Opportunities

Current limitations:
- Merge granularity is line-based rather than character-level.
- No persistent operation log or networked remote synchronization — the system is a local simulation using IPC.

Opportunities for future work:
- Implement character-level CRDT algorithms (RGA, LSEQ, or WOOT) for fine-grained merging.
- Add operation history with undo/redo support and operational transforms for richer collaboration semantics.
- Replace System V IPC with network sockets for multi-host distribution and real-world deployment.
- Integrate vector clocks or Lamport clocks to improve causality tracking and optimize conflict detection.

---

## 12. Conclusion

SyncText demonstrates a practical, low-level implementation of a CRDT-based collaborative editor using System V shared memory and message queues. It provides a lock-free architecture, deterministic conflict resolution using LWW, and illustrates the essential principles that power modern real-time collaborative editors.


---

### Appendix: Implementation Notes & Constants

- Default polling interval: `2000 ms`.
- Default message content buffer sizes: `256 bytes` for line fragments; adjust according to maximum expected line length.
- Timestamps should use epoch milliseconds (e.g., `std::chrono::duration_cast<std::chrono::milliseconds>(system_clock::now().time_since_epoch()).count()`).
- Consider adding an operation unique identifier (UUID) for stronger idempotency guarantees.


----

*Document created for SyncText design and implementation planning.*

