# SyncText: A CRDT-Based Collaborative Text Editor

**Course:** Computing Lab (CS69201)  
**Project:** SyncText – A CRDT-Based Collaborative Text Editor  
**Deadline:** 10th November, 2025  
**Developed by:** Arobh Kumar  

---

## Overview

**SyncText** is a real-time collaborative text editor that allows multiple users to edit the same document concurrently without conflicts. The system uses **CRDT (Conflict-Free Replicated Data Types)** and **Last-Writer-Wins (LWW)** principles to ensure eventual consistency across all users' local copies, even when edits occur simultaneously.

Each user maintains their own local file copy, and updates are synchronized across users using **System V shared memory** and **message queues**, ensuring a **lock-free** and **fully distributed** synchronization model.

---

## Features

1. **Multi-User Collaboration**  
   - Supports up to **5 concurrent users**  
   - Each user runs a separate instance with a unique `user_id`  

2. **Local Document Copies**  
   - Each user has a separate text file: `<user_id>_doc.txt`  
   - All files start with the same initial content  

3. **Automatic Change Detection**  
   - The editor monitors file modification timestamps using `stat()`  
   - Detects insertions, deletions, and replacements line-by-line  

4. **Real-Time Synchronization**  
   - Updates propagate to all other users via message queues  
   - CRDT ensures consistent merging without locks  

5. **Conflict-Free Merging (CRDT + LWW)**  
   - Conflicts are resolved based on **timestamp** (latest wins)  
   - If timestamps are equal, **lexicographically smaller user_id** wins  

6. **Lock-Free Communication**  
   - Uses System V **shared memory** for user registry  
   - Each user has a dedicated **message queue** for operation exchange  

---

## How to Run

### 1. Compile
```bash
g++ -std=c++17 -O2 -pthread -lrt -o editor editor.cpp
```

### 2. Run Multiple Users
Open separate terminals and start each user process:

```bash
./editor user_1
./editor user_2
./editor user_3
```

Each user will create a file:
```
user_1_doc.txt  
user_2_doc.txt  
user_3_doc.txt  
```

### 3. Edit Locally
Each user can open their local file in any text editor (e.g., vim, nano, gedit, etc.) and make changes.  
When the file is saved, changes are automatically detected, broadcast to other users, and merged in real time.

**Example Output:**
```
Created/Reset document: user_1_doc.txt
Starting Collaborative Editor for user: user_1
Monitoring for changes every 2 seconds...

LOCAL: Change detected: Line 2, columns 11-18, "SyncText" → "CRDT Editor"
Broadcasting 1 operations to 2 users...
Broadcast completed.

RECEIVED from user_2: Change detected: Line 1, columns 5-9, "collaborative" → "shared"
=== CRDT MERGE TRIGGERED ===
CRDT Merge: 5 operations -> 4 after conflict resolution
Merge completed. Document updated.
```

---

## Project Structure
```
.
├── editor.cpp         # Main source code
├── README.md          # Overview, usage, setup guide
├── DESIGNDOC.md       # Architecture and design explanation
└── <user_id>_doc.txt  # Local document files for each user
```

---

## Dependencies

- C++17  
- POSIX APIs (System V Shared Memory & Message Queues)  
- pthread, chrono, sys/stat.h, unistd.h  

---

## Clean-Up (if needed)
In case shared memory or queues persist after a crash:

```bash
ipcs -m          # List shared memory segments
ipcrm -m <id>    # Remove shared memory

ipcs -q          # List message queues
ipcrm -q <id>    # Remove a message queue
```

---

## Key Design Principles

**Lock-Free Operation:**  
No mutexes or semaphores are used — CRDT and atomic operations handle concurrency.

**Eventual Consistency:**  
Every user's local document converges to the same state after all messages are received.

**Resilient Communication:**  
Even if users temporarily go offline, new users can rejoin and synchronize from shared memory.

---

## Author

**Arobh Kumar**  
Department of Computer Science & Engineering  
M.Tech CSE, IIT Kharagpur
