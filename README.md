# SimpleDB — A Relational Database Engine from Scratch

> Built in Java as part of **ISTD 50043** (Database & Big Data Systems) at SUTD. Implements a fully functional, disk-based relational database engine from the ground up — including storage, query execution, transactions, concurrency control, and B+ tree indexing.

---

## What is SimpleDB?

SimpleDB is a from-scratch implementation of a relational database management system (RDBMS) written entirely in Java. This project spans four progressive labs, each building on the last, and culminates in a complete database engine capable of executing SQL queries with full ACID transactional guarantees, concurrent multi-transaction workloads, deadlock detection, and B+ tree-indexed range scans.

The architecture closely mirrors real-world production databases (like PostgreSQL and MySQL internals), implementing the same core subsystems: a buffer pool with page-level caching and LRU eviction, a heap file storage layer with bitmap-based slot management, a relational algebra operator pipeline, and a two-phase locking concurrency control system.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                        SQL Parser                           │
│              (ZQL-based, fully integrated)                  │
└────────────────────────────┬────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────┐
│                   Query Execution Layer                      │
│  SeqScan · Filter · Join · HashEquiJoin · Aggregate         │
│  Insert · Delete · OrderBy · Project                        │
└────────────────────────────┬────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────┐
│                      Buffer Pool                            │
│         Page caching · LRU eviction · Dirty tracking       │
│         NO STEAL / FORCE buffer management policy          │
└───────────────┬─────────────────────────┬───────────────────┘
                │                         │
┌───────────────▼──────────┐  ┌──────────▼─────────────────┐
│     Heap File Storage    │  │     B+ Tree Index           │
│  Pages · Slots · Bitmaps │  │  Leaf · Internal · Header  │
└──────────────────────────┘  └────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────┐
│               Transaction & Concurrency Control             │
│   LockManager · Shared/Exclusive Locks · 2PL              │
│   Wait-for Graph · Deadlock Detection · Abort/Commit       │
└─────────────────────────────────────────────────────────────┘
```

---

## Labs & What Was Implemented

### Lab 1 — Storage Engine

The foundation of the database. Implements the full disk-based storage subsystem from raw bytes up to tuple-level access.

**Implemented components:**

- **`Tuple` & `TupleDesc`** — Core data representation. Tuples hold typed fields; `TupleDesc` defines the schema (field names and types). Implemented equality checks, schema merging, and field accessors.

- **`Catalog`** — Global registry of all tables and their associated files and schemas. Supports table lookup by name or ID.

- **`BufferPool.getPage()`** — Entry point for all page access. Loads pages from disk, caches them in a fixed-size in-memory pool. Enforces page-count limits.

- **`HeapPage`** — Disk page format implementation. Parses binary page data, manages a bitmap header to track which tuple slots are occupied, supports slot-level read/write access, and serializes back to bytes. Implemented `getNumEmptySlots()`, `isSlotUsed()`, and a full tuple iterator.

- **`HeapFile`** — File-level access method. Manages reading pages from disk for a given table. Implements a file-spanning iterator that lazily loads pages one at a time through the buffer pool (avoids loading entire tables into memory).

- **`SeqScan`** — Relational algebra scan operator. Wraps the HeapFile iterator and exposes it as a standard `OpIterator` for use in the query pipeline.

---

### Lab 2 — Query Operators & Buffer Management

Builds the full query execution layer on top of the storage engine, and adds full write support.

**Implemented components:**

- **`Filter`** — Filters tuples using a `Predicate` (comparisons: `=`, `<`, `>`, `≤`, `≥`, `≠`).

- **`Join`** — Implements a nested-loop join over two child iterators using a `JoinPredicate`.

- **`HashEquiJoin`** — Hash-based equijoin. Builds a hash table on the inner relation and probes it with the outer, reducing join cost from O(n²) to O(n+m) for equality predicates.

- **`IntegerAggregator` & `StringAggregator`** — Compute `COUNT`, `SUM`, `AVG`, `MIN`, `MAX` aggregates, with optional `GROUP BY` support. Groups are maintained in a hash map for O(1) per-tuple updates.

- **`Aggregate`** — Operator wrapper around the aggregators. Feeds tuples from a child operator through the aggregation logic.

- **`HeapPage` mutations** — Extended `HeapPage` with `insertTuple()` and `deleteTuple()`. Finds empty bitmap slots for inserts, clears slots for deletes, and maintains header bitmap correctness throughout.

- **`HeapFile.insertTuple()` & `deleteTuple()`** — File-level mutation. Searches for pages with free slots for inserts (avoids unnecessary page creation), and writes changes back via the buffer pool.

- **`Insert` & `Delete` operators** — Top-level DML operators. Return the count of affected rows as a single-tuple result, following the standard database convention.

- **Buffer Pool eviction (LRU / NO STEAL policy)** — Implemented page eviction to handle buffer pool overflow. Evicts only clean (non-dirty) pages to satisfy the NO STEAL constraint — dirty pages are never evicted before their transaction commits.

---

### Lab 3 — Transactions & Concurrency Control

The most complex lab. Adds full ACID transaction support with strict two-phase locking and deadlock detection.

**Implemented components:**

- **`LockManager`** — Core concurrency controller, implemented as an inner class of `BufferPool`. Maintains per-page lock state and per-transaction lock sets.

- **`PageLock`** — Per-page lock object supporting shared (read) and exclusive (write) locks. Uses Java `synchronized` + `wait()`/`notifyAll()` for blocking lock acquisition. Supports lock upgrade (shared → exclusive).

- **Shared / Exclusive locking** — `BufferPool.getPage()` now acquires the appropriate lock based on the `Permissions` argument before returning the page. Multiple transactions can hold shared locks concurrently; exclusive locks are mutually exclusive.

- **Strict Two-Phase Locking (2PL)** — Locks are held until `transactionComplete()` is called. All locks are released atomically on commit or abort — never before. This ensures conflict-serializability.

- **NO STEAL / FORCE buffer management** — Dirty pages belonging to uncommitted transactions are never evicted (NO STEAL). On commit, all dirty pages are flushed to disk (FORCE). This eliminates the need for undo/redo log-based recovery.

- **Deadlock detection via wait-for graph** — When a transaction blocks waiting for a lock held by another, a directed edge is added to the dependency graph. Before blocking, a BFS cycle detection algorithm runs on the graph. If a cycle is found, the requesting transaction is aborted with `TransactionAbortedException`, breaking the deadlock.

- **Transaction commit & abort** — `transactionComplete(tid, commit)` flushes dirty pages on commit, or discards them (restoring the before-image) on abort. All held locks are released afterward.

---

### Lab 4 — B+ Tree Index

Implements a complete B+ tree data structure for efficient point lookups and range scans, with full integration into the transaction and locking subsystems.

**Implemented components:**

- **`BTreeFile.findLeafPage()`** — Tree traversal from root to leaf. Follows internal page entries downward, acquiring read or write locks at each level as appropriate. Handles the special case of searching for the leftmost leaf.

- **`splitLeafPage()`** — When a leaf page is full, splits it in half, creates a new sibling, redistributes tuples evenly, and pushes a copy of the middle key up to the parent internal page. Updates sibling pointers to maintain the doubly-linked leaf list.

- **`splitInternalPage()`** — When an internal page is full, splits it and pushes (not copies) the middle key up to the parent. Recursively splits parents if necessary. Updates all child parent-pointers after reorganization.

- **`stealFromLeafPage()`** — When a leaf page is below minimum occupancy, borrows tuples from a sibling (left or right) that has entries to spare. Updates the parent separator key accordingly.

- **`stealFromLeftInternalPage()` & `stealFromRightInternalPage()`** — Redistributes entries between underfull internal pages and their siblings by rotating an entry through the parent separator.

- **`mergeLeafPages()`** — When a leaf and its sibling are both too small to steal from, merges them into one page. Updates the parent to remove the now-obsolete separator entry and sibling pointers.

- **`mergeInternalPages()`** — Merges two internal pages by pulling the parent separator key down into the merged page. Recursively handles the parent becoming underfull.

- **Transaction-safe tree operations** — All B+ tree modifications dirty pages through the buffer pool's transaction-aware dirty page map. Tree structure invariants are maintained atomically within transactions, and the implementation passes concurrent deadlock tests (`BTreeDeadlockTest`).

---

## Technical Stack

| Category | Technology |
|---|---|
| Language | Java (JDK 8+) |
| Build System | Apache Ant |
| Testing | JUnit 4 |
| SQL Parsing | ZQL |
| Concurrency | Java `synchronized`, `wait`/`notifyAll` |
| Storage Format | Custom binary page format (4 KB pages) |

---

## Key Technical Skills Demonstrated

- **Systems programming in Java** — Low-level byte manipulation, `DataInputStream`/`DataOutputStream` for binary I/O, manual memory management via page cache, custom serialization formats.

- **Data structures** — B+ tree (search, insert, delete, split, merge, steal), hash maps for aggregation and join, bitmap arrays for slot tracking, wait-for graph (adjacency list) for deadlock detection.

- **Concurrency & synchronization** — Reader-writer locks, strict two-phase locking, monitor-based blocking (`synchronized` + `wait`/`notifyAll`), deadlock detection via BFS cycle detection, atomic commit/abort protocols.

- **Database internals** — Buffer pool management, heap file page format, tuple descriptor schemas, relational algebra operator pipeline (iterator model / Volcano model), ACID properties, NO STEAL / FORCE recovery model.

- **Algorithm design** — LRU eviction, BFS for cycle detection in directed graphs, hash-based join, histogram-based selectivity estimation (partially scaffolded), B+ tree rebalancing algorithms.

- **Software engineering** — Interface-driven design (`Page`, `DbFile`, `OpIterator`), separation of concerns across storage/execution/transaction layers, test-driven development with JUnit, incremental build with Ant.

---

## Running the Project

**Prerequisites:** Java 8+, Apache Ant

```bash
# Clone the repository
git clone <your-repo-url>
cd database-prj-main

# Compile
ant dist

# Run all unit tests
ant test

# Run all system (end-to-end) tests
ant systemtest

# Run a specific test
ant runtest -Dtest=BTreeFileInsertTest

# Launch the interactive SQL shell
java -jar dist/simpledb.jar parser <catalog-file>
```

**Example SQL queries (via the interactive parser):**
```sql
SELECT * FROM students WHERE age > 20;
SELECT dept, COUNT(*) FROM students GROUP BY dept;
SELECT s.name, c.title FROM students s, courses c WHERE s.id = c.student_id;
INSERT INTO students VALUES (42, 'Alice', 21);
DELETE FROM students WHERE id = 42;
```

---

## Testing

The project is validated by two layers of tests:

- **Unit tests** (`test/simpledb/`) — Fine-grained tests for individual classes (e.g., `HeapPageReadTest`, `BTreeLeafPageTest`, `LockingTest`).
- **System tests** (`test/simpledb/systemtest/`) — End-to-end tests that exercise full query pipelines, concurrent transactions, and B+ tree correctness under load.

Notable test suites:
- `DeadlockTest` / `BTreeDeadlockTest` — Concurrent transactions designed to deadlock; verifies detection and abort.
- `BTreeFileInsertTest` / `BTreeFileDeleteTest` — Structural integrity of the B+ tree after bulk inserts and deletes.
- `TransactionTest` — Verifies isolation and atomicity of concurrent transactions.
- `EvictionTest` — Confirms the buffer pool evicts pages correctly without violating NO STEAL.
- `LogTest` — Tests crash recovery semantics via the log file.

---

## Project Structure

```
database-prj-main/
├── src/java/simpledb/
│   ├── storage/          # Buffer pool, heap file, pages, tuples
│   ├── execution/        # Query operators (scan, filter, join, aggregate, insert, delete)
│   ├── index/            # B+ tree implementation
│   ├── optimizer/        # Query optimizer scaffolding (histograms, join ordering)
│   ├── transaction/      # Transaction IDs and exceptions
│   ├── common/           # Catalog, Database singleton, types, utilities
│   └── Parser.java       # SQL parser entry point
├── test/simpledb/        # Unit and system tests
├── lab1.md               # Lab 1 specification
├── lab2.md               # Lab 2 specification
├── lab3.md               # Lab 3 specification
├── lab4.md               # Lab 4 specification
└── build.xml             # Ant build file
```

---

## Acknowledgements

The lab structure and base scaffolding are adapted from [MIT 6.830 / 6.814 Database Systems](http://db.csail.mit.edu/6.830/). This implementation was completed as part of ISTD 50043 at the Singapore University of Technology and Design (SUTD).
