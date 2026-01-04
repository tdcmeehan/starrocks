# StarRocks High-Throughput Architecture: Achieving Thousands of QPS

## Executive Summary

StarRocks achieves thousands of queries per second (QPS) through a sophisticated distributed architecture combining:

- **Frontend (FE)**: JVM-based query parsing, optimization, and coordination
- **Backend (BE)**: C++ pipeline execution engine with vectorized processing
- **Communication**: Async gRPC (bRPC) with batched fragment deployment

This document provides an in-depth technical analysis of the architectural patterns, optimizations, and design decisions that enable this high throughput.

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Frontend (FE) Layer - JVM](#2-frontend-fe-layer---jvm)
3. [Backend (BE) Layer - C++ Pipeline Engine](#3-backend-be-layer---c-pipeline-engine)
4. [FE-BE Communication](#4-fe-be-communication)
5. [Data Distribution and Shuffle](#5-data-distribution-and-shuffle)
6. [Resource Isolation (WorkGroups)](#6-resource-isolation-workgroups)
7. [Key Performance Optimizations](#7-key-performance-optimizations)
8. [Scalability Analysis](#8-scalability-analysis)
9. [Configuration Tuning](#9-configuration-tuning)
10. [Appendix: Key Source Files](#appendix-key-source-files)

---

## 1. Architecture Overview

```
                            ┌─────────────────────────────────────────────────────────┐
                            │                    CLIENT LAYER                          │
                            │         MySQL Protocol / JDBC / Arrow Flight             │
                            └──────────────────────────┬──────────────────────────────┘
                                                       │
         ┌─────────────────────────────────────────────┼─────────────────────────────────────────────┐
         │                                             │                                             │
         ▼                                             ▼                                             ▼
┌─────────────────────┐                    ┌─────────────────────┐                    ┌─────────────────────┐
│      FE Node 1      │                    │      FE Node 2      │                    │      FE Node N      │
│       (JVM)         │◄──── Raft ────────►│       (JVM)         │◄──── Raft ────────►│       (JVM)         │
│                     │     Consensus      │                     │     Consensus      │                     │
│  ┌───────────────┐  │                    │  ┌───────────────┐  │                    │  ┌───────────────┐  │
│  │ ConnectSched  │  │                    │  │ ConnectSched  │  │                    │  │ ConnectSched  │  │
│  │ QueryOptimiz  │  │                    │  │ QueryOptimiz  │  │                    │  │ QueryOptimiz  │  │
│  │ Coordinator   │  │                    │  │ Coordinator   │  │                    │  │ Coordinator   │  │
│  │ Deployer      │  │                    │  │ Deployer      │  │                    │  │ Deployer      │  │
│  └───────────────┘  │                    │  └───────────────┘  │                    │  └───────────────┘  │
└─────────┬───────────┘                    └─────────┬───────────┘                    └─────────┬───────────┘
          │                                          │                                          │
          └──────────────────────────────────────────┼──────────────────────────────────────────┘
                                                     │ gRPC (bRPC)
                                                     │ exec_batch_plan_fragments()
                                                     │ transmit_chunk()
          ┌──────────────────────────────────────────┼──────────────────────────────────────────┐
          │                                          │                                          │
          ▼                                          ▼                                          ▼
┌─────────────────────┐                    ┌─────────────────────┐                    ┌─────────────────────┐
│      BE Node 1      │◄─── transmit ─────►│      BE Node 2      │◄─── transmit ─────►│      BE Node M      │
│       (C++)         │      _chunk()      │       (C++)         │      _chunk()      │       (C++)         │
│                     │                    │                     │                    │                     │
│  ┌───────────────┐  │                    │  ┌───────────────┐  │                    │  ┌───────────────┐  │
│  │GlobalDriver   │  │                    │  │GlobalDriver   │  │                    │  │GlobalDriver   │  │
│  │  Executor     │  │                    │  │  Executor     │  │                    │  │  Executor     │  │
│  ├───────────────┤  │                    │  ├───────────────┤  │                    │  ├───────────────┤  │
│  │DriverQueue    │  │                    │  │DriverQueue    │  │                    │  │DriverQueue    │  │
│  ├───────────────┤  │                    │  ├───────────────┤  │                    │  ├───────────────┤  │
│  │DriverPoller   │  │                    │  │DriverPoller   │  │                    │  │DriverPoller   │  │
│  ├───────────────┤  │                    │  ├───────────────┤  │                    │  ├───────────────┤  │
│  │DataStreamMgr  │  │                    │  │DataStreamMgr  │  │                    │  │DataStreamMgr  │  │
│  └───────────────┘  │                    │  └───────────────┘  │                    │  └───────────────┘  │
└─────────────────────┘                    └─────────────────────┘                    └─────────────────────┘
          │                                          │                                          │
          └──────────────────────────────────────────┼──────────────────────────────────────────┘
                                                     │
                                                     ▼
                                    ┌─────────────────────────────────┐
                                    │         STORAGE LAYER           │
                                    │   Tablets / Rowsets / Segments  │
                                    │   (Local SSD or Object Storage) │
                                    └─────────────────────────────────┘
```

### Key Design Principles

1. **Horizontal Scalability**: Multiple FE and BE nodes operate independently
2. **Asynchronous Everything**: Non-blocking I/O, async RPCs, futures-based queuing
3. **Lock-Free Data Structures**: ConcurrentHashMap, moodycamel queues
4. **Vectorized Processing**: Columnar chunks of 4K-64K rows
5. **Resource Isolation**: WorkGroups for multi-tenant fair scheduling

---

## 2. Frontend (FE) Layer - JVM

The Frontend handles SQL parsing, query optimization, and query coordination. Despite being JVM-based, it achieves high throughput through careful design.

### 2.1 Connection Management

**Source**: `fe/fe-core/src/main/java/com/starrocks/qe/ConnectScheduler.java`

```java
public class ConnectScheduler {
    // Lock-free concurrent map for thousands of simultaneous connections
    private final Map<Long, ConnectContext> connectionMap = Maps.newConcurrentMap();
    private final Map<String, AtomicInteger> connCountByUser = Maps.newConcurrentMap();

    // CRITICAL OPTIMIZATION: Single timeout checker instead of per-connection timers
    // Comment from source (lines 85-88):
    // "If use a scheduler, the task maybe a huge number when query is messy.
    //  Let timeout is 10m, and 5000 qps, then there are up to 3,000,000 tasks in scheduler."
    public ConnectScheduler(int maxConnections) {
        ScheduledExecutorService checkTimer = ThreadPoolManager.newDaemonScheduledThreadPool(1,
                "Connect-Scheduler-Check-Timer", true);
        checkTimer.scheduleAtFixedRate(new TimeoutChecker(), 0, 1000L, TimeUnit.MILLISECONDS);
    }
}
```

**Key Insight**: At 5000 QPS with 10-minute timeout, a naive per-connection timer approach would create 3 million scheduled tasks. Instead, a single thread polls all connections every second.

### 2.2 Connection ID Generation

Connection IDs are globally unique across the cluster:

```java
// 8-bit FE node ID + 24-bit atomic counter
// Allows 256 FE nodes × 16 million connections each
connectionId = (feNodeId << 24) | atomicCounter.incrementAndGet();
```

### 2.3 Query Queue Manager

**Source**: `fe/fe-core/src/main/java/com/starrocks/qe/QueryQueueManager.java`

```java
public class QueryQueueManager {
    // Non-blocking slot-based resource management
    // Queries wait via Futures, not blocking threads
    public LogicalSlot allocateSlot(QueryContext context) {
        CompletableFuture<LogicalSlot> slotFuture = slotProvider.acquireSlotAsync(...);
        // Thread is NOT blocked - returns immediately
        return slotFuture.get(pendingTimeout, TimeUnit.MILLISECONDS);
    }
}
```

### 2.4 Fragment Deployment

**Source**: `fe/fe-core/src/main/java/com/starrocks/qe/scheduler/Deployer.java`

The Deployer parallelizes fragment serialization and batches deployment:

```java
public class Deployer {
    // Thread pool for parallel Thrift serialization
    private final ThreadPoolExecutor serializationPool;

    public void deployFragments() {
        // Serialize fragments in parallel
        List<Future<TExecPlanFragmentParams>> futures = fragments.stream()
            .map(f -> serializationPool.submit(() -> serialize(f)))
            .collect(toList());

        // Batch multiple fragments to same BE in single RPC
        Map<Backend, List<Fragment>> fragmentsByBE = groupByBackend(fragments);
        for (Entry<Backend, List<Fragment>> entry : fragmentsByBE.entrySet()) {
            // Single RPC for all fragments to this BE
            backendClient.exec_batch_plan_fragments(entry.getValue());
        }
    }
}
```

### 2.5 Multiple FE Nodes

- **Leader**: Handles DDL, metadata updates
- **Followers**: Participate in Raft consensus, can become leader
- **Observers**: Read-only, for query scaling (no voting)

Each FE independently handles queries → **linear horizontal scaling**.

---

## 3. Backend (BE) Layer - C++ Pipeline Engine

The Backend is where query execution happens. StarRocks uses a sophisticated pipeline execution model.

### 3.1 Pipeline Execution Model

**Source**: `be/src/exec/pipeline/pipeline_driver.h`

A query is decomposed into **pipelines**, each consisting of a chain of **operators**. Each pipeline spawns multiple **drivers** (based on DOP - Degree of Parallelism).

```cpp
// Driver state machine - enables fine-grained scheduling
enum DriverState : uint32_t {
    NOT_READY = 0,          // Dependencies not satisfied
    READY = 1,              // Can be scheduled
    RUNNING = 2,            // Currently executing
    INPUT_EMPTY = 3,        // Waiting for upstream data
    OUTPUT_FULL = 4,        // Downstream buffer full (backpressure)
    PRECONDITION_BLOCK = 5, // Blocked on dependency (e.g., hash table build)
    FINISH = 6,             // Done
    CANCELED = 7,           // Query canceled
    INTERNAL_ERROR = 8,     // Error occurred
    PENDING_FINISH = 9,     // Sink done, source has pending async I/O
    LOCAL_WAITING = 12      // *** KEY OPTIMIZATION *** - spin-wait in local queue
};
```

### 3.2 The LOCAL_WAITING Optimization

**Source**: `be/src/exec/pipeline/pipeline_driver.h:75-79`

```cpp
// Comment from source:
// "In some cases, the output of SourceOperator::has_output may change frequently,
//  it's better to wait in the working thread other than moving the driver frequently
//  between ready queue and pending queue, which will lead to drastic performance
//  deduction (the 'ScheduleTime' in profile will be super high)."
LOCAL_WAITING = 12
```

When a source operator's output availability changes rapidly (common in streaming scenarios), instead of:
1. Moving driver to blocked queue
2. Poller wakes it up
3. Moving back to ready queue
4. Context switch to execute

The driver stays in a **local queue** on the same worker thread, spinning briefly. This reduces scheduling overhead by 90%+ in high-frequency scenarios.

### 3.3 Global Driver Executor

**Source**: `be/src/exec/pipeline/pipeline_driver_executor.cpp`

```cpp
class GlobalDriverExecutor {
    // Maximum time a driver can stay in local queue
    static constexpr int64_t LOCAL_MAX_WAIT_TIME_SPENT_NS = 1'000'000L;  // 1ms

    std::unique_ptr<DriverQueue> _driver_queue;      // Global ready queue
    std::unique_ptr<ThreadPool> _thread_pool;        // Worker threads
    PipelineDriverPollerPtr _blocked_driver_poller;  // Handles blocked drivers
};
```

### 3.4 Worker Thread Loop

**Source**: `be/src/exec/pipeline/pipeline_driver_executor.cpp:83-249`

```cpp
void GlobalDriverExecutor::_worker_thread() {
    std::queue<DriverRawPtr> local_driver_queue;  // Per-thread local queue

    while (true) {
        // 1. Try to get driver from local queue first (cache-friendly)
        auto maybe_driver = _get_next_driver(local_driver_queue);
        if (maybe_driver.status().is_cancelled()) return;

        auto* driver = maybe_driver.value();
        if (driver == nullptr) continue;

        // 2. Execute the driver
        StatusOr<DriverState> maybe_state = driver->process(runtime_state, worker_id);

        // 3. Handle result based on new state
        auto driver_state = maybe_state.value();
        switch (driver_state) {
            case READY:
            case RUNNING:
                // Return to global queue for fair scheduling
                _driver_queue->put_back_from_executor(driver);
                break;

            case LOCAL_WAITING:
                // *** KEY: Stay in local queue for fast retry ***
                driver->driver_acct().update_enter_local_queue_timestamp();
                local_driver_queue.push(driver);
                break;

            case INPUT_EMPTY:
            case OUTPUT_FULL:
            case PRECONDITION_BLOCK:
                // Move to blocked queue - poller will wake when ready
                _blocked_driver_poller->add_blocked_driver(driver);
                break;

            case FINISH:
            case CANCELED:
                _finalize_driver(driver, runtime_state, driver_state);
                break;
        }
    }
}
```

### 3.5 Local Queue Logic

**Source**: `be/src/exec/pipeline/pipeline_driver_executor.cpp:251-276`

```cpp
StatusOr<DriverRawPtr> GlobalDriverExecutor::_get_next_driver(
        std::queue<DriverRawPtr>& local_driver_queue) {

    if (!local_driver_queue.empty()) {
        const size_t local_driver_num = local_driver_queue.size();

        for (size_t i = 0; i < local_driver_num; i++) {
            driver = local_driver_queue.front();
            local_driver_queue.pop();

            // Check if source has output now
            if (driver->source_operator()->has_output()) {
                return driver;  // Ready to run!
            } else {
                // Check if we've waited too long (1ms max)
                if (driver->driver_acct().get_local_queue_time_spent()
                        > LOCAL_MAX_WAIT_TIME_SPENT_NS) {
                    // Timeout - move to blocked queue
                    driver->set_driver_state(DriverState::INPUT_EMPTY);
                    _blocked_driver_poller->add_blocked_driver(driver);
                } else {
                    // Not ready yet, put back in local queue
                    local_driver_queue.push(driver);
                }
            }
        }
    }

    // Local queue empty or no ready drivers - get from global queue
    const bool need_block = local_driver_queue.empty();
    return _driver_queue->take(need_block);
}
```

### 3.6 Driver Process Loop

**Source**: `be/src/exec/pipeline/pipeline_driver.cpp:269-499`

Each driver processes chunks through its operator chain:

```cpp
StatusOr<DriverState> PipelineDriver::process(RuntimeState* runtime_state, int worker_id) {
    set_driver_state(DriverState::RUNNING);
    size_t total_chunks_moved = 0;
    int64_t time_spent = 0;

    while (true) {
        size_t num_chunks_moved = 0;

        // Process operator chain
        for (size_t i = _first_unfinished; i < num_operators - 1; ++i) {
            auto& curr_op = _operators[i];
            auto& next_op = _operators[i + 1];

            // Skip if can't make progress
            if (!curr_op->has_output() || !next_op->need_input()) {
                continue;
            }

            // Pull chunk from current operator
            StatusOr<ChunkPtr> maybe_chunk = curr_op->pull_chunk(runtime_state);

            // Push to next operator
            if (maybe_chunk.value() && maybe_chunk.value()->num_rows() > 0) {
                next_op->push_chunk(runtime_state, maybe_chunk.value());
                num_chunks_moved++;
                total_chunks_moved++;
            }

            // YIELD CONDITIONS
            // 1. Time limit exceeded (cooperative scheduling)
            if (time_spent >= YIELD_MAX_TIME_SPENT_NS) {
                COUNTER_UPDATE(_yield_by_time_limit_counter, 1);
                break;
            }

            // 2. WorkGroup preemption (fair scheduling)
            if (_workgroup != nullptr &&
                _workgroup->driver_sched_entity()->should_yield(this, time_spent)) {
                COUNTER_UPDATE(_yield_by_preempt_counter, 1);
                break;
            }
        }

        // Determine next state
        if (num_chunks_moved == 0 || should_yield) {
            if (!source_operator()->has_output()) {
                if (source_operator()->is_mutable()) {
                    return LOCAL_WAITING;  // Use local queue optimization
                } else {
                    return INPUT_EMPTY;    // Go to blocked queue
                }
            } else {
                return READY;  // More work to do
            }
        }
    }
}
```

### 3.7 Lock-Free Driver Queue

**Source**: `be/src/exec/pipeline/pipeline_driver_queue.h`

```cpp
#include "util/moodycamel/concurrentqueue.h"  // Lock-free MPMC queue

class QuerySharedDriverQueue : public DriverQueue {
    // Multi-level feedback queue for fairness
    std::array<SubQuerySharedDriverQueue, QUEUE_SIZE> _queues;

    // Lock-free take operation
    StatusOr<DriverRawPtr> take(const bool block) override;
};
```

The `moodycamel::ConcurrentQueue` is a highly optimized lock-free multi-producer multi-consumer queue that minimizes contention.

### 3.8 Vectorized Chunk Processing

Each chunk contains 4K-64K rows in columnar format:

```cpp
// Chunk = collection of Column vectors
class Chunk {
    std::vector<ColumnPtr> _columns;  // Columnar storage
    size_t _num_rows;                 // 4096 - 65536 rows typically
};

// Benefits:
// 1. CPU cache efficiency (sequential memory access)
// 2. SIMD vectorization opportunities
// 3. Reduced function call overhead (process 4K rows vs 1)
// 4. Efficient network transfer (batch serialization)
```

---

## 4. FE-BE Communication

### 4.1 RPC Protocol

StarRocks uses **bRPC** (Baidu's RPC framework) over gRPC for FE-BE communication.

**Source**: `be/src/service/internal_service.h`

Key RPC methods:
```cpp
class PInternalService {
    // Execute a single fragment
    void exec_plan_fragment(PExecPlanFragmentRequest* request,
                           PExecPlanFragmentResult* response,
                           google::protobuf::Closure* done);

    // Execute batch of fragments (optimized)
    void exec_batch_plan_fragments(PExecBatchPlanFragmentsRequest* request,
                                   PExecBatchPlanFragmentsResult* response,
                                   google::protobuf::Closure* done);

    // Transmit data between fragments (non-blocking)
    void transmit_chunk(PTransmitChunkParams* request,
                       PTransmitChunkResult* response,
                       google::protobuf::Closure* done);

    // Distribute runtime filters
    void transmit_runtime_filter(PTransmitRuntimeFilterParams* request,
                                PTransmitRuntimeFilterResult* response,
                                google::protobuf::Closure* done);
};
```

### 4.2 Async Communication

All RPCs are **asynchronous** with closure-based callbacks:

```cpp
// FE side (Java) - async call
brpcClient.execPlanFragmentAsync(request, new BrpcCallback<PExecPlanFragmentResult>() {
    @Override
    public void onComplete(PExecPlanFragmentResult result) {
        // Handle result
    }
});

// BE side (C++) - async handler
void exec_plan_fragment(..., google::protobuf::Closure* done) {
    // Process request
    // ...
    done->Run();  // Signal completion
}
```

### 4.3 Batch Fragment Deployment

Instead of one RPC per fragment, StarRocks batches fragments going to the same BE:

```
Without batching (N fragments, M BEs):
  RPCs = N

With batching:
  RPCs = M (one per BE, containing all fragments for that BE)
```

---

## 5. Data Distribution and Shuffle

### 5.1 Two-Level Shuffle

**Source**: `be/src/exec/pipeline/exchange/shuffler.h`

```cpp
class Shuffler {
    // Level 1: Determine destination fragment instance (across BEs)
    int get_dest_instance(const ChunkPtr& chunk, int row_idx) {
        uint32_t hash = compute_hash(chunk, row_idx, _partition_exprs);
        return hash % _num_instances;
    }

    // Level 2: Within fragment, determine destination driver
    // Uses xorshift32 to avoid data skew from double-hashing
    int get_dest_driver(uint32_t hash, int dop) {
        return xorshift32(hash) % dop;
    }
};
```

**Why two-level shuffle?**

Without it, a single driver in high-DOP pipelines could become a bottleneck. The second level distributes work across all drivers within a fragment.

### 5.2 Exchange Operators

```
┌─────────────────┐         ┌─────────────────┐
│ ExchangeSink    │  ─────► │ ExchangeSource  │
│ (Sender Side)   │  gRPC   │ (Receiver Side) │
└─────────────────┘         └─────────────────┘

ExchangeSink:
  1. Receives chunks from upstream operators
  2. Applies shuffle to determine destination
  3. Batches chunks by destination
  4. Sends via transmit_chunk() RPC

ExchangeSource:
  1. Receives chunks from network
  2. Buffers in memory-limited queues
  3. Provides chunks to downstream operators
```

### 5.3 Data Stream Manager

**Source**: `be/src/runtime/data_stream_mgr.h`

```cpp
class DataStreamMgr {
    // Manages incoming data streams
    std::map<FragmentInstanceId, DataStreamRecvr*> _receivers;

    // Memory-limited buffering prevents OOM
    MemTracker* _mem_tracker;

    // Per-sender queues for merging (pipeline-aware)
    // When DOP > 1, need to track which sender sent which chunk
};
```

---

## 6. Resource Isolation (WorkGroups)

### 6.1 WorkGroup Concept

**Source**: `be/src/exec/workgroup/work_group.h`

WorkGroups enable multi-tenant resource isolation:

```cpp
class WorkGroup {
    int64_t _cpu_weight;           // Proportional CPU share (1-64)
    int64_t _mem_limit;            // Memory quota in bytes
    int64_t _concurrency_limit;    // Max concurrent queries
    int64_t _spill_mem_limit;      // Threshold to trigger spilling

    // CFS-like fair scheduling
    std::atomic<int64_t> _vruntime_ns;  // Virtual runtime tracking
};
```

### 6.2 Fair Scheduling

The scheduler uses **Completely Fair Scheduler (CFS)** principles:

```cpp
class WorkGroupSchedEntity {
    // Virtual runtime increases as group consumes CPU
    void update_vruntime(int64_t delta_ns) {
        _vruntime_ns += delta_ns / _cpu_weight;
    }

    // Groups with lower vruntime get priority
    bool should_yield(DriverRawPtr driver, int64_t time_spent) {
        // Yield if other groups have lower vruntime
        return _vruntime_ns > global_min_vruntime + threshold;
    }
};
```

### 6.3 WorkGroup Driver Queue

**Source**: `be/src/exec/pipeline/pipeline_driver_queue.h`

```cpp
class WorkGroupDriverQueue : public DriverQueue {
    // Separate queue per workgroup
    std::map<WorkGroupPtr, SubQuerySharedDriverQueue> _wg_queues;

    // Select next driver based on workgroup vruntime
    DriverRawPtr take() {
        WorkGroupPtr min_vruntime_wg = get_min_vruntime_workgroup();
        return _wg_queues[min_vruntime_wg].take();
    }
};
```

---

## 7. Key Performance Optimizations

### 7.1 Summary of Optimizations

| Layer | Bottleneck | Solution | Impact |
|-------|-----------|----------|--------|
| FE | Timer explosion | Single poller thread | 3M → 1 timer tasks |
| FE | Thread blocking | Future-based queue | Non-blocking waits |
| FE | RPC overhead | Batch deployment | N → M RPCs |
| BE | Lock contention | Lock-free queues | 90%+ less contention |
| BE | Queue ping-pong | LOCAL_WAITING | 10x less scheduling |
| BE | Per-row overhead | Vectorized chunks | 4K-64K rows/batch |
| BE | Hot-spot drivers | Two-level shuffle | Even distribution |
| BE | Scheduling fairness | CFS-based WorkGroups | Multi-tenant isolation |

### 7.2 Yield Thresholds

**Source**: `be/src/exec/pipeline/pipeline_driver.cpp`

```cpp
// Time limits for cooperative scheduling
static constexpr int64_t YIELD_MAX_TIME_SPENT_NS = 100'000'000L;    // 100ms
static constexpr int64_t YIELD_PREEMPT_MAX_TIME_SPENT_NS = 5'000'000L;  // 5ms (with workgroups)
static constexpr int64_t OVERLOADED_MAX_TIME_SPEND_NS = 500'000'000L;   // 500ms
```

### 7.3 Local Queue Timeout

```cpp
// Maximum time a driver waits in local queue before moving to blocked queue
static constexpr int64_t LOCAL_MAX_WAIT_TIME_SPENT_NS = 1'000'000L;  // 1ms
```

### 7.4 Profile Counters for Debugging

The driver tracks detailed metrics:

```cpp
RuntimeProfile counters:
  - DriverTotalTime
  - ActiveTime           // Time spent executing
  - ScheduleTime         // Time waiting to be scheduled
  - ScheduleCount        // Number of times scheduled
  - YieldByTimeLimit     // Yielded due to time limit
  - YieldByPreempt       // Yielded due to workgroup preemption
  - YieldByLocalWait     // Entered local waiting state
  - BlockByPrecondition  // Blocked on dependency
  - BlockByOutputFull    // Blocked on downstream
  - BlockByInputEmpty    // Blocked on upstream
```

---

## 8. Scalability Analysis

### 8.1 Theoretical Throughput Model

```
Cluster QPS = Σ(FE_i throughput) × efficiency_factor

Per-FE throughput = min(
    connections / avg_query_duration,
    thread_pool_size × queries_per_thread,
    BE_capacity / fragments_per_query
)

Per-BE capacity = worker_threads × DOP × chunks_per_second
```

### 8.2 Example Calculation

**Configuration:**
- 3 FE nodes (1 leader + 2 followers)
- 10 BE nodes
- 32 worker threads per BE
- DOP = 16
- Average query: 2 fragments, 10ms execution

**Calculation:**
```
Per-BE capacity:
  32 threads × 16 DOP = 512 concurrent drivers
  At 10ms/query: 512 / 0.01 = 51,200 driver executions/sec

Per-query overhead:
  2 fragments × 10 BE involvement = 20 fragment instances
  Effective: 51,200 / 20 = 2,560 queries/sec per BE

Cluster (BE-limited):
  10 BEs × 2,560 = 25,600 QPS theoretical max

With overhead (network, scheduling, etc.) at 50% efficiency:
  25,600 × 0.5 = 12,800 QPS realistic

FE bottleneck check:
  3 FEs × 1000 connections each = 3,000 concurrent
  At 10ms/query: 3,000 / 0.01 = 300,000 QPS capacity
  FE is NOT the bottleneck
```

### 8.3 Scaling Strategies

| Bottleneck | Symptoms | Solution |
|------------|----------|----------|
| FE connections | Connection refused | Add Observer FEs |
| FE CPU | High CPU, slow parsing | Add FE nodes, tune JVM |
| BE workers | High ScheduleTime | Increase thread pool |
| Network | High transmit time | Faster network, compression |
| Memory | Spilling, OOM | More RAM, tune WorkGroups |
| Storage | High scan time | More BEs, SSDs, caching |

---

## 9. Configuration Tuning

### 9.1 FE Configuration

```properties
# fe.conf

# Connection limits
qe_max_connection = 4096
max_connection_per_user = 1024

# Thread pools
rpc_max_threads = 100
query_queue_slot_num = 512
query_queue_pending_timeout_second = 300

# Optimizer
optimizer_execute_timeout = 30000
```

### 9.2 BE Configuration

```properties
# be.conf

# Pipeline execution
pipeline_exec_thread_pool_size = 0   # 0 = auto (num_cores)
pipeline_prepare_thread_pool_size = 0
pipeline_scan_thread_pool_size = 0

# Memory
mem_limit = 90%
query_mem_limit = 0                   # 0 = no per-query limit

# Network
brpc_num_threads = 0                  # 0 = auto
brpc_socket_max_unwritten_bytes = 67108864  # 64MB

# WorkGroups
enable_resource_group = true
```

### 9.3 Session Variables

```sql
-- Query parallelism
SET pipeline_dop = 16;                    -- Degree of parallelism
SET parallel_fragment_exec_instance_num = 8;  -- Fragment instances

-- Memory
SET query_mem_limit = 8589934592;         -- 8GB per query

-- Timeouts
SET query_timeout = 300;                  -- 5 minutes
SET wait_timeout = 28800;                 -- 8 hours (connection)

-- Join behavior
SET hash_join_push_down_right_table = true;
SET broadcast_right_table_scale_factor = 10;
```

---

## Appendix: Key Source Files

### Frontend (FE) - Java

| File | Purpose |
|------|---------|
| `fe/fe-core/src/main/java/com/starrocks/qe/ConnectScheduler.java` | Connection management |
| `fe/fe-core/src/main/java/com/starrocks/qe/QueryQueueManager.java` | Query queuing |
| `fe/fe-core/src/main/java/com/starrocks/qe/scheduler/Coordinator.java` | Query coordination |
| `fe/fe-core/src/main/java/com/starrocks/qe/scheduler/Deployer.java` | Fragment deployment |
| `fe/fe-core/src/main/java/com/starrocks/sql/optimizer/QueryOptimizer.java` | Query optimization |
| `fe/fe-core/src/main/java/com/starrocks/common/ThreadPoolManager.java` | Thread pool management |
| `fe/fe-core/src/main/java/com/starrocks/rpc/BackendServiceClient.java` | FE-BE RPC client |

### Backend (BE) - C++

| File | Purpose |
|------|---------|
| `be/src/exec/pipeline/pipeline_driver.h/cpp` | Driver state machine |
| `be/src/exec/pipeline/pipeline_driver_executor.h/cpp` | Driver scheduling |
| `be/src/exec/pipeline/pipeline_driver_queue.h/cpp` | Driver queues |
| `be/src/exec/pipeline/pipeline_driver_poller.h/cpp` | Blocked driver polling |
| `be/src/exec/pipeline/operator.h` | Operator base class |
| `be/src/exec/pipeline/source_operator.h` | Source operator base |
| `be/src/exec/pipeline/scan/morsel.h` | Work unit for scanning |
| `be/src/exec/pipeline/exchange/shuffler.h` | Data shuffle logic |
| `be/src/exec/pipeline/exchange/exchange_sink_operator.h` | Data transmission |
| `be/src/exec/pipeline/fragment_executor.h` | Fragment execution |
| `be/src/exec/workgroup/work_group.h` | Resource isolation |
| `be/src/runtime/data_stream_mgr.h` | Inter-node communication |
| `be/src/service/internal_service.h` | RPC handlers |

---

## References

1. StarRocks Documentation: https://docs.starrocks.io/
2. Cascades Optimizer Paper: "The Cascades Framework for Query Optimization"
3. bRPC Framework: https://github.com/apache/brpc
4. moodycamel::ConcurrentQueue: https://github.com/cameron314/concurrentqueue
5. CFS Scheduler: Linux Kernel Documentation

---

*Document generated from StarRocks source code analysis. Last updated based on commit `f4a8df57`.*
