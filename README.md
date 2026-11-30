# Chronos

![C++17](https://img.shields.io/badge/C%2B%2B-17-00599C?logo=cplusplus&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![gRPC](https://img.shields.io/badge/gRPC-Protobuf-244C5A?logo=googlecloud&logoColor=white)
![Boost](https://img.shields.io/badge/Boost-Beast%20%26%20Asio-F7941E)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

A modern, high-performance, fault-tolerant distributed task scheduler implemented in **C++17** utilizing **PostgreSQL 16**, **gRPC / Protocol Buffers**, and **Boost.Beast / Boost.Asio**, inspired by Google's *Reliable Cron Across the Planet* architecture.

---

## 🎬 Project Demo

[![Chronos Launch Video Poster](brag-output/brag.jpg)](https://drive.google.com/file/d/1s0LlEi_fzioMwUGhTA3gi-A7fXfopQmr/view?usp=sharing)

- **Watch the 20s Launch Video:** [Watch Demo on Google Drive](https://drive.google.com/file/d/1s0LlEi_fzioMwUGhTA3gi-A7fXfopQmr/view?usp=sharing)

> *Showcases real `POST /schedule` ingestion, PostgreSQL `FOR UPDATE SKIP LOCKED` atomic claiming, async gRPC round-robin dispatch, 15s heartbeat eviction, and `GET /status` timestamp lifecycle tracking.*

---

## 🎯 Problem & Solution

- **The Problem:** Distributed task schedulers typically rely on external distributed lock managers (such as Redis Redlock, etcd, or ZooKeeper) to prevent multiple coordinator instances from claiming and executing the same scheduled job—adding extra infrastructure, network hops, and failure modes.
- **The Solution:** Chronos eliminates the separate lock manager by leveraging PostgreSQL's native MVCC row-level locking (`FOR UPDATE SKIP LOCKED`) with a partial index (`idx_tasks_scheduled_unpicked` `WHERE picked_at IS NULL`) and immutable timestamp columns (`scheduled_at`, `picked_at`, `started_at`, `completed_at`, `failed_at`) for deterministic state derivation and zero duplicate execution.

---

## ✨ Key Features

- **HTTP/1.1 REST Gateway (`Boost.Beast`):** Ingests scheduled shell commands via `POST /schedule` (`201 Created`) and serves full timestamp lifecycles via `GET /status?task_id=<id>` on port `8080`.
- **Zero-DLM Atomic Claiming:** Coordinator polls PostgreSQL every `2000ms` with a `30s` lookahead window (`LIMIT 10`) using `FOR UPDATE SKIP LOCKED` and stamps `picked_at = NOW()` inside the same transaction.
- **Immutable Timestamp State Machine:** Derives task state (`SCHEDULED` → `PICKED` → `RUNNING` → `COMPLETED` / `FAILED`) from append-only timestamp columns rather than mutable status strings.
- **Async gRPC Round-Robin Dispatch:** Dispatches claimed tasks to live workers via asynchronous gRPC `CompletionQueue` (`WorkerService::SubmitTask`) with a 5-second RPC deadline.
- **Self-Healing Worker Pool:** Workers send `SendHeartbeat` RPCs every `5s`; the Coordinator's reaper evicts unresponsive workers after `3` missed heartbeats (`15s`) and routes new tasks to surviving nodes.
- **Isolated Subprocess Execution + Watchdog:** Each worker maintains a synchronized thread pool (`WORKER_THREADS=4` in Docker Compose), runs commands via `/bin/sh -c` with stdout/stderr capture, and enforces a `60s` execution timeout watchdog.
- **Database Reconnect Resilience:** `DatabaseClient` wraps connection establishment in a 5-attempt retry loop (`5s` interval) to survive transient PostgreSQL restarts.

---

## 🛠️ Technology Stack

- **Core Language:** C++17 (CMake 3.15+)
- **HTTP & Async I/O:** Boost.Beast, Boost.Asio, Boost.Process
- **Inter-Service RPC:** gRPC (`grpc++`), Protocol Buffers (`proto3`)
- **Storage & Locking:** PostgreSQL 16, `libpqxx`
- **Logging & Orchestration:** `spdlog`, Docker, Docker Compose

---

## 🏗️ Architecture Overview

The system consists of 4 main services operating over an isolated bridge network (`chronos-net`):

```mermaid
flowchart TD
    Client([HTTP Client / Postman]) -->|POST /schedule<br/>GET /status| Scheduler[HTTP Scheduler Gateway<br/>Boost.Beast / C++17]

    Scheduler -->|1. InsertTask<br/>2. Query Status| DB[(PostgreSQL Database<br/>Tasks Table & State)]

    Coordinator[Chronos Coordinator<br/>gRPC Server + Poller] -->|FOR UPDATE SKIP LOCKED<br/>Atomic Pick & Lock| DB

    Worker1[Chronos Worker 1<br/>Thread Pool + Process Exec] -->|Heartbeat & Status Updates| Coordinator
    Worker2[Chronos Worker 2<br/>Thread Pool + Process Exec] -->|Heartbeat & Status Updates| Coordinator
    Worker3[Chronos Worker N<br/>Thread Pool + Process Exec] -->|Heartbeat & Status Updates| Coordinator

    Coordinator -->|SubmitTask RPC<br/>Round-Robin Dispatch| Worker1
    Coordinator -->|SubmitTask RPC<br/>Round-Robin Dispatch| Worker2
    Coordinator -->|SubmitTask RPC<br/>Round-Robin Dispatch| Worker3
```

1. **PostgreSQL Database (`postgres`)**:
   - Stores immutable timestamp-based task lifecycle records (`scheduled_at`, `picked_at`, `started_at`, `completed_at`, `failed_at`).
   - Automatically initializes schema and partial index via [schema.sql](schema.sql).
2. **HTTP Scheduler Gateway (`scheduler`)**:
   - Built on Boost.Beast HTTP ([src/Scheduler.cpp](src/Scheduler.cpp)).
   - `POST /schedule`: Ingests and persists task scheduling requests into PostgreSQL.
   - `GET /status?task_id=<id>`: Returns the complete timestamp lifecycle state of any task.
3. **Coordinator Service (`coordinator`)**:
   - Scans PostgreSQL periodically using `SELECT ... WHERE scheduled_at < NOW() + 30s AND picked_at IS NULL FOR UPDATE SKIP LOCKED` ([src/Coordinator.cpp](src/Coordinator.cpp), [src/DatabaseClient.cpp](src/DatabaseClient.cpp)).
   - Manages dynamic worker registration, receives periodic heartbeats, and reaps inactive workers.
   - Dispatches tasks across active workers using thread-safe **Round-Robin** scheduling via asynchronous gRPC (`WorkerService::SubmitTask`).
4. **Worker Service (`worker`)**:
   - Sends periodic heartbeats (`CoordinatorService::SendHeartbeat`) to register with the Coordinator ([src/Worker.cpp](src/Worker.cpp)).
   - Maintains an execution thread pool and condition-variable task queue.
   - Spawns subprocesses (`/bin/sh -c`) to execute shell commands with stdout/stderr capture and 60-second watchdog timeouts.
   - Streams lifecycle updates (`STARTED`, `COMPLETED`, `FAILED`) back to the Coordinator via gRPC (`CoordinatorService::UpdateTaskStatus`).

---

## ⚡ Installation & Quick Start

### Prerequisites
- Docker & Docker Compose

### Build and Run the Distributed Cluster

To build and run the cluster with **3 scaled workers**:

```bash
docker compose up --build --scale worker=3
```

To run in detached mode (background):

```bash
docker compose up --build -d --scale worker=3
```

---

## 🧪 Testing and Verifying the System

### 1. Schedule a Fast Command

```bash
curl -X POST http://localhost:8080/schedule \
  -H "Content-Type: application/json" \
  -d '{
    "command": "echo \"Hello from Chronos Worker on $(hostname) at $(date)\"",
    "scheduled_at": "2026-09-06T18:00:00Z"
  }'
```

**Expected Response (`201 Created`):**
```json
{
  "task_id": 1,
  "status": "scheduled",
  "message": "Task scheduled successfully"
}
```

### 2. Check Task Status and Lifecycle Timestamps

Query the task using the returned `task_id`:

```bash
curl -X GET "http://localhost:8080/status?task_id=1"
```

**Response Output:**
```json
{
  "task_id": 1,
  "command": "echo \"Hello from Chronos Worker on $(hostname) at $(date)\"",
  "scheduled_at": "2026-09-06 18:00:00",
  "picked_at": "2026-09-06 18:00:02",
  "started_at": "2026-09-06 18:00:02",
  "completed_at": "2026-09-06 18:00:02",
  "failed_at": null
}
```

### 3. Schedule a Python Subprocess / Multi-Step Task

```bash
curl -X POST http://localhost:8080/schedule \
  -H "Content-Type: application/json" \
  -d '{
    "command": "python3 -c \"import math; print(f'Factorial of 10 is {math.factorial(10)}')\"",
    "scheduled_at": "2026-09-06T18:00:00Z"
  }'
```

### 4. Test Failure Handling

```bash
curl -X POST http://localhost:8080/schedule \
  -H "Content-Type: application/json" \
  -d '{
    "command": "cat /non_existent_file_test_failure",
    "scheduled_at": "2026-09-06T18:00:00Z"
  }'
```

Query status to verify `failed_at` timestamp is populated:
```bash
curl -X GET "http://localhost:8080/status?task_id=3"
```

### 5. Batch Seed & Live State Monitor

You can also inject sample tasks and watch live PostgreSQL state transitions with [scripts/seed_tasks.sh](scripts/seed_tasks.sh):

```bash
bash scripts/seed_tasks.sh
```

---

## 📊 Monitoring Logs

- **Coordinator logs:**
  ```bash
  docker compose logs -f coordinator
  ```
- **Worker logs:**
  ```bash
  docker compose logs -f worker
  ```
- **Scheduler logs:**
  ```bash
  docker compose logs -f scheduler
  ```

---

## 🛑 Teardown

To stop all containers and remove volumes:
```bash
docker compose down -v
```
