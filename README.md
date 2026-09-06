# Chronos: Distributed Task Scheduler in C++

A modern, high-performance, fault-tolerant distributed task scheduler implemented in C++17 utilizing **PostgreSQL**, **gRPC/Protocol Buffers**, and **Boost.Beast/Boost.Asio**, inspired by Google\'s *Reliable Cron Across the Planet* architecture.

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
   - Automatically initializes schema via [schema.sql](schema.sql).
2. **HTTP Scheduler Gateway (`scheduler`)**:
   - Built on Boost.Beast HTTP.
   - `POST /schedule`: Ingests and persists task scheduling requests into PostgreSQL.
   - `GET /status?task_id=<id>`: Returns the complete timestamp lifecycle state of any task.
3. **Coordinator Service (`coordinator`)**:
   - Scans PostgreSQL periodically using `SELECT ... WHERE scheduled_at < NOW() + 30s AND picked_at IS NULL FOR UPDATE SKIP LOCKED`.
   - Manages dynamic worker registration, receives periodic heartbeats, and reaps inactive workers.
   - Dispatches tasks across active workers using thread-safe **Round-Robin** scheduling via asynchronous gRPC (`WorkerService::SubmitTask`).
4. **Worker Service (`worker`)**:
   - Sends periodic heartbeats (`CoordinatorService::SendHeartbeat`) to register with the Coordinator.
   - Maintains an execution thread pool and condition-variable task queue.
   - Spawns subprocesses (`/bin/sh -c`) to execute shell commands with stdout/stderr capture and watchdog timeouts.
   - Streams lifecycle updates (`STARTED`, `COMPLETED`, `FAILED`) back to the Coordinator via gRPC (`CoordinatorService::UpdateTaskStatus`).

---

## ⚡ Quick Start with Docker Compose

### 1. Build and Run the Entire Distributed Cluster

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

---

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

---

### 3. Schedule a Python Subprocess / Multi-Step Task

```bash
curl -X POST http://localhost:8080/schedule \
  -H "Content-Type: application/json" \
  -d '{
    "command": "python3 -c \"import math; print(f'Factorial of 10 is {math.factorial(10)}')\"",
    "scheduled_at": "2026-09-06T18:00:00Z"
  }'
```

---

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