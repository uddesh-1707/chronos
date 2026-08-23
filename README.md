# Chronos

Chronos is a distributed, database-backed task scheduler written in C++17. It is inspired by Google’s idea of “Reliable Cron Across the Planet” and focuses on reliable task leasing, execution tracking, and fault-tolerant scheduling.

The system uses PostgreSQL as the source of truth and splits responsibilities between:

- a coordinator that polls for due tasks and assigns work
- a worker that executes commands
- a database that tracks lifecycle and locking state
- gRPC for communication between scheduler components

---

## Why this project exists

Many scheduling systems are built around a single process and in-memory state. That works for simple cron jobs, but it becomes fragile when:

- processes restart unexpectedly
- multiple schedulers are running
- jobs must be retried safely
- execution must be durable and recoverable

Chronos addresses those concerns by using PostgreSQL for durable, shared state and strong locking behavior.

---

## Main features

- At-least-once execution semantics
- Timestamp-based immutable task state model
- PostgreSQL locking with `SELECT ... FOR UPDATE SKIP LOCKED`
- gRPC-based coordinator/worker communication
- Fixed-size worker thread pool
- Subprocess execution of shell commands
- Docker Compose setup for local cluster execution
- Success/failure tracking with command output capture

---

## Architecture overview

```text
PostgreSQL
   │
   │ task storage + locking
   ▼
Coordinator
   - poll database
   - lock due tasks
   - dispatch over gRPC
   ▼
Worker
   - queue tasks
   - run commands in threads
   - report success/failure
   ▼
PostgreSQL
   - update completed_at / failed_at
```

The project intentionally avoids a mutable `status` column. Instead, task state is inferred from timestamps such as:

- `scheduled_at`
- `picked_at`
- `started_at`
- `completed_at`
- `failed_at`

This is one of the core design ideas of the project.

---

## Project structure

```text
chronos/
├── CMakeLists.txt
├── Dockerfile
├── docker-compose.yml
├── .dockerignore
├── .gitignore
├── README.md
├── schema.sql
├── include/
│   ├── Config.h
│   ├── Coordinator.hpp
│   ├── DatabaseClient.h
│   └── Worker.hpp
├── src/
│   ├── Coordinator.cpp
│   ├── CoordinatorMain.cpp
│   ├── DatabaseClient.cpp
│   ├── Worker.cpp
│   └── WorkerMain.cpp
├── proto/
│   └── scheduler.proto
├── scripts/
│   ├── seed_tasks.sh
│   └── seed_tasks_extra.sh
└── docs/   # local project notes, excluded from GitHub repo
```

> The `build/` directory is generated output and should not be committed to GitHub.

---

## Tech stack

- C++17
- PostgreSQL 16
- libpqxx
- gRPC + Protocol Buffers
- Boost.Asio
- spdlog
- Docker + Docker Compose
- CMake

---

## Prerequisites

You need:

- Docker and Docker Compose
- WSL or Linux environment if using the included Docker setup
- basic PostgreSQL tooling if you want to connect manually

---

## Quick start

From the project root:

```bash
docker compose up -d --build
```

Then monitor logs:

```bash
docker compose logs -f
```

Insert some sample jobs:

```bash
./scripts/seed_tasks.sh
```

Or use the extra test script:

```bash
./scripts/seed_tasks_extra.sh
```

Stop the cluster:

```bash
docker compose down
```

---

## What the sample tasks do

The test scripts insert tasks such as:

- echo a success message
- run Python code
- run a shell pipeline
- trigger a failing command intentionally

This is useful because it validates both success and failure paths.

---

## Database schema

The project stores tasks in a table similar to:

```sql
CREATE TABLE IF NOT EXISTS tasks (
    id BIGSERIAL PRIMARY KEY,
    command TEXT NOT NULL,
    scheduled_at TIMESTAMP NOT NULL,
    picked_at TIMESTAMP NULL,
    started_at TIMESTAMP NULL,
    completed_at TIMESTAMP NULL,
    failed_at TIMESTAMP NULL
);
```

This minimal schema is central to the scheduler logic.

---

## Current status

The core scheduler is already implemented and verified:

- PostgreSQL schema exists
- coordinator polls the database
- tasks are locked safely
- workers receive assignments
- subprocess execution works
- successful and failed jobs are tracked

The project is in a working prototype stage and is ready for further production hardening.

---

## Remaining roadmap

The next important improvements are:

- zombie task recovery
- dynamic worker discovery
- execution log storage
- cron recurrence support
- retry/backoff logic
- Prometheus metrics
- dashboard/monitoring UI

See the roadmap in the local docs if you want detailed backlog items.

---

## GitHub publishing advice

For a clean GitHub repo, keep only the source and configuration that matters:

- source code in `src/`
- headers in `include/`
- proto definitions in `proto/`
- schema in `schema.sql`
- Docker files and config
- scripts for test execution
- this README

Do not commit:

- `build/` generated artifacts
- `docs/` local notes and project logs
- IDE/editor folders
- local runtime-generated files

This repository is already configured to ignore generated folders via `.gitignore`.

---

## Contributing

If you want to extend the project:

1. keep the timestamp-based state model intact
2. do not add a mutable `status` field to `tasks`
3. preserve `SELECT ... FOR UPDATE SKIP LOCKED` semantics for safe locking
4. keep coordinator and worker responsibilities clearly separated
5. validate with Docker-based end-to-end task execution

---

## License

This project is intended for learning, experimentation, and extension. Add an appropriate license before public GitHub release if needed.

---

## Summary

Chronos is a lightweight but realistic distributed scheduler prototype that demonstrates how a task queue can be driven by PostgreSQL, coordinated remotely, and executed safely across worker processes.

It is a strong learning project and a practical foundation for building a more production-grade cron/distributed scheduling system.

