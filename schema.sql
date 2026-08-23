-- Chronos Distributed Task Scheduler
-- PostgreSQL Schema: Immutable Timestamps for State Derivation

CREATE TABLE IF NOT EXISTS tasks (
    id           BIGSERIAL PRIMARY KEY,
    command      TEXT NOT NULL,
    scheduled_at TIMESTAMP NOT NULL,
    picked_at    TIMESTAMP NULL,
    started_at   TIMESTAMP NULL,
    completed_at TIMESTAMP NULL,
    failed_at    TIMESTAMP NULL
);

-- Optimized partial index for the Coordinator 'Secret Sauce' query:
-- SELECT id, command FROM tasks 
-- WHERE scheduled_at < (NOW() + INTERVAL '30 seconds') AND picked_at IS NULL 
-- ORDER BY scheduled_at 
-- LIMIT 10 
-- FOR UPDATE SKIP LOCKED;
CREATE INDEX IF NOT EXISTS idx_tasks_scheduled_unpicked 
ON tasks (scheduled_at) 
WHERE picked_at IS NULL;
