#!/usr/bin/env bash
set -e

echo "=========================================================="
echo "    Chronos Task Injector & Live State Monitor            "
echo "=========================================================="

DB_HOST="${DB_HOST:-127.0.0.1}"
DB_PORT="${DB_PORT:-5433}"
DB_NAME="${DB_NAME:-chronos}"
DB_USER="${DB_USER:-postgres}"
export PGPASSWORD="${DB_PASSWORD:-postgres}"

if command -v psql &> /dev/null && psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_NAME" -c '\q' 2>/dev/null; then
    RUN_PSQL="psql -h $DB_HOST -p $DB_PORT -U $DB_USER -d $DB_NAME"
else
    RUN_PSQL="docker compose exec -T postgres psql -U postgres -d chronos"
fi

echo "Connecting using: $RUN_PSQL"

# Insert test tasks
$RUN_PSQL << 'EOF'
-- Task 1: Fast command
INSERT INTO tasks (command, scheduled_at) 
VALUES ('echo "Chronos Task #1 completed successfully on $(hostname) at $(date)"', NOW());

-- Task 2: Subprocess calculation
INSERT INTO tasks (command, scheduled_at) 
VALUES ('python3 -c "import math; print(math.factorial(10))"', NOW());

-- Task 3: Scheduled 5 seconds in future with multi-step shell pipeline
INSERT INTO tasks (command, scheduled_at) 
VALUES ('echo "Step A" && sleep 1 && echo "Step B" && echo "Pipeline Finished!"', NOW() + INTERVAL '5 seconds');

-- Task 4: Expected failure test
INSERT INTO tasks (command, scheduled_at) 
VALUES ('ls /non_existent_path_chronos_test_fail', NOW());
EOF

echo ""
echo "Tasks inserted! Monitoring state table transitions in real-time..."
echo ""

for i in {1..8}; do
    echo "--- [Snapshot $i] ---"
    $RUN_PSQL -c "SELECT id, left(command, 35) AS cmd, scheduled_at, picked_at, started_at, completed_at, failed_at FROM tasks ORDER BY id DESC LIMIT 4;"
    sleep 2
done

echo ""
echo "Monitoring finished."
