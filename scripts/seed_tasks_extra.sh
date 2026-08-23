#!/usr/bin/env bash
set -e

echo "=========================================================="
echo "    Chronos Extra Test Task Injector                     "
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

echo "Inserting extra test tasks..."
$RUN_PSQL <<'EOF'
INSERT INTO tasks (command, scheduled_at)
VALUES ('echo "Extra Test 1: Hello from Chronos"', NOW());

INSERT INTO tasks (command, scheduled_at)
VALUES ('python3 -c "for i in range(3): print(f\"loop {i}\")"', NOW());

INSERT INTO tasks (command, scheduled_at)
VALUES ('bash -lc "sleep 2; echo \"Delayed task finished successfully\""', NOW() + INTERVAL '2 seconds');

INSERT INTO tasks (command, scheduled_at)
VALUES ('bash -lc "echo \"This task will fail\"; exit 7"', NOW());
EOF

echo ""
echo "Extra tasks inserted! Monitoring for state transitions..."
echo ""

for i in {1..6}; do
    echo "--- [Extra Snapshot $i] ---"
    $RUN_PSQL -c "SELECT id, left(command, 45) AS cmd, scheduled_at, picked_at, started_at, completed_at, failed_at FROM tasks ORDER BY id DESC LIMIT 5;"
    sleep 2
done

echo ""
echo "Extra task monitoring finished."
