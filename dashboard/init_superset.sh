
#!/bin/sh
set -eu

echo "Running Superset database migrations..."
superset db upgrade

echo "Creating administrator..."
superset fab create-admin \
    --username admin \
    --firstname Admin \
    --lastname User \
    --email admin@example.com \
    --password "$SUPERSET_ADMIN_PASSWORD" || true

echo "Initializing Superset..."
superset init

echo "Starting Superset web server..."
superset run -h 0.0.0.0 -p 8088 &
SUPERSET_PID=$!

cleanup() {
    kill "$SUPERSET_PID" 2>/dev/null || true
}

trap cleanup EXIT INT TERM

echo "Waiting for Superset..."
until python -c \
    "import urllib.request; urllib.request.urlopen('http://localhost:8088/health')" \
    2>/dev/null
do
    sleep 5
done

echo "Provisioning dashboard..."
python /app/provision_dashboard.py

echo "Superset initialization completed."

wait "$SUPERSET_PID"
