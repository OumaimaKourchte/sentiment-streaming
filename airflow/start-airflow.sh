
#!/bin/sh
set -eu

echo "Running Airflow database migrations..."
airflow db migrate

echo "Creating Airflow administrator..."

if airflow users list --output json | grep -q "\"username\": \"$AIRFLOW_USERNAME\""; then
    echo "Administrator already exists. Updating password..."
    airflow users reset-password \
        --username "$AIRFLOW_USERNAME" \
        --password "$AIRFLOW_PASSWORD"
else
    airflow users create \
        --username "$AIRFLOW_USERNAME" \
        --firstname Admin \
        --lastname User \
        --role Admin \
        --email admin@example.com \
        --password "$AIRFLOW_PASSWORD"
fi

echo "Starting Airflow..."
exec airflow standalone
