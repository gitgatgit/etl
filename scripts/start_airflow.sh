#!/bin/bash
source venv/bin/activate
export AIRFLOW_HOME=$(pwd)/airflow

echo "🚀 Starting Airflow..."
echo "   Scheduler: Running in background"
echo "   Webserver: http://localhost:8080"
echo "   Username: admin | Password: admin"
echo ""

# Start scheduler in background
airflow scheduler &

# Start webserver
airflow webserver --port 8080