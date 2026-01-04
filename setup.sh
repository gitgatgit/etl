#!/bin/bash
set -e 

echo "🚀 Setting up Grok ETL Pipeline..."

# 1. Clear previous attempts
rm -rf venv airflow

# 2. Create virtual environment
python3 -m venv venv

# 3. Install Airflow 2.10.5 (Compatible with Python 3.12)
echo "📦 Installing Airflow 2.10.5..."
./venv/bin/pip install --upgrade pip
./venv/bin/pip install "apache-airflow==2.10.5" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt"

# 4. Install other dependencies (Make sure to update requirements.txt first!)
echo "📦 Installing DuckDB (preferring pre-built wheels)..."
# Try to install DuckDB with pre-built wheel first, fallback to source if needed
./venv/bin/pip install --only-binary :all: "duckdb>=0.10.0" 2>/dev/null || \
    ./venv/bin/pip install "duckdb>=0.10.0" || \
    (echo "⚠️  DuckDB installation failed. Trying older version..." && \
     ./venv/bin/pip install "duckdb>=0.9.0")

echo "📦 Installing remaining dependencies (preferring pre-built wheels)..."
./venv/bin/pip install -r requirements.txt --prefer-binary

# 5. Setup Airflow
export AIRFLOW_HOME=$(pwd)/airflow
./venv/bin/airflow db init

# 6. Create User
./venv/bin/airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin

# Setup dbt
cd dbt_project
cp profiles.yml.template profiles.yml
cd ..

# Create data directory
mkdir -p data

# Remind about API key
echo ""
echo "✅ Setup complete!"
echo ""
echo "⚠️  IMPORTANT: Copy .env.template to .env and add your Grok API key:"
echo "   cp .env.template .env"
echo "   nano .env  # Add your XAI_API_KEY"
echo ""
echo "Next steps:"
echo "1. ./scripts/start_collector.sh (Terminal 1)"
echo "2. ./scripts/start_airflow.sh (Terminal 2)"
echo "3. Open http://localhost:8080 (admin/admin)"