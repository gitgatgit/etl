# Streaming ETL Pipeline with Airflow + dbt

Real-time Wikipedia event processing pipeline optimized for 8GB RAM laptops.

## 🏗️ Architecture

```
Wikimedia Stream API
  ↓ (WebSocket)
Python Consumer (batches every 1000 events)
  ↓
DuckDB (raw_wiki_events table)
  ↓ (every 15 minutes)
Airflow Scheduler
  ↓
dbt Transformations (staging → intermediate → marts)
  ↓
Analytics-Ready Tables
```

## 📁 Project Structure

Create these files and folders:

```
streaming-etl-pipeline/
├── README.md (this file)
├── requirements.txt
├── .gitignore
├── setup.sh
├── consumer/
│   ├── __init__.py
│   └── wikimedia_stream.py
├── airflow/
│   └── dags/
│       └── streaming_pipeline.py
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml.template
│   └── models/
│       ├── sources.yml
│       ├── staging/
│       │   ├── stg_wiki_events.sql
│       │   └── stg_wiki_events.yml
│       ├── intermediate/
│       │   └── int_wiki_hourly.sql
│       └── marts/
│           ├── fct_edits.sql
│           └── dim_pages.sql
├── data/
│   └── (pipeline.db created automatically)
└── scripts/
    ├── start_consumer.sh
    ├── start_airflow.sh
    └── stop_all.sh
```

---

## 📦 Installation

### requirements.txt
```txt
apache-airflow==2.8.0
dbt-core==1.7.0
dbt-duckdb==1.7.0
duckdb==0.9.2
websocket-client==1.7.0
requests==2.31.0
python-dotenv==1.0.0
pandas==2.1.4
```

### setup.sh
```bash
#!/bin/bash
echo "🚀 Setting up Streaming ETL Pipeline..."

python3 -m venv venv
source venv/bin/activate

pip install --upgrade pip
pip install -r requirements.txt

export AIRFLOW_HOME=$(pwd)/airflow
airflow db init

airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin

cd dbt_project
cp profiles.yml.template profiles.yml
cd ..

mkdir -p data

echo "✅ Setup complete!"
echo ""
echo "Next steps:"
echo "1. ./scripts/start_consumer.sh (Terminal 1)"
echo "2. ./scripts/start_airflow.sh (Terminal 2)"
echo "3. Open http://localhost:8080 (admin/admin)"
```

---

## 🔌 Consumer

### consumer/__init__.py
```python
# Empty file to make this a package
```

### consumer/wikimedia_stream.py
```python
import duckdb
import websocket
import json
import time
from datetime import datetime

class WikimediaConsumer:
    def __init__(self, db_path='data/pipeline.db', batch_size=1000):
        self.db_path = db_path
        self.batch_size = batch_size
        self.batch = []
        self.con = None
        self.setup_database()
    
    def setup_database(self):
        self.con = duckdb.connect(self.db_path)
        
        self.con.execute("""
            CREATE TABLE IF NOT EXISTS raw_wiki_events (
                id VARCHAR PRIMARY KEY,
                event_type VARCHAR,
                server_name VARCHAR,
                title VARCHAR,
                user_name VARCHAR,
                bot BOOLEAN,
                namespace INTEGER,
                timestamp TIMESTAMP,
                raw_data JSON,
                inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        print(f"✅ Database initialized at {self.db_path}")
    
    def on_message(self, ws, message):
        try:
            event = json.loads(message)
            
            parsed = {
                'id': str(event.get('id', '')),
                'event_type': event.get('type', ''),
                'server_name': event.get('server_name', ''),
                'title': event.get('title', ''),
                'user_name': event.get('user', ''),
                'bot': event.get('bot', False),
                'namespace': event.get('namespace', 0),
                'timestamp': event.get('timestamp', datetime.now().isoformat()),
                'raw_data': json.dumps(event)
            }
            
            self.batch.append(parsed)
            
            if len(self.batch) >= self.batch_size:
                self.flush_batch()
                
        except Exception as e:
            print(f"❌ Error processing message: {e}")
    
    def flush_batch(self):
        if not self.batch:
            return
        
        try:
            self.con.executemany("""
                INSERT OR REPLACE INTO raw_wiki_events 
                (id, event_type, server_name, title, user_name, bot, namespace, timestamp, raw_data)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, [
                (e['id'], e['event_type'], e['server_name'], e['title'], 
                 e['user_name'], e['bot'], e['namespace'], e['timestamp'], e['raw_data'])
                for e in self.batch
            ])
            
            print(f"✅ Inserted {len(self.batch)} events at {datetime.now()}")
            self.batch = []
            
        except Exception as e:
            print(f"❌ Error flushing batch: {e}")
    
    def on_error(self, ws, error):
        print(f"❌ WebSocket error: {error}")
    
    def on_close(self, ws, close_status_code, close_msg):
        print(f"⚠️  Connection closed. Flushing remaining events...")
        self.flush_batch()
        if self.con:
            self.con.close()
    
    def on_open(self, ws):
        print("✅ Connected to Wikimedia stream")
    
    def start(self):
        ws = websocket.WebSocketApp(
            "wss://stream.wikimedia.org/v2/stream/recentchange",
            on_message=self.on_message,
            on_error=self.on_error,
            on_close=self.on_close,
            on_open=self.on_open
        )
        
        while True:
            try:
                ws.run_forever()
            except KeyboardInterrupt:
                print("\n⚠️  Shutting down...")
                self.flush_batch()
                break
            except Exception as e:
                print(f"❌ Connection error: {e}. Reconnecting in 5s...")
                time.sleep(5)

if __name__ == "__main__":
    consumer = WikimediaConsumer()
    consumer.start()
```

---

## ✈️ Airflow

### airflow/dags/streaming_pipeline.py
```python
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import duckdb

default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=3),
}

def check_data_quality(**context):
    con = duckdb.connect('data/pipeline.db', read_only=True)
    
    result = con.execute("""
        SELECT COUNT(*) as cnt 
        FROM raw_wiki_events 
        WHERE inserted_at > CURRENT_TIMESTAMP - INTERVAL 1 HOUR
    """).fetchone()
    
    count = result[0]
    print(f"✅ Found {count} events in last hour")
    
    if count == 0:
        raise ValueError("⚠️  No new events in last hour - check consumer!")
    
    con.close()

with DAG(
    'streaming_etl_pipeline',
    default_args=default_args,
    description='Process Wikipedia streaming data with dbt',
    schedule_interval='*/15 * * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['streaming', 'wikipedia', 'dbt'],
) as dag:
    
    check_data = PythonOperator(
        task_id='check_data_quality',
        python_callable=check_data_quality,
    )
    
    dbt_staging = BashOperator(
        task_id='dbt_run_staging',
        bash_command='cd dbt_project && dbt run --select staging',
    )
    
    dbt_test_staging = BashOperator(
        task_id='dbt_test_staging',
        bash_command='cd dbt_project && dbt test --select staging',
    )
    
    dbt_intermediate = BashOperator(
        task_id='dbt_run_intermediate',
        bash_command='cd dbt_project && dbt run --select intermediate',
    )
    
    dbt_marts = BashOperator(
        task_id='dbt_run_marts',
        bash_command='cd dbt_project && dbt run --select marts',
    )
    
    dbt_test_all = BashOperator(
        task_id='dbt_test_all',
        bash_command='cd dbt_project && dbt test',
    )
    
    dbt_docs = BashOperator(
        task_id='dbt_docs_generate',
        bash_command='cd dbt_project && dbt docs generate',
    )
    
    check_data >> dbt_staging >> dbt_test_staging >> dbt_intermediate >> dbt_marts >> dbt_test_all >> dbt_docs
```

---

## 🔄 dbt Project

### dbt_project/dbt_project.yml
```yaml
name: 'streaming_pipeline'
version: '1.0.0'
config-version: 2

profile: 'streaming_pipeline'

model-paths: ["models"]
test-paths: ["tests"]
macro-paths: ["macros"]

models:
  streaming_pipeline:
    staging:
      +materialized: view
    intermediate:
      +materialized: view
    marts:
      +materialized: table
```

### dbt_project/profiles.yml.template
```yaml
streaming_pipeline:
  outputs:
    dev:
      type: duckdb
      path: ../data/pipeline.db
      threads: 2
  target: dev
```

### dbt_project/models/sources.yml
```yaml
version: 2

sources:
  - name: raw
    schema: main
    tables:
      - name: raw_wiki_events
        description: Raw Wikipedia edit events from stream
        columns:
          - name: id
            description: Unique event ID
            tests:
              - unique
              - not_null
          - name: timestamp
            description: Event timestamp
            tests:
              - not_null
```

### dbt_project/models/staging/stg_wiki_events.sql
```sql
{{ config(
    materialized='incremental',
    unique_key='id'
) }}

WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_wiki_events') }}
    
    {% if is_incremental() %}
    WHERE inserted_at > (SELECT MAX(event_timestamp) FROM {{ this }})
    {% endif %}
),

cleaned AS (
    SELECT
        id,
        event_type,
        server_name,
        TRIM(title) AS page_title,
        TRIM(user_name) AS user_name,
        bot AS is_bot,
        namespace,
        CAST(timestamp AS TIMESTAMP) AS event_timestamp,
        DATE_TRUNC('hour', CAST(timestamp AS TIMESTAMP)) AS event_hour,
        DATE_TRUNC('day', CAST(timestamp AS TIMESTAMP)) AS event_date,
        inserted_at
    FROM source
    WHERE event_type IN ('edit', 'new', 'log')
)

SELECT * FROM cleaned
```

### dbt_project/models/staging/stg_wiki_events.yml
```yaml
version: 2

models:
  - name: stg_wiki_events
    description: Cleaned and typed Wikipedia events
    columns:
      - name: id
        description: Unique event identifier
        tests:
          - unique
          - not_null
      - name: event_timestamp
        description: When the event occurred
        tests:
          - not_null
      - name: page_title
        description: Title of the edited page
      - name: is_bot
        description: Whether edit was made by a bot
```

### dbt_project/models/intermediate/int_wiki_hourly.sql
```sql
{{ config(materialized='view') }}

SELECT
    event_hour,
    server_name,
    COUNT(*) AS total_edits,
    COUNT(DISTINCT page_title) AS unique_pages,
    COUNT(DISTINCT user_name) AS unique_users,
    SUM(CASE WHEN is_bot THEN 1 ELSE 0 END) AS bot_edits,
    SUM(CASE WHEN NOT is_bot THEN 1 ELSE 0 END) AS human_edits,
    COUNT(DISTINCT CASE WHEN event_type = 'new' THEN page_title END) AS new_pages
FROM {{ ref('stg_wiki_events') }}
GROUP BY 1, 2
```

### dbt_project/models/marts/fct_edits.sql
```sql
{{ config(
    materialized='incremental',
    unique_key='id'
) }}

SELECT
    id,
    event_timestamp,
    event_date,
    event_hour,
    server_name,
    page_title,
    user_name,
    is_bot,
    event_type,
    namespace
FROM {{ ref('stg_wiki_events') }}

{% if is_incremental() %}
WHERE event_timestamp > (SELECT MAX(event_timestamp) FROM {{ this }})
{% endif %}
```

### dbt_project/models/marts/dim_pages.sql
```sql
{{ config(materialized='table') }}

SELECT
    page_title,
    server_name,
    MIN(event_timestamp) AS first_seen,
    MAX(event_timestamp) AS last_updated,
    COUNT(*) AS total_edits,
    COUNT(DISTINCT user_name) AS unique_editors,
    SUM(CASE WHEN is_bot THEN 1 ELSE 0 END) AS bot_edit_count
FROM {{ ref('stg_wiki_events') }}
GROUP BY 1, 2
HAVING COUNT(*) > 1
```

---

## 🚀 Scripts

### scripts/start_consumer.sh
```bash
#!/bin/bash
source venv/bin/activate
echo "🚀 Starting Wikimedia consumer..."
python -m consumer.wikimedia_stream
```

### scripts/start_airflow.sh
```bash
#!/bin/bash
source venv/bin/activate
export AIRFLOW_HOME=$(pwd)/airflow

echo "🚀 Starting Airflow..."
echo "Scheduler running in background"
echo "Webserver at http://localhost:8080"
echo "Username: admin | Password: admin"

airflow scheduler &
airflow webserver --port 8080
```

### scripts/stop_all.sh
```bash
#!/bin/bash
echo "🛑 Stopping all services..."
pkill -f "airflow"
pkill -f "wikimedia_stream"
echo "✅ All services stopped"
```

---

## 📝 Configuration Files

### .gitignore
```
# Python
venv/
__pycache__/
*.pyc
*.pyo
*.egg-info/

# Airflow
airflow/airflow.db
airflow/logs/
airflow/webserver_config.py

# dbt
dbt_project/target/
dbt_project/dbt_packages/
dbt_project/logs/
dbt_project/profiles.yml

# Data
data/*.db
data/*.db.wal

# Environment
.env
*.log
```

### Airflow Memory Optimization

Edit `airflow/airflow.cfg` after running setup:

```ini
[core]
executor = LocalExecutor
parallelism = 4
max_active_tasks_per_dag = 2
max_active_runs_per_dag = 1
load_examples = False

[webserver]
workers = 2
worker_refresh_interval = 1800

[scheduler]
max_threads = 2
```

---

## 🎯 Quick Start

```bash
# 1. First time setup
chmod +x setup.sh scripts/*.sh
./setup.sh

# 2. Start consumer (Terminal 1)
./scripts/start_consumer.sh

# 3. Start Airflow (Terminal 2)
./scripts/start_airflow.sh

# 4. Open Airflow UI
# Go to http://localhost:8080
# Login: admin / admin
# Enable the "streaming_etl_pipeline" DAG

# 5. View dbt documentation
source venv/bin/activate
cd dbt_project
dbt docs generate
dbt docs serve

# 6. Query data
duckdb data/pipeline.db
> SELECT COUNT(*) FROM raw_wiki_events;
> SELECT * FROM fct_edits LIMIT 10;
> SELECT * FROM dim_pages ORDER BY total_edits DESC LIMIT 10;
```

---

## 📊 Sample Queries

```sql
-- Most edited pages today
SELECT 
    page_title,
    total_edits,
    unique_editors
FROM dim_pages
WHERE last_updated >= CURRENT_DATE
ORDER BY total_edits DESC
LIMIT 20;

-- Bot vs Human edits by hour
SELECT 
    event_hour,
    bot_edits,
    human_edits,
    ROUND(100.0 * bot_edits / total_edits, 2) AS bot_percentage
FROM int_wiki_hourly
ORDER BY event_hour DESC
LIMIT 24;

-- Most active editors
SELECT 
    user_name,
    COUNT(*) AS edit_count,
    COUNT(DISTINCT page_title) AS pages_edited
FROM fct_edits
WHERE is_bot = FALSE
GROUP BY user_name
ORDER BY edit_count DESC
LIMIT 20;
```

---

## 🔍 Troubleshooting

**Consumer not connecting?**
- Check internet connection
- Wikimedia stream might be temporarily down
- Wait 30 seconds and retry

**Airflow DAG not appearing?**
- Check `airflow/dags/` path is correct
- Restart Airflow scheduler
- Check logs in `airflow/logs/`

**dbt models failing?**
- Ensure consumer has run for at least 5 minutes
- Check `data/pipeline.db` exists
- Run `dbt debug` to test connection

**Out of memory?**
- Stop Airflow webserver when not using UI
- Reduce batch size in consumer (500 instead of 1000)
- Clear old data: `DELETE FROM raw_wiki_events WHERE inserted_at < CURRENT_DATE - 7`

---

## 📈 Memory Usage

Expected memory consumption:
- Consumer: ~150-200MB
- DuckDB: ~200-400MB
- Airflow Scheduler: ~400-600MB
- Airflow Webserver: ~300-500MB
- **Total: ~1.5-2GB**

On 8GB laptop you'll have ~6GB free for OS and other apps.

---

## 🎓 What This Demonstrates

✅ Real-time data ingestion from external API
✅ Batch processing with micro-batches
✅ Orchestration with Airflow
✅ Data modeling with dbt
✅ Incremental models and testing
✅ Data quality checks
✅ Production-ready patterns
✅ Clean code structure
✅ Git-friendly setup

---

## 🚀 Next Steps

**Enhancements to add:**
1. Add alerting (email/Slack on failures)
2. Create Streamlit dashboard
3. Add more dbt tests (freshness, custom)
4. Implement data retention policy
5. Add CI/CD with GitHub Actions
6. Create more complex aggregations
7. Add monitoring/observability

**Alternative data sources:**
- Coinbase WebSocket (crypto prices)
- News API (breaking news)
- Your own event generator

---

## 📚 Resources

- [Airflow Documentation](https://airflow.apache.org/docs/)
- [dbt Documentation](https://docs.getdbt.com/)
- [DuckDB Documentation](https://duckdb.org/docs/)
- [Wikimedia Stream](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams)

---

Built with ❤️ for learning real-world data engineering patterns.