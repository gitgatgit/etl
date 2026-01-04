#!/bin/bash
echo "🛑 Stopping all services..."
pkill -f "airflow"
pkill -f "grok_collector"
echo "✅ All services stopped