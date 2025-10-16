#!/bin/bash
echo "1) Start docker services:"
echo "   docker-compose up -d"
echo "2) Create flights table (once):"
echo "   docker exec -it <postgres_container> psql -U admin -d flights_project -c "CREATE TABLE IF NOT EXISTS flights (flight_id VARCHAR PRIMARY KEY, origin TEXT, destination TEXT, status TEXT, departure_time BIGINT, arrival_time BIGINT);""
echo "3) Trigger airflow DAG from Airflow UI (http://localhost:8080) or run scripts manually:"
echo "   python airflow/scripts/producer.py --count 200"
echo "   spark-submit --master local[2] airflow/scripts/spark_stream.py --jars jars/postgresql-42.6.0.jar"
echo "4) Open streamlit: http://localhost:8501"
