import sys
sys.path.insert(0, '/tmp/pypackages')

import psycopg2
import time
import random
from datetime import datetime

HOST = '10.10.10.150'
PORT = 5432
USER = 'postgres'
PASSWORD = 'Cl0udSt@ck'

def get_conn(dbname='postgres'):
    return psycopg2.connect(
        host=HOST, port=PORT,
        dbname=dbname, user=USER, password=PASSWORD
    )

def create_job_database(job_name):
    """Create a new database for this job, appending +1 if name exists."""
    conn = get_conn('postgres')
    conn.autocommit = True
    cur = conn.cursor()

    # Find an available database name
    base_name = f"{job_name}_autogen"
    db_name = base_name
    counter = 1

    while True:
        cur.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s",
            (db_name,)
        )
        if not cur.fetchone():
            break
        db_name = f"{job_name}{counter}_autogen"
        counter += 1

    # Create the database
    cur.execute(f'CREATE DATABASE "{db_name}"')
    print(f"Created database: {db_name}")

    cur.close()
    conn.close()
    return db_name

def setup_tables(db_name):
    """Create tables and hypertables in the new database."""
    conn = get_conn(db_name)
    conn.autocommit = True
    cur = conn.cursor()

    # Enable TimescaleDB
    cur.execute("CREATE EXTENSION IF NOT EXISTS timescaledb;")

    # Create benchmark results table
    cur.execute("""
        CREATE TABLE IF NOT EXISTS benchmark_results (
            time        TIMESTAMPTZ NOT NULL,
            job_name    TEXT,
            metric_name TEXT,
            value       DOUBLE PRECISION
        )
    """)

    # Register as hypertable
    cur.execute("""
        SELECT create_hypertable('benchmark_results', 'time', if_not_exists => TRUE)
    """)

    cur.close()
    conn.close()
    print(f"Tables created in {db_name}")

def run_benchmark(job_name='simplebench', duration=60):
    print(f"Starting benchmark job: {job_name}")

    # Create a new database for this job run
    db_name = create_job_database(job_name)
    setup_tables(db_name)

    conn = get_conn(db_name)
    cur = conn.cursor()

    start_time = time.time()
    samples = 0

    while time.time() - start_time < duration:
        value = random.uniform(50, 100)
        now = datetime.utcnow()

        cur.execute("""
            INSERT INTO benchmark_results (time, job_name, metric_name, value)
            VALUES (%s, %s, %s, %s)
        """, (now, job_name, 'benchmark_performance', value))
        conn.commit()

        print(f"[{now}] {job_name} benchmark_performance={value:.2f}")
        samples += 1
        time.sleep(5)

    cur.close()
    conn.close()
    print(f"Job complete. Wrote {samples} samples to {db_name}.")
    print(f"Database: {db_name}")
    return db_name

if __name__ == "__main__":
    job_name = sys.argv[1] if len(sys.argv) > 1 else 'simplebench'
    duration = int(sys.argv[2]) if len(sys.argv) > 2 else 60
    run_benchmark(job_name=job_name, duration=duration)
