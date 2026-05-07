from flask import Flask, jsonify, request
from flask_cors import CORS
import subprocess
import psycopg2
import threading
import uuid
import os
import requests
from datetime import datetime

app = Flask(__name__)
CORS(app)

SPARK_NAMESPACE = 'spark'
JOBS_DIR_HOST   = '/home/cloudstack/spark_jobs'
JOBS_DIR_POD    = '/tmp/spark_jobs'
DB_CONFIG = {
    'dbname':   'postgres',
    'user':     'postgres',
    'password': 'Cl0udSt@ck',
    'host':     'localhost',
    'port':     '5432'
}

running_jobs = {}
jobs_lock    = threading.Lock()

def get_conn(dbname='postgres'):
    return psycopg2.connect(
        dbname=dbname,
        user=DB_CONFIG['user'],
        password=DB_CONFIG['password'],
        host=DB_CONFIG['host'],
        port=DB_CONFIG['port']
    )

def update_job(job_id, **kwargs):
    with jobs_lock:
        if job_id in running_jobs:
            running_jobs[job_id].update(kwargs)

def record_job_to_db(job_name, job_id, status, started_at, completed_at, output):
    try:
        conn = get_conn()
        conn.autocommit = True
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS job_runs (
                id            SERIAL PRIMARY KEY,
                job_id        TEXT NOT NULL,
                job_name      TEXT NOT NULL,
                status        TEXT NOT NULL,
                started_at    TIMESTAMPTZ,
                completed_at  TIMESTAMPTZ,
                output        TEXT,
                database_name TEXT
            )
        """)
        cur.execute("""
            INSERT INTO job_runs (job_id, job_name, status, started_at, completed_at, output)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (job_id, job_name, status, started_at, completed_at, output))
        cur.close()
        conn.close()
    except Exception as e:
        print(f"Could not write job record to DB: {e}")

def get_master_pod():
    result = subprocess.run([
        'kubectl', 'get', 'pods',
        '-n', SPARK_NAMESPACE,
        '-l', 'role=master',
        '--field-selector', 'status.phase=Running',
        '-o', 'jsonpath={.items[0].metadata.name}'
    ], capture_output=True, text=True)
    pod_name = result.stdout.strip()
    if not pod_name:
        raise Exception('No running Spark master pod found')
    return pod_name

def copy_job_to_pod(pod_name, job_path, job_filename):
    subprocess.run([
        'kubectl', 'cp',
        job_path,
        f'{SPARK_NAMESPACE}/{pod_name}:{JOBS_DIR_POD}/{job_filename}'
    ], check=True)

def register_grafana_datasource(db_name):
    """Automatically add a new database to Grafana after a job completes."""
    grafana_url = 'http://localhost:3000'
    auth = ('admin', 'Cl0udSt@ck')

    existing = requests.get(
        f'{grafana_url}/api/datasources/name/{db_name}',
        auth=auth
    )
    if existing.status_code == 200:
        print(f"Grafana datasource already exists: {db_name}")
        return

    payload = {
        "name": db_name,
        "type": "postgres",
        "access": "proxy",
        "url": "localhost:5432",
        "database": db_name,
        "user": "postgres",
        "secureJsonData": {
            "password": "Cl0udSt@ck"
        },
        "jsonData": {
            "sslmode": "disable",
            "postgresVersion": 1400,
            "timescaledb": True
        },
        "isDefault": False
    }

    response = requests.post(
        f'{grafana_url}/api/datasources',
        json=payload,
        auth=auth,
        headers={"Content-Type": "application/json"}
    )

    if response.status_code in (200, 201):
        print(f"Grafana datasource created: {db_name}")
    else:
        print(f"Grafana datasource error: {response.status_code} {response.text}")

@app.route('/run-job', methods=['POST'])
def run_job():
    data     = request.json or {}
    job_name = data.get('job')

    if not job_name:
        return jsonify({'status': 'error', 'message': 'No job specified'}), 400

    job_filename = f"{job_name}.py"
    job_path     = os.path.join(JOBS_DIR_HOST, job_filename)

    if not os.path.exists(job_path):
        return jsonify({'status': 'error', 'message': f'Job script not found: {job_path}'}), 404

    job_id     = str(uuid.uuid4())
    started_at = datetime.now()

    with jobs_lock:
        running_jobs[job_id] = {
            'status':       'running',
            'message':      'Job submitted',
            'output':       '',
            'rows_written': None,
            'job_name':     job_name,
            'started_at':   started_at.isoformat()
        }

    def run():
        try:
            pod_name = get_master_pod()

            subprocess.run([
                'kubectl', 'exec', '-n', SPARK_NAMESPACE, pod_name,
                '--', 'mkdir', '-p', JOBS_DIR_POD
            ], check=True)

            subprocess.run([
                'kubectl', 'exec', '-n', SPARK_NAMESPACE, pod_name,
                '--', 'pip', 'install', 'psycopg2-binary',
                '--target', '/tmp/pypackages', '--no-cache-dir', '--quiet'
            ], capture_output=True, text=True)
            print("psycopg2 install check complete")

            copy_job_to_pod(pod_name, job_path, job_filename)

            result = subprocess.run([
                'kubectl', 'exec', '-n', SPARK_NAMESPACE, pod_name,
                '--',
                'env', 'PYTHONPATH=/tmp/pypackages',
                'python3',
                f'{JOBS_DIR_POD}/{job_filename}'
            ], capture_output=True, text=True, timeout=7200)

            completed_at = datetime.now()
            success      = result.returncode == 0
            output       = result.stdout if success else result.stderr

            update_job(job_id,
                status       = 'success' if success else 'failed',
                message      = 'Job completed successfully' if success else 'Job failed',
                output       = output,
                completed_at = completed_at.isoformat()
            )
            record_job_to_db(job_name, job_id,
                'success' if success else 'failed',
                started_at, completed_at, output[:2000]
            )

            # Check postgres for any new autogen databases not yet in Grafana
            try:
                pg_conn = get_conn('postgres')
                pg_cur = pg_conn.cursor()
                pg_cur.execute("""
                    SELECT datname FROM pg_database 
                    WHERE datname LIKE %s
                    ORDER BY datname
                """, (f'{job_name}%_autogen',))
                databases = [row[0] for row in pg_cur.fetchall()]
                pg_cur.close()
                pg_conn.close()

                for db in databases:
                    register_grafana_datasource(db)
            except Exception as e:
                print(f"Could not check for new databases: {e}")

        except subprocess.TimeoutExpired:
            update_job(job_id, status='failed',
                message='Job timed out after 2 hours', output='')
        except Exception as e:
            update_job(job_id, status='failed', message=str(e), output='')

    threading.Thread(target=run, daemon=True).start()
    return jsonify({'status': 'started', 'job_id': job_id})

@app.route('/job-status/<job_id>', methods=['GET'])
def job_status(job_id):
    with jobs_lock:
        job = running_jobs.get(job_id)
    if not job:
        return jsonify({'status': 'error', 'message': 'Job not found'}), 404
    return jsonify(job)

@app.route('/job-history', methods=['GET'])
def job_history():
    try:
        conn = get_conn()
        cur  = conn.cursor()
        cur.execute("""
            SELECT job_name, status, completed_at
            FROM job_runs
            ORDER BY completed_at DESC NULLS LAST
            LIMIT 20
        """)
        rows = cur.fetchall()
        cur.close()
        conn.close()
        return jsonify({
            'status': 'ok',
            'recent_jobs': [
                {
                    'job_name':     row[0],
                    'status':       row[1],
                    'completed_at': str(row[2]) if row[2] else None
                }
                for row in rows
            ]
        })
    except Exception as e:
        return jsonify({'status': 'error', 'message': str(e)}), 500

@app.route('/health', methods=['GET'])
def health():
    try:
        pod_name = get_master_pod()
        spark_ok = True
    except Exception as e:
        pod_name = str(e)
        spark_ok = False

    return jsonify({
        'status':      'ok',
        'spark_found': spark_ok,
        'master_pod':  pod_name,
        'namespace':   SPARK_NAMESPACE,
        'jobs_dir':    JOBS_DIR_HOST
    })

if __name__ == '__main__':
    print(f"Starting Spark Runner backend")
    print(f"  Namespace: {SPARK_NAMESPACE}")
    print(f"  Jobs dir:  {JOBS_DIR_HOST}")
    print(f"  Listening: http://localhost:5000")
    app.run(host='0.0.0.0', port=5000, debug=False)
