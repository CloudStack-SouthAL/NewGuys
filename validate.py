#!/usr/bin/env python3
import os
import csv
import re
import psycopg2
from multiprocessing import Pool, cpu_count, Manager
import multiprocessing as mp

BUCKETS_DIR = "/mnt/data/InfluxExports/buckets"
LOG_FILE = "/tmp/validation_report.log"
WORKERS = max(1, cpu_count() // 2)
SKIP_COLS = {'result', 'table', '_start', '_stop', '__name__', '_field', '_measurement'}

def truncate_name(name, max_len=63):
    name = name.replace(':', '_').replace('-', '_').replace('.', '_')
    name = name.strip('_')
    if len(name) <= max_len:
        return name
    parts = name.rsplit('_', 1)
    if len(parts) == 2:
        suffix = '_' + parts[1]
        prefix = parts[0][:max_len - len(suffix)]
        return prefix + suffix
    return name[:max_len]

def get_conn(dbname):
    return psycopg2.connect(
        dbname=dbname,
        user='postgres',
        host='/var/run/postgresql'
    )

def scan_csv(csv_path):
    """
    Single pass through the CSV.
    Returns dict of {pg_table_name: {original_name, columns, row_count}}
    """
    measurements = {}
    header = None
    in_block = False
    meas_idx = None

    with open(csv_path, 'r', encoding='utf-8-sig') as f:
        for line in f:
            line = line.rstrip('\n').rstrip('\r')

            if line.startswith('#'):
                in_block = True
                header = None
                meas_idx = None
                continue

            if line.strip() == '':
                in_block = False
                header = None
                meas_idx = None
                continue

            row = next(csv.reader([line]))
            if row and row[0] == '':
                row = row[1:]
            if not row:
                continue

            # Header row
            if in_block and header is None:
                header = row
                try:
                    meas_idx = header.index('_measurement')
                except ValueError:
                    try:
                        meas_idx = header.index('__name__')
                    except ValueError:
                        meas_idx = None
                continue

            # Data row
            if header is not None and meas_idx is not None:
                meas_name = row[meas_idx].strip() if meas_idx < len(row) else ''
                if not meas_name:
                    continue

                pg_name = truncate_name(meas_name)

                if pg_name not in measurements:
                    # First time seeing this measurement
                    # Record expected columns from header
                    expected_cols = []
                    for col in header:
                        col = col.strip()
                        if col in SKIP_COLS or col == '':
                            continue
                        if col == '_value':
                            expected_cols.append('value')
                        elif col in ('_time', 'time'):
                            expected_cols.append(col)
                        else:
                            expected_cols.append(col)

                    measurements[pg_name] = {
                        'original_name': meas_name,
                        'expected_cols': expected_cols,
                        'row_count': 1
                    }
                else:
                    measurements[pg_name]['row_count'] += 1

    return measurements

def validate_bucket(args):
    csv_path, log_queue = args
    bucket_name = os.path.basename(csv_path).replace('.csv', '')

    lines = []
    lines.append(f"\n=== Validating: {bucket_name} ===")

    # Single pass scan of source CSV
    measurements = scan_csv(csv_path)
    lines.append(f"  Found {len(measurements)} unique measurements in source")

    # Connect to postgres
    try:
        conn = get_conn(bucket_name)
    except Exception as e:
        lines.append(f"  ❌ Could not connect to DB {bucket_name}: {e}")
        log_queue.put('\n'.join(lines))
        return (0, 0, 0, len(measurements))

    cur = conn.cursor()

    # Get all hypertables
    cur.execute("""
        SELECT hypertable_name
        FROM timescaledb_information.hypertables
        ORDER BY hypertable_name
    """)
    hypertables = {row[0] for row in cur.fetchall()}
    lines.append(f"  Found {len(hypertables)} hypertables in postgres")

    # Get columns for all hypertables in one query
    cur.execute("""
        SELECT table_name, column_name
        FROM information_schema.columns
        WHERE table_name = ANY(%s)
        ORDER BY table_name, ordinal_position
    """, (list(hypertables),))
    pg_columns = {}
    for table_name, col_name in cur.fetchall():
        if table_name not in pg_columns:
            pg_columns[table_name] = set()
        pg_columns[table_name].add(col_name)

    ok = 0
    empty = 0
    missing = 0
    schema_issues = 0

    for pg_name, info in sorted(measurements.items()):
        original = info['original_name']
        expected_cols = set(info['expected_cols'])
        source_rows = info['row_count']
        display = pg_name if pg_name == original else f"{pg_name} (from: {original})"

        # Check 1: table exists
        if pg_name not in hypertables:
            lines.append(f"  ❌ MISSING: {display} ({source_rows} source rows)")
            missing += 1
            continue

        # Check 2: row count
        try:
            cur.execute(f'SELECT COUNT(*) FROM "{pg_name}"')
            pg_count = cur.fetchone()[0]
        except Exception as e:
            lines.append(f"  ❌ ERROR querying {display}: {e}")
            conn.rollback()
            missing += 1
            continue

        if pg_count == 0:
            lines.append(f"  ⚠️  EMPTY: {display} (source had {source_rows} rows)")
            empty += 1
            continue

        # Check 3: schema — key columns present
        actual_cols = pg_columns.get(pg_name, set())
        missing_cols = expected_cols - actual_cols

        # Only flag if time or value column is missing
        # Tag columns may vary across blocks so don't flag those
        critical_missing = {
            c for c in missing_cols
            if c in ('_time', 'time', 'value')
        }

        if critical_missing:
            lines.append(
                f"  ⚠️  SCHEMA: {display} — missing critical columns: "
                f"{critical_missing} | postgres={pg_count} rows"
            )
            schema_issues += 1
        else:
            lines.append(f"  ✅ OK: {display} — {pg_count} rows (source: {source_rows})")
            ok += 1

    cur.close()
    conn.close()

    lines.append(f"\n  --- {bucket_name} summary ---")
    lines.append(f"  ✅ OK:            {ok}")
    lines.append(f"  ⚠️  Empty:        {empty}")
    lines.append(f"  ⚠️  Schema issues: {schema_issues}")
    lines.append(f"  ❌ Missing:       {missing}")

    log_queue.put('\n'.join(lines))
    return (ok, empty, schema_issues, missing)

def log_writer(log_queue, log_file):
    with open(log_file, 'w') as f:
        f.write("=== Validation Report ===\n")
        while True:
            msg = log_queue.get()
            if msg is None:
                break
            print(msg, flush=True)
            f.write(msg + "\n")
            f.flush()

if __name__ == '__main__':
    bucket_files = sorted([
        os.path.join(BUCKETS_DIR, f)
        for f in os.listdir(BUCKETS_DIR)
        if f.endswith('.csv')
    ])

    if not bucket_files:
        print("No CSV files found in " + BUCKETS_DIR)
        exit(1)

    print(f"Validating {len(bucket_files)} buckets with {WORKERS} workers...")
    print(f"Log: {LOG_FILE}\n")

    manager = Manager()
    log_queue = manager.Queue()

    log_proc = mp.Process(target=log_writer, args=(log_queue, LOG_FILE))
    log_proc.start()

    args = [(csv_path, log_queue) for csv_path in bucket_files]
    with Pool(processes=WORKERS) as pool:
        results = pool.map(validate_bucket, args)

    log_queue.put(None)
    log_proc.join()

    total_ok           = sum(r[0] for r in results)
    total_empty        = sum(r[1] for r in results)
    total_schema       = sum(r[2] for r in results)
    total_missing      = sum(r[3] for r in results)
    total_expected     = total_ok + total_empty + total_schema + total_missing

    summary = f"""
{'='*50}
OVERALL SUMMARY
{'='*50}
Total expected:   {total_expected}
✅ OK:            {total_ok}
⚠️  Empty:        {total_empty}
⚠️  Schema issues: {total_schema}
❌ Missing:       {total_missing}
Coverage:         {(total_ok / total_expected * 100):.1f}%
{'='*50}
Full report: {LOG_FILE}
"""
    print(summary)
    with open(LOG_FILE, 'a') as f:
        f.write(summary)
