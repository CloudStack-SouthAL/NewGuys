#!/usr/bin/env python3
import os
import csv
import re
import io
import psycopg2
import sys
from multiprocessing import Pool, cpu_count, Lock

BUCKETS_DIR = "/mnt/data/InfluxExports/buckets"
LOG_FILE = "/tmp/influx_import.log"
WORKERS = max(1, cpu_count() // 2)
SKIP_COLS = {'result', 'table', '_start', '_stop', '__name__', '_field', '_measurement'}

log_lock = Lock()

def init_lock(l):
    global log_lock
    log_lock = l

def log(msg):
    print(msg, flush=True)
    with log_lock:
        with open(LOG_FILE, 'a') as f:
            f.write(msg + "\n")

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

def detect_type(val):
    val = val.strip()
    if re.match(r'^-?[0-9]+(\.[0-9]+)?(e[+-]?[0-9]+)?$', val):
        return 'DOUBLE PRECISION'
    if re.match(r'^\d{4}-\d{2}-\d{2}T', val):
        return 'TIMESTAMPTZ'
    return 'TEXT'

def get_conn(dbname):
    return psycopg2.connect(
        dbname=dbname,
        user='postgres',
        host='/var/run/postgresql'
    )

def build_schema(header, sample_row):
    keep_indices = []
    final_cols = []
    col_types = []
    time_col = None
    tag_counter = 1

    for i, col in enumerate(header):
        col = col.strip()
        sample_val = sample_row[i].strip() if i < len(sample_row) else ''

        if col in SKIP_COLS:
            continue
        if col in ('_time', 'time'):
            keep_indices.append(i)
            final_cols.append(col)
            col_types.append('TIMESTAMPTZ NOT NULL')
            time_col = col
            continue
        if col == '_value':
            keep_indices.append(i)
            final_cols.append('value')
            col_types.append('DOUBLE PRECISION')
            continue
        if col == '' and sample_val != '':
            keep_indices.append(i)
            final_cols.append(f'tag{tag_counter}')
            col_types.append('TEXT')
            tag_counter += 1
            continue
        if col != '' and sample_val != '':
            keep_indices.append(i)
            final_cols.append(col)
            col_types.append(detect_type(sample_val))
            continue

    return keep_indices, final_cols, col_types, time_col

def ensure_table(conn, table_name, final_cols, col_types, time_col):
    cur = conn.cursor()
    cur.execute("""
        SELECT EXISTS (
            SELECT 1 FROM information_schema.tables
            WHERE table_name = %s
        )
    """, (table_name,))
    exists = cur.fetchone()[0]

    if not exists:
        col_defs = ', '.join(f'"{c}" {t}' for c, t in zip(final_cols, col_types))
        cur.execute(f'CREATE TABLE "{table_name}" ({col_defs})')
        cur.execute(
            f"SELECT create_hypertable('\"{table_name}\"', '{time_col}', "
            f"if_not_exists => TRUE)"
        )
    else:
        cur.execute("""
            SELECT column_name FROM information_schema.columns
            WHERE table_name = %s
        """, (table_name,))
        existing_cols = {row[0] for row in cur.fetchall()}
        for col, col_type in zip(final_cols, col_types):
            if col not in existing_cols:
                cur.execute(
                    f'ALTER TABLE "{table_name}" ADD COLUMN "{col}" {col_type}'
                )

    conn.commit()
    cur.close()

class BlockBuffer:
    """
    Accumulates rows for one measurement in memory.
    Flushes directly to postgres via COPY when full.
    No temp files — pure in-memory StringIO.
    """
    def __init__(self):
        self.reset()

    def reset(self):
        self.table_name = None
        self.keep_indices = []
        self.final_cols = []
        self.col_types = []
        self.time_col = None
        self.buf = None
        self.writer = None
        self.row_count = 0
        self.cols_to_insert = []
        self.table_col_info = {}

    def start(self, conn, table_name, keep_indices, final_cols, col_types, time_col):
        self.table_name = table_name
        self.keep_indices = keep_indices
        self.final_cols = final_cols
        self.col_types = col_types
        self.time_col = time_col
        self.row_count = 0

        # Get actual table columns and types from postgres
        cur = conn.cursor()
        cur.execute("""
            SELECT column_name, data_type FROM information_schema.columns
            WHERE table_name = %s
            ORDER BY ordinal_position
        """, (table_name,))
        self.table_col_info = {row[0]: row[1] for row in cur.fetchall()}
        cur.close()

        # Only keep cols that exist in both block and table
        filtered = [
            (col, idx) for col, idx in zip(final_cols, keep_indices)
            if col in self.table_col_info
        ]
        self.cols_to_insert = [c for c, _ in filtered]
        self.keep_indices = [i for _, i in filtered]

        # Start in-memory buffer
        self.buf = io.StringIO()
        self.writer = csv.writer(self.buf)
        self.writer.writerow(self.cols_to_insert)

    def add_row(self, row):
        if self.writer is None:
            return
        out_row = []
        for i, col in zip(self.keep_indices, self.cols_to_insert):
            val = row[i].strip() if i < len(row) else ''
            col_type = self.table_col_info.get(col, 'text')
            if 'double' in col_type:
                try:
                    if val != '':
                        float(val)
                except ValueError:
                    val = ''
            out_row.append(val)
        self.writer.writerow(out_row)
        self.row_count += 1

    def flush(self, conn):
        if self.buf is None or self.row_count == 0:
            self.reset()
            return 0

        col_list = ', '.join(f'"{c}"' for c in self.cols_to_insert)
        self.buf.seek(0)

        cur = conn.cursor()
        try:
            cur.copy_expert(
                f'COPY "{self.table_name}" ({col_list}) FROM STDIN CSV HEADER',
                self.buf
            )
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            cur.close()

        count = self.row_count
        self.reset()
        return count

def process_bucket(csv_path):
    bucket_name = os.path.basename(csv_path).replace('.csv', '')
    log(f"\n=== Processing: {bucket_name} ===")

    try:
        conn = get_conn(bucket_name)
    except Exception as e:
        log(f"❌ Could not connect to {bucket_name}: {e}")
        return

    # Truncate existing tables
    cur = conn.cursor()
    cur.execute("""
        SELECT hypertable_name
        FROM timescaledb_information.hypertables
    """)
    existing_tables = [row[0] for row in cur.fetchall()]
    cur.close()

    if existing_tables:
        log(f"  Truncating {len(existing_tables)} existing tables...")
        for t in existing_tables:
            cur = conn.cursor()
            try:
                cur.execute(f'TRUNCATE "{t}"')
                conn.commit()
            except Exception as e:
                conn.rollback()
                log(f"  ⚠️  Could not truncate {t}: {e}")
            finally:
                cur.close()

    success = 0
    failed = 0
    total_rows = 0

    log(f"  Starting single pass import of {os.path.basename(csv_path)}...")

    header = None
    in_block = False
    current_meas = None
    schema_cache = {}
    buffer = BlockBuffer()

    def flush_current():
        nonlocal success, failed, total_rows
        if buffer.table_name is None:
            return
        # Capture name BEFORE flush resets the buffer
        name = buffer.table_name
        try:
            count = buffer.flush(conn)
            total_rows += count
            log(f"  ✅ {bucket_name}.{name} — {count} rows")
            success += 1
        except Exception as e:
            log(f"  ❌ {bucket_name}.{name} — {e}")
            conn.rollback()
            buffer.reset()
            failed += 1

    def start_new_measurement(meas_name, sample_row):
        table_name = truncate_name(meas_name)
        if not table_name:
            return False

        if meas_name not in schema_cache:
            keep_indices, final_cols, col_types, time_col = build_schema(
                header, sample_row
            )
            if not time_col or not final_cols:
                return False
            schema_cache[meas_name] = (keep_indices, final_cols, col_types, time_col)
        else:
            keep_indices, final_cols, col_types, time_col = schema_cache[meas_name]

        try:
            ensure_table(conn, table_name, final_cols, col_types, time_col)
        except Exception as e:
            log(f"  ❌ Could not create table {table_name}: {e}")
            conn.rollback()
            return False

        buffer.start(conn, table_name, keep_indices, final_cols, col_types, time_col)
        return True

    with open(csv_path, 'r', encoding='utf-8-sig') as f:
        for line in f:
            line = line.rstrip('\n').rstrip('\r')

            # Annotation row — new block starting
            if line.startswith('#'):
                flush_current()
                in_block = True
                header = None
                current_meas = None
                continue

            # Blank line — end of block
            if line.strip() == '':
                flush_current()
                in_block = False
                header = None
                current_meas = None
                continue

            row = next(csv.reader([line]))
            if row and row[0] == '':
                row = row[1:]
            if not row:
                continue

            # Header row
            if in_block and header is None:
                header = row
                continue

            # Data row
            if header is not None:
                try:
                    meas_idx = header.index('_measurement')
                    meas_name = row[meas_idx].strip()
                except (ValueError, IndexError):
                    try:
                        name_idx = header.index('__name__')
                        meas_name = row[name_idx].strip()
                    except (ValueError, IndexError):
                        continue

                if not meas_name:
                    continue

                # Measurement changed — flush current and start new
                if meas_name != current_meas:
                    flush_current()
                    current_meas = meas_name
                    ok = start_new_measurement(meas_name, row)
                    if not ok:
                        current_meas = None
                        continue

                # Add row to buffer
                if buffer.table_name is not None:
                    buffer.add_row(row)

    # Flush final block
    flush_current()

    conn.close()
    log(f"\n  --- {bucket_name}: {success} ok, {failed} failed, {total_rows} total rows ---")

if __name__ == '__main__':
    with open(LOG_FILE, 'w') as f:
        f.write("=== Import started ===\n")

    bucket_files = sorted([
        os.path.join(BUCKETS_DIR, f)
        for f in os.listdir(BUCKETS_DIR)
        if f.endswith('.csv')
    ])

    if not bucket_files:
        log("No CSV files found in " + BUCKETS_DIR)
        sys.exit(1)

    log(f"Found {len(bucket_files)} bucket files — running with {WORKERS} workers")

    with Pool(processes=WORKERS, initializer=init_lock, initargs=(log_lock,)) as pool:
        pool.map(process_bucket, bucket_files)

    log("\n=== All done ===")
