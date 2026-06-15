#!/usr/bin/env python3


import os 
import sys
import argparse
import time
import json
import logging
import csv
import psycopg2
from psycopg2 import sql as pgsql
import pandas as pd
from pathlib import Path

#________directories___________
prjroot = Path.home() / "project"
configfile = prjroot / "config" / "config.json"
logdir = prjroot / "logging"
logfile = logdir / "loadcsv.log"
csvdelimiter = ";"
csvtracking = "csv_load_log"
rowscommit = 10000

logdir.mkdir(parents=True, exist_ok=True)

_fmt = logging.Formatter(
    fmt="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger("loadcsv")
logger.setLevel(logging.INFO)
logger.propagate = False          # prevent leaking to root logger

_fh = logging.FileHandler(str(logfile), encoding="utf-8")
_fh.setLevel(logging.INFO)
_fh.setFormatter(_fmt)
logger.addHandler(_fh)

_sh = logging.StreamHandler(sys.stderr)  # captured into processcsv.log by subprocess
_sh.setLevel(logging.INFO)
_sh.setFormatter(_fmt)
logger.addHandler(_sh)

info   = logger.info
warn   = logger.warning
err    = logger.error

def load_config() -> dict:
    if not configfile.exists():
        err(f"Config file not found: {configfile}")
        sys.exit(1)
    try:
        with open(configfile, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except json.JSONDecodeError as exc:
        err(f"Invalid JSON in {configfile}: {exc}")
        sys.exit(1)

def get_db_cfg(config: dict, target: str) -> tuple:
    """Return (db_cfg_dict, schema_name) for the given config target key."""
    if target not in config:
        err(f"Target '{target}' not in config.json. "
            f"Available: {[k for k in config if k not in ('paths', 'mysql')]}")
        sys.exit(1)
    cfg = config[target]
    if not isinstance(cfg, dict):
        err(f"config.json['{target}'] must be a dict, got {type(cfg).__name__}")
        sys.exit(1)
    missing = [k for k in ("host", "port", "dbname", "user", "password") if k not in cfg]
    if missing:
        err(f"config.json['{target}'] missing key(s): {missing}")
        sys.exit(1)
    return cfg, cfg.get("schema", "public")

def open_connection(db_cfg: dict, label: str):
    try:
        conn = psycopg2.connect(
            host=db_cfg["host"],
            port=int(db_cfg["port"]),
            dbname=db_cfg["dbname"],
            user=db_cfg["user"],
            password=db_cfg["password"],
            connect_timeout=10,
        )
        conn.autocommit = False
        info(f"  Connected [{label}]  {db_cfg['host']}:{db_cfg['port']}/{db_cfg['dbname']}")
        return conn
    except Exception as exc:
        err(f"  Cannot connect [{label}]: {exc}")
        sys.exit(1)

def close_connection(conn, label: str):
    try:
        conn.close()
        info(f"  Connection closed [{label}]")
    except Exception as exc:
        err(f"  Cannot close connection [{label}]: {exc}")


def read_csvfile(csvfile: Path) -> list:
    """Read and return the header row from a CSV file.  Exits on any error."""
    if not csvfile.exists():
        err(f"  File not found: {csvfile}");  sys.exit(1)
    if not csvfile.is_file():
        err(f"  Not a file: {csvfile}");       sys.exit(1)
    if csvfile.stat().st_size == 0:
        err(f"  File is empty: {csvfile}");    sys.exit(1)
    try:
        with open(csvfile, "r", encoding="utf-8") as fh:
            reader  = csv.reader(fh, delimiter=csvdelimiter)
            headers = [h.strip() for h in next(reader)]
    except StopIteration:
        err("  CSV has no rows at all");        sys.exit(1)
    except Exception as exc:
        err(f"  Cannot read CSV: {exc}");       sys.exit(1)
    if not headers or all(h == "" for h in headers):
        err("  CSV header row is blank");       sys.exit(1)
    info(f"  Headers ({len(headers)}): {headers}")
    return headers


def generate_ddl(schema: str, table_name: str, headers: list) -> tuple:
    """
    Build CREATE TABLE DDL (all TEXT columns) and lowercased column name list.

    Uses CREATE TABLE (not IF NOT EXISTS) so that if the table still exists when
    serial=1 runs, the CREATE fails loudly instead of silently succeeding against
    a stale schema.  create_table() always drops the table first for serial=1,
    so the table must not exist at this point.
    """
    info("  generate_ddl: schema=%s  table=%s  %d header(s)",
         schema, table_name, len(headers))
    if not headers:
        err("  generate_ddl: headers list is empty — cannot build DDL")
        sys.exit(1)

    db_col_names = [col.lower() for col in headers]
    col_block    = ",\n".join(f'    "{c}"  TEXT' for c in db_col_names)
    ddl = (
        f'CREATE TABLE "{schema}"."{table_name}" (\n'
        f'{col_block}\n'
        f');'
    )
    info("  generate_ddl: DDL ready — %d column(s): %s", len(db_col_names), db_col_names)
    info("  generate_ddl: full DDL:\n%s", ddl)
    return ddl, db_col_names

def table_exists(conn, schema: str, table_name: str) -> bool:
    """Return True if schema.table_name exists in information_schema."""
    info("  table_exists: checking %s.%s", schema, table_name)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT EXISTS ("
                "  SELECT 1 FROM information_schema.tables"
                "  WHERE table_schema = %s AND table_name = %s"
                ")",
                (schema, table_name),
            )
            result = cur.fetchone()[0]
        info("  table_exists: %s.%s → %s", schema, table_name, result)
        return result
    except Exception as exc:
        err("  table_exists: query failed for %s.%s: %s", schema, table_name, exc)
        sys.exit(1)


def get_table_columns(conn, schema: str, table_name: str) -> list:
    """
    Return the ordered list of column names (lowercased) for schema.table_name
    from information_schema.columns.  Returns [] if the table does not exist.
    """
    info("  get_table_columns: querying columns for %s.%s", schema, table_name)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s "
                "ORDER BY ordinal_position",
                (schema, table_name),
            )
            cols = [row[0].lower() for row in cur.fetchall()]
        info("  get_table_columns: %s.%s has %d column(s): %s",
             schema, table_name, len(cols), cols)
        return cols
    except Exception as exc:
        err("  get_table_columns: failed for %s.%s: %s", schema, table_name, exc)
        sys.exit(1)


def verify_table_columns(conn, schema: str, table_name: str,
                         csv_col_names: list, serial: int):
    """
    For serial > 1: confirm that the existing table's columns (from
    information_schema) exactly match the lowercased CSV header names in the
    same order.

    Any mismatch means this serial file was generated from a different schema
    than serial 1 and must not be loaded — doing so would silently insert data
    into the wrong columns.

    Exits with sys.exit(1) on any mismatch.
    """
    info("  verify_table_columns: serial=%d  comparing CSV headers against "
         "existing %s.%s columns", serial, schema, table_name)

    existing_cols = get_table_columns(conn, schema, table_name)

    if not existing_cols:
        err("  verify_table_columns: %s.%s has no columns — "
            "table may be empty or corrupted", schema, table_name)
        sys.exit(1)

    csv_lower = [c.lower() for c in csv_col_names]

    info("  verify_table_columns: CSV    columns (%d): %s", len(csv_lower),  csv_lower)
    info("  verify_table_columns: table  columns (%d): %s", len(existing_cols), existing_cols)

    if csv_lower == existing_cols:
        info("  verify_table_columns: OK — CSV headers match table columns exactly")
        return

    # Detailed mismatch report
    if len(csv_lower) != len(existing_cols):
        err("  verify_table_columns: COLUMN COUNT MISMATCH — "
            "CSV has %d column(s), table has %d column(s)",
            len(csv_lower), len(existing_cols))

    extra_in_csv   = [c for c in csv_lower    if c not in existing_cols]
    missing_in_csv = [c for c in existing_cols if c not in csv_lower]
    order_diffs    = [(i, csv_lower[i], existing_cols[i])
                      for i in range(min(len(csv_lower), len(existing_cols)))
                      if csv_lower[i] != existing_cols[i]]

    if extra_in_csv:
        err("  verify_table_columns: columns in CSV but NOT in table: %s", extra_in_csv)
    if missing_in_csv:
        err("  verify_table_columns: columns in table but NOT in CSV: %s", missing_in_csv)
    if order_diffs:
        for pos, csv_col, tbl_col in order_diffs:
            err("  verify_table_columns: position %d — CSV=%r  table=%r",
                pos, csv_col, tbl_col)

    err("  verify_table_columns: FAILED — serial %d CSV headers do not match "
        "the table created by serial 1. Aborting to prevent corrupt load.", serial)
    sys.exit(1)


def create_table(conn, ddl: str, schema: str, table_name: str,
                 csv_col_names: list, serial: int = 1):
    """
    serial == 1 : DROP table if it exists, then CREATE from DDL (clean slate).
                  Logs the full DDL before executing.
    serial  > 1 : Table must already exist (serial 1 creates it).
                  Verifies that the existing table's columns exactly match the
                  CSV headers before allowing the append to proceed.
                  Aborts if the table is missing or columns differ.
    """
    info("  create_table: serial=%d  schema=%s  table=%s", serial, schema, table_name)
    exists = table_exists(conn, schema, table_name)

    if serial > 1:
        # Append mode
        if not exists:
            err("  create_table: serial=%d but table %s.%s does not exist. "
                "Serial 1 must complete successfully before serial %d can append.",
                serial, schema, table_name, serial)
            sys.exit(1)
        info("  create_table: serial=%d — table exists, verifying column alignment",
             serial)
        verify_table_columns(conn, schema, table_name, csv_col_names, serial)
        info("  create_table: serial=%d — column verification passed, "
             "rows will be appended to %s.%s", serial, schema, table_name)
        return

    # Serial 1: clean slate
    info("  create_table: serial=1 — clean-slate mode for %s.%s", schema, table_name)

    if exists:
        warn("  create_table: table %s.%s already exists — dropping before recreate",
             schema, table_name)
        try:
            with conn.cursor() as cur:
                drop_sql = pgsql.SQL("DROP TABLE {}.{}").format(
                    pgsql.Identifier(schema),
                    pgsql.Identifier(table_name),
                )
                info("  create_table: executing DROP: %s",
                     drop_sql.as_string(conn))
                cur.execute(drop_sql)
            conn.commit()
            info("  create_table: table %s.%s dropped successfully", schema, table_name)
        except Exception as exc:
            conn.rollback()
            err("  create_table: DROP TABLE failed for %s.%s: %s",
                schema, table_name, exc)
            sys.exit(1)
    else:
        info("  create_table: table %s.%s does not exist — proceeding to CREATE",
             schema, table_name)

    info("  create_table: executing CREATE TABLE for %s.%s", schema, table_name)
    try:
        with conn.cursor() as cur:
            info("  create_table: DDL to execute:\n%s", ddl)
            cur.execute(ddl)
        conn.commit()
        info("  create_table: table %s.%s created successfully", schema, table_name)
        # Confirm the table is now visible in information_schema
        actual_cols = get_table_columns(conn, schema, table_name)
        if actual_cols:
            info("  create_table: post-create column check OK — %d column(s): %s",
                 len(actual_cols), actual_cols)
        else:
            err("  create_table: post-create column check FAILED — "
                "table %s.%s shows no columns in information_schema", schema, table_name)
            sys.exit(1)
    except Exception as exc:
        conn.rollback()
        err("  create_table: CREATE TABLE failed for %s.%s: %s",
            schema, table_name, exc)
        err("  create_table: failed DDL was:")
        for line in ddl.splitlines():
            err("    %s", line)
        sys.exit(1)

def create_track_table(conn, schema: str):
    ddl = pgsql.SQL("""
        CREATE TABLE IF NOT EXISTS {schema}.{table} (
            id           SERIAL        PRIMARY KEY,
            file_name    VARCHAR(512)  NOT NULL UNIQUE,
            target       VARCHAR(50),
            table_name   VARCHAR(255),
            country      VARCHAR(10),
            status       VARCHAR(20)   NOT NULL DEFAULT 'processing',
            total_rows   INTEGER,
            loaded_rows  INTEGER,
            bad_rows     INTEGER,
            started_at   TIMESTAMP     NOT NULL DEFAULT NOW(),
            finished_at  TIMESTAMP,
            notes        TEXT
        )
    """).format(
        schema=pgsql.Identifier(schema),
        table=pgsql.Identifier(csvtracking),
    )
    try:
        with conn.cursor() as cur:
            cur.execute(ddl)
        conn.commit()
        info(f"  Tracking table {schema}.{csvtracking} ready")
    except Exception as exc:
        conn.rollback()
        err(f"  Cannot create tracking table: {exc}")
        sys.exit(1)


def check_dup_track_table(conn, schema: str, file_name: str):
    """Exit with error if this file was already loaded successfully."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                pgsql.SQL(
                    "SELECT status, started_at, loaded_rows "
                    "FROM {}.{} WHERE file_name = %s"
                ).format(
                    pgsql.Identifier(schema),
                    pgsql.Identifier(csvtracking),
                ),
                (file_name,),
            )
            row = cur.fetchone()
    except Exception as exc:
        err(f"  Error querying tracking table: {exc}")
        sys.exit(1)

    if row is None:
        info("  First time this file has been seen — proceeding")
        return

    status, started_at, loaded_rows = row
    if status == "success":
        err(f"  Already loaded successfully on {started_at} ({loaded_rows:,} rows).")
        err(f"  To reprocess: DELETE FROM {schema}.{csvtracking}"
            f" WHERE file_name = '{file_name}';")
        sys.exit(1)
    warn(f"  Previous run status='{status}' (started {started_at}) — reprocessing")

def register_file(conn, schema: str, file_name: str, target: str,
                  table_name: str, country: str) -> int:
    try:
        with conn.cursor() as cur:
            cur.execute(
                pgsql.SQL(
                    "INSERT INTO {}.{} "
                    "(file_name, target, table_name, country, status) "
                    "VALUES (%s, %s, %s, %s, 'processing') "
                    "ON CONFLICT (file_name) DO UPDATE "
                    "  SET status = 'processing', "
                    "      started_at = NOW(), "
                    "      finished_at = NULL "
                    "RETURNING id"
                ).format(
                    pgsql.Identifier(schema),
                    pgsql.Identifier(csvtracking),
                ),
                (file_name, target, table_name, country),
            )
            log_id = cur.fetchone()[0]
        conn.commit()
        info(f"  Registered in tracking (log_id={log_id})")
        return log_id
    except Exception as exc:
        conn.rollback()
        err(f"  Cannot register file: {exc}")
        sys.exit(1)

def update_tracking(conn, schema: str, log_id: int, status: str,
                    total: int, loaded: int, bad: int, notes: str = ""):
    try:
        with conn.cursor() as cur:
            cur.execute(
                pgsql.SQL(
                    "UPDATE {}.{} SET "
                    "  status=%s, total_rows=%s, loaded_rows=%s, "
                    "  bad_rows=%s, finished_at=NOW(), notes=%s "
                    "WHERE id=%s"
                ).format(
                    pgsql.Identifier(schema),
                    pgsql.Identifier(csvtracking),
                ),
                (status, total, loaded, bad, notes[:500], log_id),
            )
        conn.commit()
        info(f"  Tracking updated (log_id={log_id}  status={status})")
    except Exception as exc:
        conn.rollback()
        warn(f"  Could not update tracking: {exc}")

def row_count_before(conn, schema: str, table_name: str) -> int:
    try:
        with conn.cursor() as cur:
            cur.execute(
                pgsql.SQL("SELECT COUNT(*) FROM {}.{}").format(
                    pgsql.Identifier(schema),
                    pgsql.Identifier(table_name),
                )
            )
            return cur.fetchone()[0]
    except Exception as exc:
        err(f"  Cannot count rows: {exc}")
        sys.exit(1)


def load_data(csvfile: Path, conn, schema: str, table_name: str,
              headers: list, db_col_names: list, outdir: Path,
              serial: int = 1) -> tuple:
    """
    INSERT all rows from csvfile into schema.table_name.

    serial is used only for logging and bad-file naming so that multiple
    serial files in the same group produce distinct bad-row files.

    Commits every rowscommit rows, then a final commit at the end.
    Bad rows are saved to a separate CSV file in outdir.
    Returns (total_csv_rows, loaded_count, bad_count, bad_file_path_or_None).
    """
    info("  load_data: serial=%d  file=%s  target=%s.%s  columns=%d",
         serial, csvfile.name, schema, table_name, len(db_col_names))

    # Sanity-check: headers list must not be empty
    if not headers or not db_col_names:
        err("  load_data: empty headers or db_col_names — aborting")
        sys.exit(1)

    # Sanity-check: headers and db_col_names must have same length
    if len(headers) != len(db_col_names):
        err("  load_data: headers length (%d) != db_col_names length (%d) — aborting",
            len(headers), len(db_col_names))
        sys.exit(1)

    info("  load_data: CSV headers   : %s", headers)
    info("  load_data: DB col names  : %s", db_col_names)

    insert_stmt = pgsql.SQL(
        "INSERT INTO {schema}.{table} ({cols}) VALUES ({vals})"
    ).format(
        schema=pgsql.Identifier(schema),
        table=pgsql.Identifier(table_name),
        cols=pgsql.SQL(", ").join(map(pgsql.Identifier, db_col_names)),
        vals=pgsql.SQL(", ").join([pgsql.Placeholder()] * len(db_col_names)),
    )
    info("  load_data: INSERT statement built for %d column(s)", len(db_col_names))

    # Bad-row file includes serial so multiple files in the same group
    # produce distinct bad-row files instead of overwriting each other
    ts            = time.strftime("%Y%m%d_%H%M%S")
    bad_file_path = outdir / f"{table_name}__serial{serial:03d}__bad_rows__{ts}.csv"
    bad_fh        = None
    bad_writer    = None
    bad_count     = 0
    loaded_count  = 0
    total_csv_rows = 0
    skipped_rows = 0

    skipped_lines = []  # Track skipped line numbers
    
    def log_bad_line(bad_line):
        """Callback for on_bad_lines - captures skipped rows"""
        skipped_lines.append(bad_line)
        return None  # Skip the line
    
    try:
        info("  load_data: reading CSV with pandas  delimiter=%r", csvdelimiter)
        info("  load_data: mode=skip_bad_lines — malformed rows will be skipped")
        
        # Count total lines in file first (for comparison)
        with open(csvfile, 'r', encoding='utf-8') as f:
            total_file_lines = sum(1 for _ in f) - 1  # minus header
        
        df = pd.read_csv(csvfile, sep=csvdelimiter, dtype=str,
                         keep_default_na=False, 
                         on_bad_lines=log_bad_line,
                         engine='python')  # python engine supports callback
        #total_csv_rows = len(df)
        total_csv_rows = total_file_lines
        #skipped_rows = total_file_lines - total_csv_rows
        skipped_rows = total_file_lines - len(df)

        if skipped_rows > 0:
            warn("  SKIPPED %d malformed row(s) during CSV parse", skipped_rows)
            warn("  File had %d data rows, successfully parsed %d rows", total_file_lines, len(df))
            
            bad_count += skipped_rows

            if bad_writer is None:
                bad_fh     = open(bad_file_path, "w", newline="", encoding="utf-8")
                fieldnames = list(df.columns) + ["_row_index", "_error"]
                bad_writer = csv.DictWriter(bad_fh, fieldnames=fieldnames, delimiter=csvdelimiter)
                bad_writer.writeheader()
                warn("  load_data: bad-rows file: %s", bad_file_path)

            raw_bad_lines = []
            expected_count = len(headers)
            try:
                with open(csvfile, "r", encoding="utf-8") as raw_fh:
                    raw_reader = csv.reader(raw_fh, delimiter=csvdelimiter)
                    next(raw_reader)  # skip header
                    for raw_line in raw_reader:
                        if len(raw_line) != expected_count:
                            raw_bad_lines.append(raw_line)
            except Exception as re_exc:
                warn("  load_data: could not re-read raw bad lines: %s", re_exc)

            warn("  Malformed rows recovered: %d", len(raw_bad_lines))
            for i, bad_line in enumerate(raw_bad_lines, 1):
                line_str = str(bad_line)[:500]
                warn("  [MALFORMED %d/%d] fields=%d expected=%d  %s",
                     i, skipped_rows, len(bad_line), expected_count, line_str)
                print(f"  [BAD ROW] malformed {i}/{skipped_rows}  "
                      f"fields={len(bad_line)} expected={expected_count}: {line_str}")
                bad_rec = {"_row_index": f"malformed_{i}",
                           "_error": f"field count mismatch: got {len(bad_line)} expected {expected_count}"}
                for ci, col in enumerate(df.columns):
                    bad_rec[col] = bad_line[ci] if ci < len(bad_line) else ""
                bad_writer.writerow(bad_rec)

            if len(raw_bad_lines) > skipped_rows:
                warn("  load_data: raw re-read found %d bad lines but skipped_rows=%d — using raw count",
                     len(raw_bad_lines), skipped_rows)
        else:
            info("  load_data: no malformed rows detected")
        info("  load_data: CSV rows (excl. header): %s  CSV columns: %d  %s",
             f"{total_csv_rows:,}", len(df.columns), list(df.columns))

        # Verify CSV columns match expected headers (guard against pandas
        # silently adding/renaming columns due to delimiter detection)
        csv_actual_cols = [c.lower() for c in df.columns]
        csv_expected_cols = [h.lower() for h in headers]
        if csv_actual_cols != csv_expected_cols:
            err("  load_data: pandas-parsed column names do not match "
                "expected headers!")
            err("  load_data: expected : %s", csv_expected_cols)
            err("  load_data: actual   : %s", csv_actual_cols)
            raise ValueError(
                f"Column mismatch after pandas read — "
                f"expected {len(csv_expected_cols)} cols, got {len(csv_actual_cols)}"
            )
        info("  load_data: pandas column check OK")

        with conn.cursor() as cur:
            for idx, row in df.iterrows():
                values = [None if row.get(h, None) == "" else row.get(h, None)
                          for h in headers]

                cur.execute("SAVEPOINT sp_row")
                try:
                    cur.execute(insert_stmt, values)
                    cur.execute("RELEASE SAVEPOINT sp_row")
                    loaded_count += 1

                    if loaded_count % rowscommit == 0:
                        conn.commit()
                        info("  load_data: serial=%d  committed %s / %s rows",
                             serial, f"{loaded_count:,}", f"{total_csv_rows:,}")

                except Exception as row_exc:
                    cur.execute("ROLLBACK TO SAVEPOINT sp_row")
                    cur.execute("RELEASE SAVEPOINT sp_row")
                    bad_count += 1

                    if bad_writer is None:
                        bad_fh     = open(bad_file_path, "w", newline="",
                                          encoding="utf-8")
                        fieldnames = list(df.columns) + ["_row_index", "_error"]
                        bad_writer = csv.DictWriter(bad_fh, fieldnames=fieldnames,
                                                    delimiter=csvdelimiter)
                        bad_writer.writeheader()
                        warn("  load_data: serial=%d  first bad row at "
                             "pandas index %d", serial, idx)
                        warn("  load_data: bad-rows file: %s", bad_file_path)

                    bad_rec               = {col: row.get(col, "") for col in df.columns}
                    bad_rec["_row_index"] = idx
                    bad_rec["_error"]     = str(row_exc)[:500]
                    bad_writer.writerow(bad_rec)

                    if bad_count <= 5:
                        err("  load_data: serial=%d  row %d: %s", serial, idx, str(row_exc)[:110])
                        print(f"    [BAD_ROW] serial={serial} pandas_index={idx} error={str(row_exc)[:110]},  values={list(values)}")
                    elif bad_count == 6:
                        err("  load_data: serial=%d  further row errors logged to bad-rows file only", serial)
                        print(f"  [BAD ROW] serial={serial}  more than 5 bad rows — further rows logged to {bad_file_path} only")

        conn.commit()
        info("  load_data: final commit done")

    
    except Exception as fatal:
        conn.rollback()
        err("  load_data: serial=%d  FATAL error — transaction rolled back: %s",
            serial, fatal)
        raise
    finally:
        if bad_fh:
            bad_fh.close()
            info("  load_data: bad-rows file closed")

    info("  load_data: serial=%d  COMPLETE — loaded=%s / total=%s  bad=%s  skipped_malformed=%s",
         serial, f"{loaded_count:,}", f"{total_csv_rows:,}", f"{bad_count:,}", 
         f"{skipped_rows:,}" if skipped_rows > 0 else "0")

    if bad_count:
        warn("  load_data: serial=%d  %s bad row(s) → %s", serial, f"{bad_count:,}", bad_file_path)
        print(f"  [BAD_ROW]  serial={serial} {bad_count} bad_rows ->  → {bad_file_path.name}")
    
    if skipped_rows > 0:
        warn("  load_data: serial=%d  %s malformed row(s) skipped during CSV parse",
             serial, f"{skipped_rows:,}")
        
    return_tuple = (total_csv_rows, loaded_count, bad_count, bad_file_path)
    
    if bad_count == 0:
        info("  load_data: serial=%d  no bad rows", serial)
    
    return return_tuple

def run(csvfile: Path, target: str, table_name: str, country: str, serial: int = 1):

    import traceback as _tb

    start    = time.time()
    filename = csvfile.name

    info("=" * 70)
    info("loadcsv.run START  file=%s  target=%s  table=%s  country=%s  serial=%d",
         filename, target, table_name, country, serial)


    info("── Step 1: Reading CSV headers from %s", csvfile)
    if not csvfile.exists():
        err("  CSV file not found: %s", csvfile)
        sys.exit(1)
    info("  File size: %s bytes", f"{csvfile.stat().st_size:,}")
    headers = read_csvfile(csvfile)
    info("  Step 1 done — %d header(s)", len(headers))


    info("── Step 2: Loading config and resolving schema")
    config              = load_config()
    db_cfg, schema_name = get_db_cfg(config, target)
    info("  schema_name=%s  host=%s  dbname=%s",
         schema_name, db_cfg.get("host"), db_cfg.get("dbname"))
    outdir = Path(
        config.get("paths", {}).get("output_dir", str(prjroot / "output"))
    ).expanduser() / "bad_rows"
    outdir.mkdir(parents=True, exist_ok=True)
    info("  bad-rows dir: %s", outdir)
    info("  Step 2 done")


    info("── Step 3: Opening setup connection")
    conn_setup = open_connection(db_cfg, "setup")

    info("── Step 4: Ensuring tracking table exists")
    create_track_table(conn_setup, schema_name)

    info("── Step 5: Duplicate-load guard")
    check_dup_track_table(conn_setup, schema_name, filename)

    info("── Step 6: Registering file in tracking table")
    log_id = register_file(conn_setup, schema_name, filename,
                           target, table_name, country)

    if serial == 1:
       
        info("── Step 7a: serial=1 — generating DDL and creating table")
        ddl, db_col_names = generate_ddl(schema_name, table_name, headers)
        create_table(conn_setup, ddl, schema_name, table_name,
                     db_col_names, serial=1)
        info("  Step 7a done — table %s.%s ready for loading", schema_name, table_name)
    else:
        
        info("── Step 7b: serial=%d — verifying existing table column alignment",
             serial)
        db_col_names = [h.lower() for h in headers]
        # create_table with serial>1 checks existence and calls verify_table_columns
        create_table(conn_setup, "", schema_name, table_name,
                     db_col_names, serial=serial)
        info("  Step 7b done — column alignment confirmed")

  
    info("── Step 8: Closing setup connection")
    close_connection(conn_setup, "setup")
    info("  Setup connection closed — locks released")

  
    info("── Step 9: Opening load connection")
    conn_load = open_connection(db_cfg, "load")

   
    info("── Step 10: Snapshotting row count before load")
    rows_before = row_count_before(conn_load, schema_name, table_name)
    info("  Rows in %s.%s before load: %s", schema_name, table_name,
         f"{rows_before:,}")

    
    info("── Step 11: Loading data  serial=%d  batch_size=%d", serial, rowscommit)
    try:
        total_csv, loaded, bad_count, bad_file = load_data(
            csvfile, conn_load, schema_name, table_name,
            headers, db_col_names, outdir,
            serial=serial,
        )

        rows_after = row_count_before(conn_load, schema_name, table_name)
        rows_added = rows_after - rows_before
        info("  Rows after load: %s  (+%s added this file)",
             f"{rows_after:,}", f"{rows_added:,}")

        info("── Step 12: Updating tracking — status=success")
        update_tracking(
            conn_load, schema_name, log_id, "success",
            total_csv, loaded, bad_count,
            f"serial={serial}  bad_file={bad_file}" if bad_file
            else f"serial={serial}",
        )
    except Exception as exc:
        err("  Data load ABORTED for serial=%d: %s", serial, exc)
        err("  Traceback:\n%s", _tb.format_exc())
        update_tracking(conn_load, schema_name, log_id, "failed",
                        0, 0, 0,
                        f"serial={serial}  error={str(exc)[:450]}")
        close_connection(conn_load, "load")
        sys.exit(1)

    # Close load connection 
    info("── Step 13: Closing load connection")
    close_connection(conn_load, "load")

    elapsed = time.time() - start
    info("loadcsv.run DONE  serial=%d  file=%s  elapsed=%.1fs",
         serial, filename, elapsed)
    info("=" * 70)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Load a CSV file into a PostgreSQL schema.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  Standalone:  python loadcsv.py --file data.csv --target saphyb "
            "--table addresses --country FR\n"
            "  Multi-file:  python loadcsv.py --file data_002.csv --target saphyb "
            "--table addresses --country FR --serial 2"
        ),
    )
    parser.add_argument("--file",    required=True, help="Path to CSV file")
    parser.add_argument("--target",  required=True, help="Config key: saphyb or sapcc2")
    parser.add_argument("--table",   required=True, help="Target table name")
    parser.add_argument("--country", required=True, help="Country code, e.g. FR")
    parser.add_argument(
        "--serial", type=int, default=1,
        help="Serial # of this file in a multi-file group (default 1). "
             "1=drop+recreate table. 2+=append only.",
    )
    args = parser.parse_args()
    run(
        csvfile    = Path(args.file).expanduser().resolve(),
        target     = args.target,
        table_name = args.table,
        country    = args.country,
        serial     = args.serial,
    )

