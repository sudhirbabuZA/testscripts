#!/usr/bin/env python3

import os
import re
import sys
import csv
import json
import shutil
import logging
import subprocess
import psycopg2
from collections import defaultdict
from pathlib import Path
from datetime import datetime

# == Environment setup (critical for cron) ====================================
os.environ["PATH"] = (
    "/usr/local/bin:/usr/bin:/bin:/snap/bin:"
    + os.environ.get("PATH", "")
)
os.environ["PYTHONUNBUFFERED"] = "1"

PRJROOT      = Path("/home/sbabu_smythstoys_com/project")
CSV_DIR      = PRJROOT / "csvdata"
ARCHIVE_DIR  = CSV_DIR  / "archive"
SCRIPTS_DIR  = PRJROOT  / "scripts"
LOGDIR       = PRJROOT  / "logging"
CONFIG_FILE  = PRJROOT  / "config" / "config.json"
OUTPUT_DIR   = PRJROOT  / "output"
CSV_LOAD_LOG = "csv_load_log"
csvdelimiter = ";"

# Import sibling scripts as modules 
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import loadcsv   # noqa: E402
import testcmp   # noqa: E402

# == Remote ===
# GCP Bucket for Hybris
GCP_BUCKET    = "gs://hybris-migration-validation-bucket-qa"
GCP_OUTPUT_BUCKET = "gs://hybris-migration-validation-bucket-qa/de/output"
GCP_ARCHIVE = "gs://hybris-migration-validation-bucket-qa/de/archive"
# AZ Container for CC2
AZ_CONTAINER   = 'https://yqztx7psf45vzy8zzfmxv3o.blob.core.windows.net/hybris'
AZ_SAS_TOKEN   = '?se=2026-12-31&sp=rwdlacup&spr=https&sv=2026-02-06&ss=b&srt=sco&sig=pmBS/KLq70%2BLCuSkpmvvE4NfRXai1d343nkXNvI4kGQ%3D' 
AZ_INC_PATTERN = "CC2-*.csv"
AZ_ARCHIVE  = 'https://yqztx7psf45vzy8zzfmxv3o.blob.core.windows.net/hybris/de/archive' 

# == Sort key per table ===
SORT_KEYS = {
    "addresses": "owner,creationtime",
    "customers":  "uid,creationtime",
    "orders":     "code,creationtime",
    "returns": "ordercode,rma,creationtime",
    #"returnEntry": "returnrequest,product,creationtime" --- DE ,
    "returnEntry": "ordercode,creationtime,product,reason,replacement,status",
    "returnRequest": "code,rma,creationtime,articleid,reasoncode",
    "orderReturnRecord" : "ordercode,creationtime",
    "wishlists": "id,creation_time",
    #"orderentries": "order,entrynumber,product",
    "orderentries": "order,entrynumber",
    "orderhistoryentries": "order,timestamp,description",
    "promotion": "orderreference,promotioncode,productcode,adjustedunitprice",
    "paymenttransactions":"code,creationtime",
    "paymenttransactionentries":"code,creationtime,transactionstatusdetails",
    "orderprocesses":"processcode,creationtime",
    "paymentinfo": "paymentmethodid,creationtime",
}

# == Ignore fields per table (columns to exclude from comparison) ===
IGNORE_FIELDS = {
    "customers": "originaluid,token",
    "orders": "orderreferencebarcode,originalversion",
    "orderentries" : "product,calculated",
    "orderhistoryentries": "description",
    "returnEntry": "returnrequest",
    "returnRequest": "modifiedtime,ordercode",
    "wishlists": "user_uid",
    "paymenttransactions": "info",
    "orderprocesses": "ordercode,modifiedtime",
    "returns": "modifiedtime",
    "paymentinfo": "user,cardnumber,subscriptionid",
}

## == SITE_IDS ==
SITE_IDS =  {"de", "at", "ch"}

## == REMOTE_DIRS ==
REMOTE_DIRS = {
   "customers": "registered",
   "addresses":   "guest",
   "orders": "orders",
   "orderentries": "orders",
   "orderhistoryentries": "orders",
   "paymenttransactions": "PaymentTransactions",
   "paymenttransactionentries": "PaymentTransactions",
   "returnEntry": "returnEntry",
   "returnRequest": "returnRequest",
   "wishlists": "wishlists",
   "orderprocesses": "orderprocesses",
   "orderReturnRecord": "orderReturnRecord",
   "promotion": "promotion",
}

## == PRINT ADDITIONAL COLUMNS DATA =====
ADDL_COLUMN_DATA = { 
        "orders":               ["code"],
        "orderentries":         ["order"],
        "orderhistoryentries":  ["order"],
        "paymenttransactions":  ["order"],
        "returnEntry": ["ordercode,creationtime"],
        "returnRequest": ["ordercode"],
                    "promotion": ["orderreference"],
        }

# == Schema map ===
SCHEMA_MAP = {
    "HYB": "saphyb",
    "CC2": "sapcc2",
}

# == Regex for date key ===
_MATCH_KEY_RE = re.compile(r'FROM-\d{8}-TO-\d{8}')
_FROM_DATE_RE = re.compile(r'(?<=FROM-)\d{8}')


# == Logging ===
LOGDIR.mkdir(parents=True, exist_ok=True)
_LOG_FILE = LOGDIR / "processcsv.log"
_log_fmt = "[%(asctime)s] [%(levelname)-5s] %(message)s"
_log_date = "%Y-%m-%d %H:%M:%S"
logging.basicConfig(
    level=logging.INFO,
    format=_log_fmt,
    datefmt=_log_date,
    handlers=[logging.FileHandler(str(_LOG_FILE), encoding="utf-8"), logging.StreamHandler(sys.stdout)],
)
log  = logging.getLogger("process_pairs")

# == Filename parsers ===

def get_schema(fname: str) -> str:
    """First 3 chars → schema name. HYB→saphyb, CC2→sapcc2."""
    return SCHEMA_MAP.get(Path(fname).name[:3].upper(), "")


def get_country(fname: str) -> str:
    """Token between 1st and 2nd hyphen. HYB-FR-... → FR"""
    parts = Path(fname).name.split("-")
    return parts[1] if len(parts) > 1 else ""


def get_table(fname: str) -> str:
    """Token after 2nd hyphen. HYB-FR--... → addresses"""
    parts = Path(fname).name.split("-")
    return parts[2] if len(parts) > 2 else ""


def get_match_key(fname: str) -> str:
    """FROM-YYYYMMDD-TO-YYYYMMDD portion of the filename."""
    m = _MATCH_KEY_RE.search(Path(fname).name)
    return m.group() if m else ""


def get_from_date(fname: str) -> str:
    """YYYYMMDD from FROM-YYYYMMDD in the filename."""
    m = _FROM_DATE_RE.search(Path(fname).name)
    return m.group() if m else ""

def get_serial(fname: str) -> int:
    parts = Path(fname).stem.split("-") ## stripping stem
    try:
        return int(parts[8])
    except (IndexError, ValueError):
        return 1  # single-file - serial 1

# == Subprocess run (shell tools only: gsutil, azcopy) =======================

def run_cmd(label: str, cmd: list) -> bool:
    log.info("    $ %s", " ".join(str(c) for c in cmd))
    with open(_LOG_FILE, "a", encoding="utf-8") as lf:
        result = subprocess.run(cmd, stdout=lf, stderr=lf, text=True)
    if result.returncode != 0:
        log.error("    %s failed (exit %d)", label, result.returncode)
        return False
    return True


# == loadcsv module caller =====================================================

def call_loadcsv(csvfile: Path, target: str, table: str,
                 country: str, serial: int) -> bool:
    """
    Call loadcsv.run() directly (no subprocess).  loadcsv writes structured output to loadcsv.log.
    """
    log.info("    [loadcsv] target=%s  table=%s  serial=%d  file=%s", target, table, serial, csvfile.name)
    try:
        loadcsv.run(
            csvfile    = csvfile,
            target     = target,
            table_name = table,
            country    = country,
            serial     = serial,
        )
        log.info("    [loadcsv] completed successfully — serial=%d  file=%s",
                 serial, csvfile.name)
        return True
    except SystemExit as exc:
        log.error("    [loadcsv] exited with code %s — serial=%d  file=%s",
                  exc.code, serial, csvfile.name)
        return False
    except Exception as exc:
        import traceback as _tb
        log.error("    [loadcsv] raised exception — serial=%d  file=%s: %s",
                  serial, csvfile.name, exc)
        log.error("    [loadcsv] traceback:\n%s", _tb.format_exc())
        return False


# == testcmp module caller =====================================================

def call_testcmp(table: str, sort_key_val: str, ignore_fields_val: str = "", filename_suffix: str = "", siteid: str = "", addl_column_data: list = None) -> Path:
    """ Call testcmp.run_comparison() directly (no subprocess).  testcmp writes structured output to testcmp.log.  """
    sort_cols = [c.strip() for c in sort_key_val.split(",") if c.strip()] if sort_key_val else []
    ignore_cols = [c.strip() for c in ignore_fields_val.split(",") if c.strip()] if ignore_fields_val else []
    site = siteid.lower().strip()
    addl_data = addl_column_data or []
    log.info("    [testcmp] table=%s  sort_cols=%s  ignore_cols=%s  suffix=%s country=%s addl_column=%s",
             table, sort_cols or "(none)", ignore_cols or "(none)", filename_suffix or "(none)", site or "(none)", addl_column_data or "(none)")
    try:
        xlsx_path = testcmp.run_comparison(table, sort_cols, ignore_cols, filename_suffix, site, addl_data)
        log.info("    [testcmp] completed — report: %s", xlsx_path.name)
        return xlsx_path
    except SystemExit as exc:
        log.error("    [testcmp] exited with code %s — table=%s", exc.code, table)
        return None
    except Exception as exc:
        import traceback as _tb
        log.error("    [testcmp] raised exception — table=%s: %s", table, exc)
        log.error("    [testcmp] traceback:\n%s", _tb.format_exc())
        return None

# == Remote pull ===

def pull_from_gcp():
    log.info("== Pulling HYB files from GCP ==========================")
    if not GCP_BUCKET:
        log.warning("   GCP_BUCKET not configured — skipping pull")
        return
    folder_count = 0
    total_folders = len(SITE_IDS) * len(REMOTE_DIRS)

    for siteid in SITE_IDS:
        log.info(" [GCP] Processing site: %s", siteid.upper())

        for dir_key, dir_name in REMOTE_DIRS.items(): 
            src = f"{GCP_BUCKET}/{siteid}/{dir_name}/HYB-*.csv"
            log.info("    GCP Pulling Site=%s | Folder=%s", siteid, dir_name)
            cmd = ["/snap/bin/gsutil", "-m", "cp", src, str(CSV_DIR) + "/"]
            label = f"gcp pull {siteid}/{dir_name}"
            if run_cmd(label, cmd):
                folder_count += 1
                log.info(" GCP success: %s/%s", siteid, dir_name)
            else:
                log.info(" GCP Failed: %s/%s", siteid, dir_name)

        log.info("  GCP pull completed - %d/%d folders successfull", folder_count, total_folders)

def pull_from_azure():
    log.info("== Pulling CC2 files from Azure ========================")
    if not AZ_CONTAINER or AZ_CONTAINER.startswith("https://your"):
        log.warning("   AZ_CONTAINER not configured — skipping pull")
        return
    folder_count = 0
    total_folders = len(SITE_IDS) * len(REMOTE_DIRS)

    for siteid in SITE_IDS:
        log.info(" [AZ] Processing site: %s", siteid.upper())

        for dir_key, dir_name in REMOTE_DIRS.items():
            src = f"{AZ_CONTAINER}/{siteid}/{dir_name}/*{AZ_SAS_TOKEN}"
            log.info("     AZ Pulling Site=%s | Folders=%s", siteid, dir_name)
            cmd = ["/usr/bin/azcopy", "copy", src, str(CSV_DIR) + "/", "--include-pattern", AZ_INC_PATTERN, "--from-to=BlobLocal", "--recursive", "--overwrite=ifSourceNewer", "--log-level=INFO"]
            label = f"az pull {siteid}/{dir_name}"
            if run_cmd(label, cmd):
                folder_count += 1
                log.info("  AZ success: %s/%s", siteid, dir_name)
            else:
                log.info("  AZ Failed: %s/%s", siteid, dir_name)

        log.info("  AZ Pull completed - %d/%d folders successful", folder_count, total_folders)

def upload_to_gcp(xlsx_path: Path,siteid: str) -> bool:
    if not GCP_BUCKET or GCP_BUCKET.startswith("gs://your"):
        log.warning("  GCP_OUTPUT_BUCKET not configured — skipping upload")
        return False
    if not xlsx_path.exists():
        log.error("  Spreadsheet not found for upload: %s", xlsx_path)
        return False
    site = siteid.lower().strip()
    if not site:
        log.error("invalid site")
        return False
    dst = f"{GCP_BUCKET}/{site}/output/{xlsx_path.name}"
    log.info("  Uploading %s → %s", xlsx_path.name, dst)
    with open(_LOG_FILE, "a", encoding="utf-8") as lf:
        result = subprocess.run(["/snap/bin/gsutil", "cp", str(xlsx_path), dst], stdout=lf, stderr=lf, text=True)
    if result.returncode != 0:
        log.error("  /snap/bin/gsutil cp failed for %s", xlsx_path.name)
        return False
    log.info("  Upload successful: %s", dst)
    return True

def rename_remote_gcp(fname: str) -> bool:
    if not GCP_BUCKET or GCP_BUCKET.startswith("gs://your"):
        log.warning("  GCP_BUCKET not configured — skipping remote rename for %s", fname)
        return False
    siteid = get_country(fname).lower()
    dir_name = get_table(fname) 
    src = f"{GCP_BUCKET}/{siteid}/{dir_name}/{fname}"
    dst = f"{GCP_BUCKET}/{siteid}/{dir_name}/{fname}.processed"
    log.info("  renaming GCP: %s → %s", src, dst)
    with open(_LOG_FILE, "a", encoding="utf-8") as lf:
        result = subprocess.run(["/snap/bin/gsutil", "-m", "mv", src, dst], stdout=lf, stderr=lf, text=True)
    if result.returncode != 0:
        log.error("  /snap/bin/gsutil mv failed for %s", fname)
        return False
    return True

def rename_remote_az(fname: str) -> bool:
    if not AZ_CONTAINER or AZ_CONTAINER.startswith("https://your"):
        log.warning("  AZ_CONTAINER not configured — skipping remote rename for %s", fname)
        return False
    siteid = get_country(fname).lower()
    dir_name = get_table(fname)
    src = f"{AZ_CONTAINER}/{siteid}/{dir_name}/{fname}{AZ_SAS_TOKEN}"
    dst = f"{AZ_CONTAINER}/{siteid}/{dir_name}/{fname}.processed{AZ_SAS_TOKEN}"
    log.info("  Renaming Azure: %s → %s", src, dst)
    with open(_LOG_FILE, "a", encoding="utf-8") as lf:
        copy_ok = subprocess.run(["/usr/bin/azcopy", "copy", src, dst], stdout=lf, stderr=lf, text=True).returncode == 0
    if not copy_ok:
        log.error("  azcopy copy failed for %s", fname)
        return False
    with open(_LOG_FILE, "a", encoding="utf-8") as lf:
        del_ok = subprocess.run(["/usr/bin/azcopy", "remove", src], stdout=lf, stderr=lf, text=True).returncode == 0
    if not del_ok:
        log.error("  azcopy remove failed for %s (copy succeeded — manual cleanup needed)", fname)
        return False
    return True

def load_db_config() -> dict:
    if not CONFIG_FILE.exists():
        log.error("config.json not found: %s", CONFIG_FILE)
        return None
    try:
        with open(CONFIG_FILE, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except json.JSONDecodeError as exc:
        log.error("Invalid JSON in config.json: %s", exc)
        return None

def open_db_connection(config: dict, schema: str):
    db_cfg = config.get(schema, {})
    if not db_cfg:
        log.error("No config entry found for schema '%s'", schema)
        return None
    try:
        return psycopg2.connect(
            host=db_cfg["host"],
            port=db_cfg.get("port", 5432),
            dbname=db_cfg["dbname"],
            user=db_cfg["user"],
            password=db_cfg["password"],
        )
        conn.autocommit = False
        return conn
    except Exception as exc:
        log.error("Cannot connect to DB for schema '%s': %s", schema, exc)
        return None

def db_row_count(conn, schema: str, table: str) -> int:
    """Return the current row count of schema.table. Returns -1 on error or if table doesn't exist."""
    try:
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{schema}"."{table}"')
            return cur.fetchone()[0]
    except psycopg2.errors.UndefinedTable:
        log.warning("Table %s.%s does not exist yet (will be created on first load) - returning -1", schema, table)
        return -1
    except Exception as exc:
        log.error("Row count failed for %s.%s: %s", schema, table, exc)
        return -1

def rollback_rows(conn, schema: str, table: str, rows_before: int) -> bool:
    try:
        with conn.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{schema}"."{table}"')
            rows_now = cur.fetchone()[0]
        rows_added = rows_now - rows_before
        if rows_added <= 0:
            log.info("  Rollback %s.%s: nothing to delete (before=%d, now=%d)", schema, table, rows_before, rows_now)
            return True
        log.info("  Rollback %s.%s: will delete %d rows (before=%d, now=%d)", schema, table, rows_added, rows_before, rows_now)
        with conn.cursor() as cur:
            cur.execute(f'''
                DELETE FROM "{schema}"."{table}"
                WHERE ctid IN (
                    SELECT ctid FROM "{schema}"."{table}"
                    ORDER BY ctid DESC
                    LIMIT %s
                )
            ''', (rows_added,))
        conn.commit()
        log.info("  Rollback %s.%s: %d rows deleted", schema, table, rows_added)
        return True
    except Exception as exc:
        log.error("  Rollback failed for %s.%s: %s", schema, table, exc)
        try:
            conn.rollback()
        except Exception:
            pass
        return False

def remove_from_tracking(conn, schema: str, filenames: list) -> bool:
    if not filenames:
        return True
    try:
        placeholders = ", ".join(["%s"] * len(filenames))
        with conn.cursor() as cur:
            cur.execute(
                f'DELETE FROM "{schema}"."{CSV_LOAD_LOG}" '
                f'WHERE file_name IN ({placeholders})',
                filenames,
            )
            deleted = cur.rowcount
        conn.commit()
        log.info("  Removed %d entry/entries from %s.%s: %s",
                 deleted, schema, CSV_LOAD_LOG, filenames)
        return True
    except Exception as exc:
        log.error("  remove_from_tracking failed for %s.%s: %s", schema, CSV_LOAD_LOG, exc)
        try:
            conn.rollback()
        except Exception:
            pass
        return False

def validate_csv_field_counts(filepath: Path) -> bool:
    fname = filepath.name
    log.info("     Validating field counts: %s", fname)

    if not filepath.exists():
        log.error("    [FIELD-COUNT] File not found: %s", fname)
        return False
    if filepath.stat().st_size == 0:
        log.error("    [FIELD-COUNT] File is empty: %s", fname)
        return False
    bad_rows = [] # list of [line no, expected, actual]
    header_count = None

    try:
        with open(filepath, "r", encoding="utf-8") as fh:
            reader = csv.reader(fh, delimiter=csvdelimiter)
            for line_no, fields in enumerate(reader, start=1):
                if line_no == 1:
                    header_count = len(fields)
                    log.info("     [FIELD-COUNT %s - header has %d field(s)", fname, header_count)
                    continue
                actual = len(fields)
                if actual != header_count:
                    bad_rows.append((line_no, header_count, actual))
                    # Log first 10 bad rows individually; summarise the rest
                    if len(bad_rows)<=10:
                        log.error("     [FIELD-COUNT] %s line %d: expected %d field(s), got %d", fname, line_no, header_count, actual,)
    except Exception as exc:
        log.error("     [FIELD-COUNT] Cannot read %s: %s", fname, exc)
        return False
    
    if header_count is None:
        log.error("     [FIELD-COUNT] %s: file has no rows at all", fname)
        return False

    if bad_rows:
        if len(bad_rows) > 10:
            log.error("    [FIELD-COUNT] %s: %d row(s) with wrong field count (girst 10 logged above)", fname, len(bad_rows),)
        log.error("     [FIELD-COUNT] FAILED %s - %d of %d data rows(s) have a field-count mismatch (header=%d). Skipping group.", fname, len(bad_rows), line_no - 1, header_count,)
        return False 

    log.info("      [FIELD-COUNT] OK %s - all %d data row(s) match header count %d", fname, line_no - 1, header_count)
    return True


def validate_group_field_counts(file_list: list, side_label: str) -> bool:
    failed = []
    for f in file_list:
        if not validate_csv_field_counts(f):
            failed.append(f.name)

    if failed:
        log.error(
            "    [FIELD-COUNT] %s validation FAILED for %d file(s): %s - "
            "    skipping entire group",
            side_label, len(failed), failed,
        )
        return False
    return True

# == Serial sequence validator ================================================

def validate_serial_sequence(file_list: list, side_label: str) -> bool:
    """
    Returns True  — sequence 1..N is complete and contiguous.
    Returns False — sequence is broken; the group will be skipped.
    """
    if not file_list:
        log.error("  [SERIAL] %s: empty file list", side_label)
        return False

    serials  = [get_serial(f.name) for f in file_list]
    expected = list(range(1, len(serials) + 1))

    log.info("  [SERIAL] %s: %d file(s)  serials found    : %s", side_label, len(file_list), serials)
    log.info("  [SERIAL] %s: %d file(s)  serials expected : %s", side_label, len(file_list), expected)

    # Check for duplicates
    seen = {}
    duplicates = []
    for s, f in zip(serials, file_list):
        if s in seen:
            duplicates.append((s, f.name, seen[s]))
        else:
            seen[s] = f.name
    if duplicates:
        for s, fname, first_fname in duplicates:
            log.error("  [SERIAL] %s: duplicate serial %d — %s already seen as %s", side_label, s, fname, first_fname)
        log.error("  [SERIAL] %s: FAILED — duplicate serials. Skipping group.", side_label)
        return False

    # Serial 1 must be present (DROP+CREATE)
    if serials[0] != 1:
        log.error("  [SERIAL] %s: FAILED — first serial is %d, not 1. "
                  "Serial 1 (DROP+CREATE) must be present. Skipping group.", side_label, serials[0])
        return False

    # No gaps
    gaps = [s for s in expected if s not in seen]
    if gaps:
        log.error("  [SERIAL] %s: FAILED — missing serial(s): %s. "
                  "Sequence must be contiguous. Skipping group.", side_label, gaps)
        return False

    log.info("  [SERIAL] %s: OK — sequence 1..%d is complete and contiguous", side_label, len(serials))
    return True


# == Main ======================================================================

def main():
    # Ensure directories exist
    CSV_DIR.mkdir(parents=True, exist_ok=True)
    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    log.info("========================================================")
    log.info("processcsv.py started")
    log.info("CSV dir     : %s", CSV_DIR)
    log.info("Archive dir : %s", ARCHIVE_DIR)

    # Confirm sibling modules loaded correctly
    log.info("loadcsv module : %s", getattr(loadcsv, "__file__", "unknown"))
    log.info("testcmp module : %s", getattr(testcmp, "__file__", "unknown"))

    # Load DB config
    db_config = load_db_config()
    if db_config is None:
        log.error("Cannot read config.json — rollback will not be available if loads fail")

    # Pull remote files
    #pull_from_gcp()
    #pull_from_azure()
 
    # ====== Collect and sort ALL CSV files ============================
    # Alphabetical sort == ascending serial within any group because filenames
    # encode table, date, and serial in a structured way.
    log.info("== Scanning for CSV files ==============================")
    all_hyb_files = sorted(CSV_DIR.glob("HYB-*.csv"))
    all_cc2_files = sorted(CSV_DIR.glob("CC2-*.csv"))

    log.info("Found %d HYB file(s) and %d CC2 file(s) in %s",
             len(all_hyb_files), len(all_cc2_files), CSV_DIR)

    if not all_hyb_files:
        log.warning("No HYB-*.csv files found in %s — nothing to process", CSV_DIR)
        log.info("processcsv.py finished (no files)")
        return

    log.info("HYB files (ascending order):")
    for f in all_hyb_files:
        log.info("  HYB  serial=%-3s  %s", get_serial(f.name), f.name)
    log.info("CC2 files (ascending order):")
    for f in all_cc2_files:
        log.info("  CC2  serial=%-3s  %s", get_serial(f.name), f.name)

    # ============ Group HYB files ==============================
    hyb_groups: dict = defaultdict(list)
    skip_count = 0

    for hyb_file in all_hyb_files:
        country   = get_country(hyb_file.name)
        table     = get_table(hyb_file.name)
        match_key = get_match_key(hyb_file.name)
        schema    = get_schema(hyb_file.name)
        if not all([country, table, match_key, schema]):
            log.warning("Skipping unparseable HYB filename: %s", hyb_file.name)
            skip_count += 1
            continue
        hyb_groups[(country, table, match_key)].append(hyb_file)

    log.info("HYB groups found: %d", len(hyb_groups))
    for gk, gfiles in sorted(hyb_groups.items()):
        serials = sorted(get_serial(f.name) for f in gfiles)
        log.info("  HYB group  country=%-4s  table=%-25s  key=%s  serials=%s", gk[0], gk[1], gk[2], serials)

    # ============ Group CC2 files =================================
    cc2_groups: dict = defaultdict(list)
    for cc2_file in all_cc2_files:
        country   = get_country(cc2_file.name)
        table     = get_table(cc2_file.name)
        match_key = get_match_key(cc2_file.name)
        schema    = get_schema(cc2_file.name)
        if not all([country, table, match_key, schema]):
            log.warning("Skipping unparseable CC2 filename: %s", cc2_file.name)
            skip_count += 1
            continue
        cc2_groups[(country, table, match_key)].append(cc2_file)

    log.info("CC2 groups found: %d", len(cc2_groups))
    for gk, gfiles in sorted(cc2_groups.items()):
        serials = sorted(get_serial(f.name) for f in gfiles)
        log.info("  CC2 group  country=%-4s  table=%-25s  key=%s  serials=%s", gk[0], gk[1], gk[2], serials)

    # ===== Match HYB + CC2 group ============================================
    matched_keys  = [k for k in hyb_groups if k in cc2_groups]
    unmatched_hyb = [k for k in hyb_groups if k not in cc2_groups]
    unmatched_cc2 = [k for k in cc2_groups if k not in hyb_groups]

    log.info("Matched pairs  : %d", len(matched_keys))
    log.info("Unmatched HYB  : %d  %s", len(unmatched_hyb), [(k[0], k[1], k[2]) for k in unmatched_hyb] or "")
    log.info("Unmatched CC2  : %d  %s", len(unmatched_cc2), [(k[0], k[1], k[2]) for k in unmatched_cc2] or "")

    if not matched_keys:
        log.warning("No matched HYB+CC2 groups found — nothing to process")
        log.info("processcsv.py finished (no matched pairs)")
        return

    # Process matched pairs oldest-FROM-date first; multi-serial groups first
    sorted_group_keys = sorted(
        matched_keys,
        key=lambda k: (
            get_from_date(k[2]) or "99999999",
            -len(hyb_groups[k]),
        ),
    )

    log.info("Processing order (%d matched groups):", len(sorted_group_keys))
    for i, k in enumerate(sorted_group_keys, 1):
        hyb_s = sorted(get_serial(f.name) for f in hyb_groups[k])
        cc2_s = sorted(get_serial(f.name) for f in cc2_groups[k])
        log.info("  %2d. country=%-4s  table=%-25s  key=%s  HYB=%s  CC2=%s", i, k[0], k[1], k[2], hyb_s, cc2_s)

    pair_count = fail_count = 0

    for group_key in sorted_group_keys:
        country, table, match_key = group_key

        # Sort files within each group by serial number (ascending)
        hyb_group  = sorted(hyb_groups[group_key], key=lambda p: get_serial(p.name))
        cc2_group  = sorted(cc2_groups[group_key], key=lambda p: get_serial(p.name))
        schema_hyb = get_schema(hyb_group[0].name)
        schema_cc2 = get_schema(cc2_group[0].name)
        serials_hyb = [get_serial(p.name) for p in hyb_group]
        serials_cc2 = [get_serial(p.name) for p in cc2_group]

        log.info("Group: table=%-15s  country=%s  key=%s", table, country, match_key)
        log.info("  HYB files (%d): serials %s  schema: %s",
                 len(hyb_group), serials_hyb, schema_hyb)
        for f in hyb_group:
            log.info("    HYB serial %-3s : %s", get_serial(f.name), f.name)
        log.info("  CC2 files (%d): serials %s  schema: %s",
                 len(cc2_group), serials_cc2, schema_cc2)
        for f in cc2_group:
            log.info("    CC2 serial %-3s : %s", get_serial(f.name), f.name)

        # == [pre-1] Validate serial sequences =============================
        log.info("  [pre-1] Validating serial sequences")
        hyb_seq_ok = validate_serial_sequence(hyb_group, "HYB")
        cc2_seq_ok = validate_serial_sequence(cc2_group, "CC2")
        if not hyb_seq_ok or not cc2_seq_ok:
            log.error("  [pre-1] Serial sequence validation FAILED — skipping group")
            skip_count += 1
            continue
        log.info("  [pre-1] Serial sequences OK")

        # == [pre-2] Validate CSV field counts ============================
        log.info("  [pre-2] Validating CSV field counts (warn-only — bad rows filtered by loadcsv)")
        hyb_ok = validate_group_field_counts(hyb_group, "HYB")
        cc2_ok = validate_group_field_counts(cc2_group, "CC2")
        if not hyb_ok or not cc2_ok:
            log.warning("  [pre-2] Field-count mismatch(es) detected — "
                        "proceeding with load; loadcsv will skip bad rows")
        else:
            log.info("  [pre-2] All field counts OK — proceeding with load")

        conn_hyb = open_db_connection(db_config, schema_hyb) if db_config else None
        conn_cc2 = open_db_connection(db_config, schema_cc2) if db_config else None

        rows_before_hyb = db_row_count(conn_hyb, schema_hyb, table) if conn_hyb else -1
        if conn_hyb:
            conn_hyb.commit() # commit transaction closed
        rows_before_cc2 = db_row_count(conn_cc2, schema_cc2, table) if conn_cc2 else -1
        if conn_cc2:
            conn_cc2.commit() # commit transaction closed

        log.info("  Row counts before load  %s.%s: %d  |  %s.%s: %d", schema_hyb, table, rows_before_hyb, schema_cc2, table, rows_before_cc2)

        log.info("  [a] Loading %d HYB file(s) → %s.%s", len(hyb_group), schema_hyb, table)
        loaded_hyb_names = []
        error_in_group   = False

        for hyb_file in hyb_group:
            serial = get_serial(hyb_file.name)
            log.info("      HYB serial %d: %s", serial, hyb_file.name)
            ok = call_loadcsv(hyb_file, schema_hyb, table, country, serial)
            if not ok:
                log.error("      HYB serial %d failed — rolling back %s.%s", serial, schema_hyb, table)
                # Delete all rows inserted so far in this group for saphyb
                if conn_hyb and rows_before_hyb >= 0:
                    rollback_rows(conn_hyb, schema_hyb, table, rows_before_hyb)
                # Remove all loaded + the failed file from the tracking table
                if conn_hyb:
                    remove_from_tracking(conn_hyb, schema_hyb, loaded_hyb_names + [hyb_file.name])
                error_in_group = True
                break

            loaded_hyb_names.append(hyb_file.name)

        if error_in_group:
            if conn_hyb:
                conn_hyb.close()
            if conn_cc2:
                conn_cc2.close()
            fail_count += 1
            continue

        log.info("  All %d HYB file(s) loaded successfully", len(hyb_group))

        log.info("  [b] Loading %d CC2 file(s) → %s.%s", len(cc2_group), schema_cc2, table)
        loaded_cc2_names = []

        for cc2_file in cc2_group:
            serial = get_serial(cc2_file.name)
            log.info("      CC2 serial %d: %s", serial, cc2_file.name)
            ok = call_loadcsv(cc2_file, schema_cc2, table, country, serial)
            if not ok:
                log.error("      CC2 serial %d failed — rolling back both schemas", serial)
                # Rollback CC2 rows and tracking entries
                if conn_cc2 and rows_before_cc2 >= 0:
                    rollback_rows(conn_cc2, schema_cc2, table, rows_before_cc2)
                if conn_cc2:
                    remove_from_tracking(conn_cc2, schema_cc2,
                                         loaded_cc2_names + [cc2_file.name])
                # Also rollback HYB — comparison cannot run against partial data
                log.info("      Rolling back HYB too — partial CC2 data makes comparison invalid")
                if conn_hyb and rows_before_hyb >= 0:
                    rollback_rows(conn_hyb, schema_hyb, table, rows_before_hyb)
                if conn_hyb:
                    remove_from_tracking(conn_hyb, schema_hyb, loaded_hyb_names)
                error_in_group = True
                break

            loaded_cc2_names.append(cc2_file.name)

        if conn_hyb: conn_hyb.close()
        if conn_cc2: conn_cc2.close()

        if error_in_group:
            fail_count += 1
            continue

        log.info("      All %d CC2 file(s) loaded successfully", len(cc2_group))

        # c. Run testcmp
        sort_key_val = SORT_KEYS.get(table, "")
        ignore_fields_val = IGNORE_FIELDS.get(table, "")
        addl_data = ADDL_COLUMN_DATA.get(table, [])
        log.info("  [c] Running testcmp  table=%s  sort_key=%s  ignore_fields=%s addl_data=%s",
                 table, sort_key_val or "(none)", ignore_fields_val or "(none)", addl_data or "(none)")
        xlsx_path = call_testcmp(table, sort_key_val, ignore_fields_val, match_key, country, addl_data)
        if xlsx_path is None:
            log.error("  testcmp failed for table %s — skipping group", table)
            fail_count += 1
            continue
        log.info("  Spreadsheet: %s", xlsx_path.name)
        
        # Upload spreadsheet to GCP output bucket
        log.info("  [d] Uploading spreadsheet to GCP bucket")
        ok = upload_to_gcp(xlsx_path,country)
        if not ok:
            log.error("  GCP upload failed — remote files will NOT be renamed")
            fail_count += 1
            continue

        # Reached only when testcmp and upload both succeeded
        log.info("  [e] Renaming remote files to .processed")
        for hyb_file in hyb_group:
            rename_remote_gcp(hyb_file.name)
        for cc2_file in cc2_group:
            rename_remote_az(cc2_file.name)

        # d. Rename and move to archive
        log.info("  [d] Archiving files")
        for src in (hyb_group + cc2_group):
            processed = src.with_name(src.name + ".processed")
            src.rename(processed)
            shutil.move(str(processed), str(ARCHIVE_DIR / processed.name))
            log.info("      Archived: %s", processed.name)

        pair_count += 1
        log.info("  Group completed successfully (%d HYB + %d CC2 files)", len(hyb_group), len(cc2_group))

    # Summary ---------------------------------------------------------
    log.info("========================================================")
    log.info("Run complete")
    log.info("  groups processed : %d", pair_count)
    log.info("  groups skipped   : %d", skip_count)
    log.info("  groups failed    : %d", fail_count)
    log.info("========================================================")

if __name__ == "__main__":
    main()
