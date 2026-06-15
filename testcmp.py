#!/usr/bin/env python3

import sys
import os
import json
import re
import logging
import psycopg2
from pathlib import Path
from datetime import datetime
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter

SCHEMA_A = "saphyb"
SCHEMA_B = "sapcc2"

_logdir  = Path("/home/sbabu_smythstoys_com/project") / "logging"
_logdir.mkdir(parents=True, exist_ok=True)
_logfile = _logdir / "testcmp.log"

_fmt = logging.Formatter(
    fmt="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger("testcmp")
logger.setLevel(logging.INFO)
logger.propagate = False          # stop messages leaking to the root logger

# File handler — every run appends to testcmp.log
_fh = logging.FileHandler(str(_logfile), encoding="utf-8")
_fh.setLevel(logging.INFO)
_fh.setFormatter(_fmt)
logger.addHandler(_fh)

# Stderr handler — output is captured into processcsv.log by the subprocess call
_sh = logging.StreamHandler(sys.stderr)
_sh.setLevel(logging.INFO)
_sh.setFormatter(_fmt)
logger.addHandler(_sh)

info   = logger.info
warn   = logger.warning
err    = logger.error

# Factory functions — always return a NEW PatternFill instance per call.
# Reusing a single PatternFill object across cells corrupts openpyxl's internal
# _fills registry on save ("expected <class Fill>") in older installed versions.
def HEADER_FILL():    return PatternFill("solid", start_color="1F4E79")
HEADER_FONT    = Font(name="Arial", bold=True, color="FFFFFF", size=10)
def SUBHEADER_FILL(): return PatternFill("solid", start_color="2E75B6")
SUBHEADER_FONT = Font(name="Arial", bold=True, color="FFFFFF", size=10)
def LABEL_FILL():     return PatternFill("solid", start_color="D6E4F0")
LABEL_FONT     = Font(name="Arial", bold=True, color="1F4E79", size=10)
NORMAL_FONT    = Font(name="Arial", size=10)
def MISSING_FILL():   return PatternFill("solid", start_color="FFC7CE")   # red tint
def EXTRA_FILL():     return PatternFill("solid", start_color="C6EFCE")   # green tint
def CHANGED_FILL():   return PatternFill("solid", start_color="FFEB9C")   # yellow
def SCHEMA_A_FILL():  return PatternFill("solid", start_color="DEEBF7")
def SCHEMA_B_FILL():  return PatternFill("solid", start_color="E2EFDA")
def NORMAL_FILL():    return PatternFill("solid", start_color="FFCCE5FF")   # blue tint
THIN_BORDER    = Border(
    left=Side(style="thin"),  right=Side(style="thin"),
    top=Side(style="thin"),   bottom=Side(style="thin"),
)

def load_config() -> dict:
    """Load and return the saphyb connection config dict."""
    config_path = Path("/home/sbabu_smythstoys_com/project") / "config" / "config.json"
    info("Loading config from: %s", config_path)
    if not config_path.exists():
        err("config.json not found at: %s", config_path)
        sys.exit(1)
    try:
        with open(config_path, "r", encoding="utf-8") as f:
            config = json.load(f)
    except json.JSONDecodeError as exc:
        err("Invalid JSON in config.json: %s", exc)
        sys.exit(1)
    except Exception as exc:
        err("Cannot read config.json: %s", exc)
        sys.exit(1)
    if "saphyb" not in config:
        err("'saphyb' key missing from config.json — available keys: %s", list(config.keys()))
        sys.exit(1)
    info("Config loaded OK — host=%s  dbname=%s",
         config["saphyb"].get("host", "?"), config["saphyb"].get("dbname", "?"))
    return config["saphyb"]


def connect(cfg: dict):
    """Open and return a psycopg2 connection.  Logs success or fatal error."""
    host   = cfg.get("host", "?")
    port   = cfg.get("port", 5432)
    dbname = cfg.get("dbname", "?")
    info("Connecting to PostgreSQL  host=%s  port=%s  dbname=%s", host, port, dbname)
    try:
        conn = psycopg2.connect(
            host=host, port=port, dbname=dbname,
            user=cfg["user"], password=cfg["password"],
            connect_timeout=10,
        )
        info("DB connection established")
        return conn
    except Exception as exc:
        err("Cannot connect to DB  host=%s  dbname=%s : %s", host, dbname, exc)
        sys.exit(1)


def row_count(cur, schema: str, table: str) -> int:
    info("  Counting rows in %s.%s", schema, table)
    try:
        cur.execute(f'SELECT COUNT(*) FROM "{schema}"."{table}"')
        count = cur.fetchone()[0]
        info("  %s.%s row count: %s", schema, table, f"{count:,}")
        return count
    except Exception as exc:
        err("  row_count failed for %s.%s: %s", schema, table, exc)
        raise

def fetch_rows(cur, schema: str, table: str,
               order_cols: list = None) -> tuple:
    info("  Fetching rows from %s.%s  requested order_by=%s",
         schema, table, order_cols if order_cols else "(all columns)")
    try:
        # LIMIT 0 to cheaply retrieve column metadata
        meta_sql = f'SELECT * FROM "{schema}"."{table}" LIMIT 0'
        info("    executing meta query: %s", meta_sql)
        cur.execute(meta_sql)
        columns  = [desc[0] for desc in cur.description]
        info("    %s.%s — %d column(s): %s", schema, table, len(columns), columns)

        # Validate requested sort columns exist in this schema's table
        if order_cols:
            col_lower = [c.lower() for c in columns]
            missing_cols = []
            for oc in order_cols:
                if oc.lower() not in col_lower:
                    missing_cols.append(oc)
            
            if missing_cols:
                err("    ✗ Sort column(s) not found in %s.%s: %s", 
                    schema, table, missing_cols)
                err("    Available columns: %s", columns)
                raise ValueError(
                    f"Sort column(s) {missing_cols} do not exist in {schema}.{table}. "
                    f"Available columns: {columns}"
                )

        sort_by  = order_cols if order_cols else columns
        order_by = ", ".join(f'"{c}"' for c in sort_by)
        data_sql = f'SELECT * FROM "{schema}"."{table}" ORDER BY {order_by}'
        info("    executing data query: %s", data_sql)
        cur.execute(data_sql)
        rows = cur.fetchall()
        info("    %s.%s — fetched %s row(s)  first_pk=%s  last_pk=%s",
             schema, table, f"{len(rows):,}",
             rows[0][0] if rows else "N/A",
             rows[-1][0] if rows else "N/A")
        return columns, rows
    except psycopg2.errors.UndefinedColumn as exc:
        # PostgreSQL error - extract column name
        #import re
        match = re.search(r'column "([^"]+)" does not exist', str(exc))
        col_name = match.group(1) if match else "unknown"
        err("  ✗ Column '%s' does not exist in %s.%s", col_name, schema, table)
        err("  Available columns: %s", columns if 'columns' in locals() else "(not yet fetched)")
        raise
    except ValueError:
        # Our own validation error - already logged
        raise
    except Exception as exc:
        err("  fetch_rows failed for %s.%s: %s", schema, table, exc)
        raise

_HL_RE = re.compile(r':nlHL')

def fix_nl_hl(rows: list, columns: list) -> list:
    """Remove spurious HL suffix that appears after :nl in the product column."""
    try:
        prod_idx = [c.lower() for c in columns].index("product")
    except ValueError:
        info("    fix_nl_hl: no 'product' column — skipping")
        return rows
    info("    fix_nl_hl: applying to 'product' column (idx %d) on %s row(s)",
         prod_idx, f"{len(rows):,}")
    fixed = [tuple(_HL_RE.sub(':nl', v) if i == prod_idx and isinstance(v, str) else v
                   for i, v in enumerate(row)) for row in rows]
    changed = sum(1 for a, b in zip(rows, fixed) if a != b)
    info("    fix_nl_hl: %d row(s) changed", changed)
    return fixed


_TZ_PATTERN  = re.compile(
    r'\b(BST|CEST|CET|GMT|UTC|EST|EDT|CST|CDT|MST|MDT|PST|PDT|IST|JST|AEST|AEDT)\b')
_DATETIME_RE = re.compile(
    r'^((?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)\s+\w+\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}\s+)'
    r'(BST|GMT)'
    r'(\s+\d{4})$'
)
#_TZ_SWAP = {"BST": "GMT"}
_TZ_SWAP = {"CET": "GMT", "BST": "GMT", "CEST":"GMT"}

def fix_timezone_labels(rows: list) -> list:
    info("    fix_timezone_labels: scanning %s row(s)", f"{len(rows):,}")
    def _swap(val):
        s = str(val) if val is not None else ""
        m = _DATETIME_RE.match(s)
        if m:
            return m.group(1) + _TZ_SWAP.get(m.group(2), m.group(2)) + m.group(3)
        return val
    fixed = [tuple(_swap(v) for v in row) for row in rows]
    changed = sum(1 for a, b in zip(rows, fixed) if a != b)
    info("    fix_timezone_labels: %d row(s) changed", changed)
    return fixed

def fix_prefix_columns(rows: list, schema: str, table: str, columns: list) -> list:
    """
    For saphyb.orders: normalise deliverymode and user column values so that
    the country-prefix format matches sapcc2 (strip redundant locale token).
    """
    if schema != SCHEMA_A or table.lower() != "orders":
        info("    fix_prefix_columns: not applicable (schema=%s table=%s) — skipping",
             schema, table)
        return rows
    info("    fix_prefix_columns: applying to %s.%s  %s row(s)",
         schema, table, f"{len(rows):,}")
    col_lower  = [c.lower() for c in columns]
    target_idx = {i for i, c in enumerate(col_lower) if c in {"deliverymode", "user"}}
    try:
        site_idx = col_lower.index("site")
    except ValueError:
        warn("    fix_prefix_columns: 'site' column not found — skipping")
        return rows

    target_names = [columns[i] for i in sorted(target_idx)]
    info("    fix_prefix_columns: target columns=%s  site_idx=%d", target_names, site_idx)

    result = []
    for row in rows:
        country = str(row[site_idx]) if row[site_idx] not in (None, "null", "Null", "") else ""
        new_row = []
        for i, val in enumerate(row):
            if i in target_idx and val not in (None, "null", "Null", "") and country:
                v = str(val)
                v_before = v
                v = re.sub(rf'^{re.escape(country)}\|[a-z]{{2}}\|', f'{country}|', v)
                if not v.startswith(f"{country}|"):
                    v = f"{country}|{v}"
                new_row.append(v)
            else:
                new_row.append(val)
        result.append(tuple(new_row))

    changed_count = sum(1 for orig, fixed in zip(rows, result) if orig != fixed)
    info("    fix_prefix_columns: %d of %d row(s) modified", changed_count, len(rows))
    return result

def fix_name_whitespace(rows: list, columns: list) -> list:
    """
    Strip leading and trailing whitespace from 'name' column.
    Applies to all tables that have a 'name' column.
    """
    try:
        name_idx = [c.lower() for c in columns].index("name")
    except ValueError:
        info("    fix_name_whitespace: no 'name' column — skipping")
        return rows

    info("    fix_name_whitespace: applying to 'name' column (idx %d) on %s row(s)", name_idx, f"{len(rows):,}")

    fixed = []
    for row in rows:
        new_row = list(row)
        val = row[name_idx]
        if isinstance(val, str):
            stripped = val.strip()
            if stripped != val:
                new_row[name_idx] = stripped
        fixed.append(tuple(new_row))

    changed = sum(1 for a, b in zip(rows, fixed) if a != b)
    info("    fix_name_whitespace: %d row(s) changed", changed)
    return fixed

def normalise_all(rows: list, columns: list, schema: str, table: str) -> list:
    """
    1. Null normalization (None/"" → "null")
    2. Multivalue normalization (sort comma-separated values)
    3. fix_nl_hl (remove :nlHL in product column)
    4. fix_timezone_labels (BST→GMT)
    5. fix_colon_prefix (prepend null, remove :null in paymentdefaultaddress)
    6. fix_prefix_columns (deliverymode/user prefix for saphyb.orders)
    7. fix_name_whitespace (strip name column)
    """
    info("    normalise_all: processing %s row(s) for %s.%s", 
         f"{len(rows):,}", schema, table)
    
    # Pre-compute column indices for efficiency
    col_lower = [c.lower() for c in columns]
    
    # Index lookups
    product_idx = col_lower.index("product") if "product" in col_lower else None
    name_idx = col_lower.index("name") if "name" in col_lower else None
    acc_idx = col_lower.index("appliedcouponcode") if "appliedcouponcode" in col_lower else None 
    
    # Timezone-sensitive columns (time,modifiedtime,creationtime, estimateddeliverydate, orderupdatedatetime)
    tz_column_idx = {i for i, c in enumerate(col_lower) 
                     if c in {"time","creationtime","modifiedtime","estimateddeliverydate","orderupdatedatetime","timestamp"}}
    
    # Address columns for colon/null fixes
    colon_prefix_idx = {i for i, c in enumerate(col_lower) 
                        if c in {"paymentaddress", "deliveryaddress", 
                                "paymentdefaultaddress", "defaultpaymentaddress",
                                "defaultshipmentaddress"}}
    
    # For fix_prefix_columns (saphyb.orders only)
    prefix_target_idx = set()
    site_idx = None
    if schema == SCHEMA_A and table.lower() == "orders":
        prefix_target_idx = {i for i, c in enumerate(col_lower) if c in {"deliverymode", "user"}}
        site_idx = col_lower.index("site") if "site" in col_lower else None
    
    # Regex patterns (compiled once)
    _HL_RE = re.compile(r':nlHL')
    
    # Timezone replacements - use simple string replacement for reliability
    # This handles any occurrence of these timezone abbreviations in datetime strings
    _TZ_REPLACEMENTS = [
        (' BST ', ' GMT '),   # BST with spaces
        ('BST', 'GMT'),       # BST with spaces
        (' BST', ' GMT'),     # BST at end or before other char
        ('CET', 'GMT'),       # BST with spaces
        ('CEST', 'GMT'),       # BST with spaces
    ]
    
    # Process all rows in a single pass
    normalized = []
    changes = {
        'null': 0, 'multivalue': 0, 'nl_hl': 0, 'timezone': 0,
        'colon': 0, 'prefix': 0, 'name': 0, 'strip': 0
    }
    
    for row in rows:
        new_row = []
        country = str(row[site_idx]) if site_idx and row[site_idx] not in (None, "null", "Null", "") else ""
        
        for i, val in enumerate(row):
            original_val = val
            
            # 1. Null normalization - empty/None becomes "null"
            if val is None or val == "" or val == "[]":
                val = "null"
                if original_val != val:
                    changes['null'] += 1
            
            # Rest only applies to strings
            if isinstance(val, str):
                # 2. Strip leading/trailing spaces from ALL columns (general normalization)
                stripped = val.strip()
                if stripped != val:
                    changes['strip'] += 1
                val = stripped
                
                # 3. Multivalue normalization (sort comma-separated values)
                if "," in val and i not in colon_prefix_idx:
                    sorted_val = ",".join(sorted(t.strip() for t in val.split(",")))
                    if sorted_val != val:
                        changes['multivalue'] += 1
                    val = sorted_val
                
                # 4. fix_nl_hl (product column)
                if i == product_idx and ":nlHL" in val:
                    new_val = _HL_RE.sub(':nl', val)
                    if new_val != val:
                        changes['nl_hl'] += 1
                    val = new_val
                
                # 5. fix_timezone_labels (GMT→CET, BST→CEST) - ONLY for specific columns
                if i in tz_column_idx:
                    for old_tz, new_tz in _TZ_REPLACEMENTS:
                        if old_tz in val:
                            new_val = val.replace(old_tz, new_tz)
                            if new_val != val:
                                changes['timezone'] += 1
                            val = new_val

                # 6. fix_colon_prefix and remove "null:" (address columns)
                if i in colon_prefix_idx and isinstance(val, str):
                     original = val 
                     val = re.sub(r'\s*null:', '', val, flags=re.IGNORECASE)
                     val = re.sub(r':null\b', '', val, flags=re.IGNORECASE)
                     #val = re.sub(r':+', ':', val)
                     val = re.sub(r'^[:\s]+', '', val)
                     val = ':'.join(seg.strip() for seg in val.split(':')) 
                     #val = val.strip(': ').strip()
                     val = re.sub(r'\s*:\s*', ':', val)
                     val = re.sub(r':+', ':', val)
                     val = val.strip()
         
                # test code 
                     info("    orignial: %s row_value: %s", original, val)

                
                # test code 
                     if val != original:
                         changes['colon'] += 1
                    
                # Then, remove "null:" pattern anywhere in the string
                # This handles both "null:value" at start and "part1:null:part2" in middle
                     if "null:" in val.lower():
                        # Case-insensitive replacement of "null:" with just ":"
                        # Split and rebuild to handle multiple occurrences
                        original = val
                        # Replace "null:" (case-insensitive) with empty string
                        #import re
                        val = re.sub(r'null:', '', val, flags=re.IGNORECASE)
                        if val != original:
                            changes['colon'] += 1
                
                # 7. fix_prefix_columns (saphyb.orders only - deliverymode/user)
                if i in prefix_target_idx and val not in ("null", "Null", "") and country:
                    v_before = val
                    val = re.sub(rf'^{re.escape(country)}\|[a-z]{{2}}\|', f'{country}|', val)
                    if not val.startswith(f"{country}|"):
                        val = f"{country}|{val}"
                    if val != v_before:
                        changes['prefix'] += 1
                
                # 8. fix_name_whitespace (already handled by general strip in step 2)
                # Keeping this as no-op for backward compatibility
                if i == name_idx:
                    pass  # Already stripped in step 2
            
            new_row.append(val)
        
        normalized.append(tuple(new_row))
    
    info("    normalise_all: changes — null:%s strip:%s multivalue:%s nl_hl:%s tz:%s colon:%s prefix:%s",
         changes['null'], changes['strip'], changes['multivalue'], 
         changes['nl_hl'], changes['timezone'], changes['colon'], changes['prefix'])
    
    return normalized


    """Sort comma-separated values within each cell for stable comparison."""
    info("    normalise_multivalue: processing %s row(s)", f"{len(rows):,}")
    normalised = []
    for row in rows:
        new_row = []
        for val in row:
            if isinstance(val, str) and "," in val:
                new_row.append(",".join(sorted(t.strip() for t in val.split(","))))
            else:
                new_row.append(val)
        normalised.append(tuple(new_row))
    changed = sum(1 for a, b in zip(rows, normalised) if a != b)
    info("    normalise_multivalue: %d row(s) changed", changed)
    return normalised



def strip_tz(value) -> str:
    if value is None:
        return ""
    return _TZ_PATTERN.sub("", str(value)).strip()


def make_key(row: tuple, key_indices: list) -> tuple:
    return tuple(strip_tz(row[i]) for i in key_indices)


def compare_rows(rows_a: list, rows_b: list, key_indices: list, ignore_indices: list = None) -> tuple:
    if ignore_indices is None:
        ignore_indices = []

    info("  Comparing %s %s row(s)  vs  %s %s row(s)  key_indices=%s  ignore_indices=%s",
         SCHEMA_A, f"{len(rows_a):,}", SCHEMA_B, f"{len(rows_b):,}", key_indices, ignore_indices)

    # Safety net: strip index 0 (PK/PKID) from key_indices regardless of caller.
    # Each schema assigns its own independent identifier so PK must never be used
    # as a match key — doing so causes false positives in every result category.
    if 0 in key_indices:
        warn("  compare_rows: key_indices contained index 0 (PK/PKID) — removing it. "
             "PK is never used for row matching.")
        key_indices = [i for i in key_indices if i != 0]
        info("  compare_rows: key_indices after PK strip: %s", key_indices)

    # Build set of indices to exclude from comparison: PK (index 0) + ignore_indices
    exclude_from_comparison = {0} | set(ignore_indices)
    info("  Indices excluded from comparison: %s (PK + ignore columns)", sorted(exclude_from_comparison))

    if key_indices:
        info("  Building key dictionaries for %s and %s", SCHEMA_A, SCHEMA_B)
        dict_a = {}
        for r in rows_a:
            dict_a.setdefault(make_key(r, key_indices), []).append(r)
        dict_b = {}
        for r in rows_b:
            dict_b.setdefault(make_key(r, key_indices), []).append(r)

        keys_a = set(dict_a)
        keys_b = set(dict_b)
        common = keys_a & keys_b
        info("  Unique keys — %s: %s   %s: %s   common: %s   only_in_%s: %s   only_in_%s: %s",
             SCHEMA_A, f"{len(keys_a):,}",
             SCHEMA_B, f"{len(keys_b):,}",
             f"{len(common):,}",
             SCHEMA_A, f"{len(keys_a - keys_b):,}",
             SCHEMA_B, f"{len(keys_b - keys_a):,}")

        dup_a = {k: v for k, v in dict_a.items() if len(v) > 1}
        dup_b = {k: v for k, v in dict_b.items() if len(v) > 1}
        if dup_a:
            warn("  %s has %d duplicate sort-key group(s) — first 5: %s",
                 SCHEMA_A, len(dup_a), list(dup_a.keys())[:5])
        else:
            info("  %s: no duplicate sort keys", SCHEMA_A)
        if dup_b:
            warn("  %s has %d duplicate sort-key group(s) — first 5: %s",
                 SCHEMA_B, len(dup_b), list(dup_b.keys())[:5])
        else:
            info("  %s: no duplicate sort keys", SCHEMA_B)

        info("  Classifying missing rows (in %s only)", SCHEMA_A)
        missing = [r for k in keys_a - keys_b for r in dict_a[k]]
        info("  Classifying extra rows (in %s only)", SCHEMA_B)
        extra   = [r for k in keys_b - keys_a for r in dict_b[k]]

        info("  Scanning %s common key(s) for changed rows", f"{len(common):,}")
        changed      = []
        overflow_a   = 0   # rows added to missing due to key-count mismatch
        overflow_b   = 0   # rows added to extra due to key-count mismatch
        common_list  = list(common)  # Convert to list for progress tracking
        total_keys   = len(common_list)

        for k_idx, k in enumerate(common_list, 1):
            # Progress logging every 50,000 keys
            if k_idx % 50000 == 0:
                info("    Progress: %s / %s keys processed (%.1f%%)",
                     f"{k_idx:,}", f"{total_keys:,}", (k_idx / total_keys) * 100)

            for ra, rb in zip(dict_a[k], dict_b[k]):
                # Compare business columns only: skip index 0 (PK/PKID) and ignore_indices
                # Build tuples of non-excluded values for comparison
                ra_compare = tuple(ra[i] for i in range(len(ra)) if i not in exclude_from_comparison)
                rb_compare = tuple(rb[i] for i in range(len(rb)) if i not in exclude_from_comparison)
                if ra_compare != rb_compare:
                    changed.append((ra, rb))
            la, lb = len(dict_a[k]), len(dict_b[k])
            if la > lb:
                overflow_a += la - lb
                missing.extend(dict_a[k][lb:])
            elif lb > la:
                overflow_b += lb - la
                extra.extend(dict_b[k][la:])

        if overflow_a or overflow_b:
            warn("  Key-count mismatches: %d %s row(s) and %d %s row(s) "
                 "added to missing/extra due to unequal group sizes",
                 overflow_a, SCHEMA_A, overflow_b, SCHEMA_B)
        else:
            info("  No key-count mismatches")

        info("  Key-based compare done — missing=%s  extra=%s  changed=%s",
             f"{len(missing):,}", f"{len(extra):,}", f"{len(changed):,}")
        return missing, extra, changed

    # Fallback: no sort key — identity comparison on business columns only (skip index 0 and ignore_indices)
    info("  No sort key — using full-row identity (business-column) comparison")
    info("  Building business-column signature sets (PK + ignore columns excluded)")
    # Build identity sets using only non-excluded columns
    # so that rows with different PKs/ignored fields but identical business data are treated as equal
    sig_a = {}
    dup_sig_a = 0
    for r in rows_a:
        sig = tuple(r[i] for i in range(len(r)) if i not in exclude_from_comparison)
        if sig in sig_a:
            dup_sig_a += 1
        sig_a[sig] = r   # last-writer-wins for duplicates
    sig_b = {}
    dup_sig_b = 0
    for r in rows_b:
        sig = tuple(r[i] for i in range(len(r)) if i not in exclude_from_comparison)
        if sig in sig_b:
            dup_sig_b += 1
        sig_b[sig] = r

    if dup_sig_a:
        warn("  Fallback compare: %d duplicate business-row signature(s) in %s "
             "(different PKs, identical other columns) — only last occurrence kept",
             dup_sig_a, SCHEMA_A)
    if dup_sig_b:
        warn("  Fallback compare: %d duplicate business-row signature(s) in %s "
             "(different PKs, identical other columns) — only last occurrence kept",
             dup_sig_b, SCHEMA_B)

    sigs_a  = set(sig_a)
    sigs_b  = set(sig_b)
    info("  Unique business signatures — %s: %s   %s: %s   common: %s",
         SCHEMA_A, f"{len(sigs_a):,}", SCHEMA_B, f"{len(sigs_b):,}",
         f"{len(sigs_a & sigs_b):,}")

    only_a  = [sig_a[s] for s in sigs_a - sigs_b]
    only_b  = [sig_b[s] for s in sigs_b - sigs_a]
    limit   = min(len(only_a), len(only_b))
    changed = list(zip(only_a[:limit], only_b[:limit]))
    info("  Full-row compare done — missing=%s  extra=%s  changed=%s  "
         "(changed pairs formed by positional pairing of unmatched rows)",
         f"{len(only_a[limit:]):,}", f"{len(only_b[limit:]):,}", f"{len(changed):,}")
    return only_a[limit:], only_b[limit:], changed

def apply_header(cell, text, fill=None, font=None):
    cell.value     = text
    cell.font      = font or HEADER_FONT
    cell.fill      = fill or HEADER_FILL()
    cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    cell.border    = THIN_BORDER


def apply_normal(cell, value, fill=None):
    cell.value  = value
    cell.font   = NORMAL_FONT
    cell.border = THIN_BORDER
    if fill:
        cell.fill = fill


def auto_width(ws, min_w: int = 10, max_w: int = 50):
    for col_cells in ws.columns:
        length = max(len(str(c.value or "")) for c in col_cells)
        ws.column_dimensions[
            get_column_letter(col_cells[0].column)
        ].width = min(max(length + 2, min_w), max_w)


def _seq_cell(ws, row: int, col: int = 1):
    """Write a right-aligned sequence number."""
    c           = ws.cell(row, col)
    c.font      = NORMAL_FONT
    c.border    = THIN_BORDER
    c.alignment = Alignment(horizontal="center")
    return c

def build_summary_sheet(ws, table: str, count_a: int, count_b: int,
                        missing_n: int, extra_n: int, changed_n: int):
    info("  Building sheet: Summary")
    ws.title = "Summary"
    ws.sheet_view.showGridLines = False

    ws.merge_cells("A1:D1")
    c = ws["A1"]
    c.value     = f"Schema Comparison Report — {table}"
    c.font      = Font(name="Arial", bold=True, size=14, color="1F4E79")
    c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 30

    ws.merge_cells("A2:D2")
    c = ws["A2"]
    c.value     = f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    c.font      = Font(name="Arial", size=9, italic=True, color="595959")
    c.alignment = Alignment(horizontal="center")

    for ci, h in enumerate(["Metric", SCHEMA_A, SCHEMA_B, "Delta"], 1):
        apply_header(ws.cell(4, ci), h)

    rows = [
        ("Row Count",                                     count_a,   count_b,   count_b - count_a),
        (f"Missing Rows (in {SCHEMA_A}, not {SCHEMA_B})", missing_n, "—",       "—"),
        (f"Extra Rows (in {SCHEMA_B}, not {SCHEMA_A})",   "—",       extra_n,   "—"),
        ("Changed Rows",                                  changed_n, changed_n, 0),
    ]
    for ri, (label, va, vb, delta) in enumerate(rows, 5):
        ws.cell(ri, 1).value  = label
        ws.cell(ri, 1).font   = LABEL_FONT
        ws.cell(ri, 1).fill   = LABEL_FILL()
        ws.cell(ri, 1).border = THIN_BORDER
        for ci, val in enumerate([va, vb, delta], 2):
            c = ws.cell(ri, ci)
            apply_normal(c, val)
            c.alignment = Alignment(horizontal="center")

    ws.column_dimensions["A"].width = 46
    for col in ["B", "C", "D"]:
        ws.column_dimensions[col].width = 18
    info("  build_summary_sheet: done")

def build_rowcount_sheet(ws, table: str, count_a: int, count_b: int):
    info("  Building sheet: Row Count")
    ws.title = "Row Count"
    ws.sheet_view.showGridLines = False

    ws.merge_cells("A1:C1")
    c = ws["A1"]
    c.value     = "Row Count Comparison"
    c.font      = Font(name="Arial", bold=True, size=12, color="1F4E79")
    c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 24

    for ci, h in enumerate(["Schema", "Table", "Row Count"], 1):
        apply_header(ws.cell(3, ci), h)

    for ri, (schema, cnt) in enumerate([(SCHEMA_A, count_a), (SCHEMA_B, count_b)], 4):
        apply_normal(ws.cell(ri, 1), schema)
        apply_normal(ws.cell(ri, 2), table)
        c = ws.cell(ri, 3)
        apply_normal(c, cnt)
        c.alignment = Alignment(horizontal="center")

    apply_normal(ws.cell(6, 1), "Difference")
    ws.cell(6, 1).font = Font(name="Arial", bold=True, size=10)
    c           = ws.cell(6, 3)
    c.value     = "=C5-C4"
    c.font      = NORMAL_FONT
    c.border    = THIN_BORDER
    c.alignment = Alignment(horizontal="center")

    for col, w in [("A", 20), ("B", 25), ("C", 15)]:
        ws.column_dimensions[col].width = w
    info("  build_rowcount_sheet: done")


def build_missing_sheet(ws, columns_a: list, missing: list, addl_column_data: list=None):
    info("  Building sheet: Missing Rows (%d rows)", len(missing))
    ws.title = "Missing Rows"
    ws.sheet_view.showGridLines = False

    if not missing:
        ws["A1"].value = "No missing rows."
        return

    pk_col = columns_a[0]   # e.g. "PK"
    col_lower = [c.lower() for c in columns_a]

    addl_data = addl_column_data or []
    addl_data_idx = [(c, col_lower.index(c)) for c in addl_data if c in col_lower]

    total_cols = 2 + len(addl_data_idx) 

    ws.merge_cells(f"A1:{get_column_letter(total_cols)}1")
    c = ws["A1"]
    c.value     = (f"Missing Rows — in {SCHEMA_A} but NOT in {SCHEMA_B} "
                   f"({len(missing)} rows) — {SCHEMA_A} identifier shown")
    c.font      = Font(name="Arial", bold=True, size=12, color="9C0006")
    c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 24

    apply_header(ws.cell(3, 1), "#")
    apply_header(ws.cell(3, 2), pk_col)
    for ci, (col_name, _idx) in enumerate(addl_data_idx, 3):
        apply_header(ws.cell(3, ci), col_name)

    for ri, row in enumerate(missing, 4):
        _seq_cell(ws, ri).value = ri - 3
        c = ws.cell(ri, 2)
        apply_normal(c, row[0])   # PK value only
        c.fill = MISSING_FILL()
        for ci, (_col, idx) in enumerate(addl_data_idx, 3):
            ec = ws.cell(ri, ci)
            apply_normal(ec, row[idx] if idx < len(row) else "")
            ec.fill = MISSING_FILL()

    ws.column_dimensions["A"].width = 6
    auto_width(ws)
    info("  build_missing_sheet: done — %d row(s) written", len(missing))

def build_extra_sheet(ws, columns_b: list, extra: list, addl_column_data: list = None):
    info("  Building sheet: Extra Rows (%d rows)", len(extra))
    ws.title = "Extra Rows"
    ws.sheet_view.showGridLines = False

    if not extra:
        ws["A1"].value = "No extra rows."
        return

    pkid_col = columns_b[0]   # e.g. "PKID"
    col_lower = [c.lower() for c in columns_b]

    addl_data = addl_column_data or []
    addl_data_idx = [(c, col_lower.index(c)) for c in addl_data if c in col_lower]
    
    total_cols = 2 + len(addl_data_idx)

    ws.merge_cells(f"A1:{get_column_letter(total_cols)}1")
    c = ws["A1"]
    c.value     = (f"Extra Rows — in {SCHEMA_B} but NOT in {SCHEMA_A} "
                   f"({len(extra)} rows) — {SCHEMA_B} identifier shown")
    c.font      = Font(name="Arial", bold=True, size=12, color="375623")
    c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 24

    apply_header(ws.cell(3, 1), "#")
    apply_header(ws.cell(3, 2), pkid_col)

    for ci, (col_name, _idx) in enumerate(addl_data_idx, 3):
        apply_header(ws.cell(3, ci), col_name)

    for ri, row in enumerate(extra, 4):
        _seq_cell(ws, ri).value = ri - 3
        c = ws.cell(ri, 2)
        apply_normal(c, row[0])   # PKID value only
        c.fill = EXTRA_FILL()
        for ci, (_col, idx) in enumerate(addl_data_idx,3):
            ec = ws.cell(ri, ci)
            apply_normal(ec, row[idx] if idx < len(row) else "")
            ec.fill = EXTRA_FILL()

    ws.column_dimensions["A"].width = 6
    auto_width(ws)
    info("  build_extra_sheet: done — %d row(s) written", len(extra))

def build_changed_sheet(ws, columns_a: list, columns_b: list, changed: list, addl_column_data: list = None, ignore_cols: list =None):

    if ignore_cols is None:
        ignore_cols = []
    
    info("  Building sheet: Changed Rows (%d rows)", len(changed))
    ws.title = "Changed Rows"
    ws.sheet_view.showGridLines = False

    if not changed:
        ws["A1"].value = "No changed rows."
        return []

    info("  [CHANGED-SHEET] Starting build_changed_sheet | changed_rows=%d", len(changed))
    pk_col   = columns_a[0]   # e.g. "PK"   — saphyb identifier column name
    pkid_col = columns_b[0]   # e.g. "PKID" — sapcc2 identifier column name
    col_names = columns_a[1:] # business column names (index 1+ only)

    #ignore_cols 
    ignore_lower = {c.lower() for c in ignore_cols}
    # info("  [CHANGED-SHEET] columns to ignore: %s", [c for c, _ in ignore_lower])
    info("  [CHANGED-SHEET] Ignore columns: %s", ignore_cols)
    info("  [CHANGED-SHEET] Ignore columns (lower): %s", sorted(ignore_lower))
    
    # Additional columns (order, code, etc.)
    addl_data = addl_column_data or []
    addl_data_idx = [(c, [col.lower() for col in columns_a].index(c.lower()))
                     for c in addl_data if c.lower() in [col.lower() for col in columns_a]]
    info("  [CHANGED-SHEET] Additional columns to display: %s", [c for c, _ in addl_data_idx])
    
    # Separate rows: duplicate-only vs other changes
    col_names_lower = [c.lower() for c in col_names]
    duplicate_idx = col_names_lower.index("duplicate") if "duplicate" in col_names_lower else None
    
    filtered_changed = []
    duplicate_only_changed = []
    
    for row_a, row_b in changed:
        diff_indices = [
            i for i in range(len(col_names))
            if (i + 1) < len(row_a) and (i + 1) < len(row_b) 
            and row_a[i + 1] != row_b[i + 1]
            and col_names[i].lower() not in ignore_lower
        ]

        # check if only 'duplicate' column changed
        if duplicate_idx is not None and diff_indices == [duplicate_idx]:
            duplicate_only_changed.append((row_a, row_b))
        else:
            filtered_changed.append((row_a, row_b))
    
    info("  Split changes: %d regular, %d duplicate-only", 
         len(filtered_changed), len(duplicate_only_changed))
    
    if not filtered_changed:
        ws["A1"].value = "No changed rows (excluding duplicate-only changes)."
        info("  build_changed_sheet: all %d changes were duplicate-only", len(changed))
        return duplicate_only_changed
    
    ncols = 4 + len(addl_data_idx) # #, PK(saphyb), PK(sapcc2), Changed Columns

    #  title banner 
    ws.merge_cells(f"A1:{get_column_letter(ncols)}1")
    c = ws["A1"]
    c.value     = (f"Changed Rows ({len(filtered_changed)} rows) — "
                   f"Excludes duplicate-only changes — "
                   f"PK identifiers from both schemas shown — "
                   f"changed column names listed ")
    c.font      = Font(name="Arial", bold=True, size=12, color="7D4706")
    c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 30

    #  schema banners over the two PK columns 
    ws["B3"].value     = SCHEMA_A
    ws["B3"].fill      = SCHEMA_A_FILL()
    ws["B3"].font      = Font(name="Arial", bold=True, size=10, color="1F4E79")
    ws["B3"].alignment = Alignment(horizontal="center")

    ws["C3"].value     = SCHEMA_B
    ws["C3"].fill      = SCHEMA_B_FILL()
    ws["C3"].font      = Font(name="Arial", bold=True, size=10, color="375623")
    ws["C3"].alignment = Alignment(horizontal="center")

    # column headers 
    apply_header(ws.cell(4, 1), "#")
    apply_header(ws.cell(4, 2), pk_col,   fill=SUBHEADER_FILL(), font=SUBHEADER_FONT)
    apply_header(ws.cell(4, 3), pkid_col, fill=SUBHEADER_FILL(), font=SUBHEADER_FONT)
    apply_header(ws.cell(4, 4), "Changed Columns")

    for ci, (col_name, _) in enumerate(addl_data_idx, 5):
        apply_header(ws.cell(4, ci), col_name, fill=SUBHEADER_FILL(), font=SUBHEADER_FONT)

    # one data row per changed pair 
    info("  Writing %d changed row(s) to sheet", len(filtered_changed))
    seq = 0
    try:
        for ri, (row_a, row_b) in enumerate(filtered_changed, 5):
            #seq = ri - 4
            _seq_cell(ws, ri).value = ri - 4
            apply_normal(ws.cell(ri, 2), row_a[0], SCHEMA_A_FILL())
            apply_normal(ws.cell(ri, 3), row_b[0], SCHEMA_B_FILL())
            diff_names = [
                col_names[i]
                for i in range(len(col_names))
                if (i + 1) < len(row_a) and row_a[i + 1] != row_b[i + 1] and col_names[i].lower() not in ignore_lower
            ]
            diff_str = ", ".join(diff_names)  if diff_names else "(no visible changes)"

            c = ws.cell(ri, 4)
            apply_normal(c, diff_str, CHANGED_FILL())
            c.alignment = Alignment(wrap_text=True, vertical="top")
            #Additional columns 
            for ci, (_, idx) in enumerate(addl_data_idx, 5):
                val_a = row_a[idx] if idx < len(row_a) else ""
                val_b = row_b[idx] if idx < len(row_b) else ""
                display_val = val_a if val_a not in (None, "", "null") else val_b 
                ec = ws.cell(ri, ci)
                apply_normal(ec, display_val)
                ec.fill = CHANGED_FILL() if val_a != val_b else NORMAL_FILL()
            
            # Auto-adjust row height based on content length
            # Estimate: ~60 chars fit per line at default column width
            num_lines = max(1, len(diff_str) // 60 + 1)
            ws.row_dimensions[ri].height = max(15, num_lines * 15)

    except Exception as exc:
        import traceback
        err("  build_changed_sheet: error at row %d (sheet row %d) — "
            "pk_%s=%s  pk_%s=%s : %s",
            seq, seq + 4, SCHEMA_A, row_a[0], SCHEMA_B, row_b[0], exc)
        err("  Traceback:\n%s", traceback.format_exc())
        raise

    info("  Processing complete — %d row(s) written", len(filtered_changed))
    ws.column_dimensions["A"].width = 6
    auto_width(ws)
    info("  build_changed_sheet: done")
    return duplicate_only_changed

def build_duplicate_changes_sheet(ws, columns_a: list, columns_b: list, duplicate_only_changes: list):
    """
    Build Duplicate Column Changes sheet - rows where ONLY the 'duplicate' column changed.
    Receives pre-filtered list from build_changed_sheet.
    """
    info("  Building sheet: Duplicate Column Changes (%d rows)", len(duplicate_only_changes))
    ws.title = "Duplicate Column Changes"
    ws.sheet_view.showGridLines = False

    pk_col   = columns_a[0]
    pkid_col = columns_b[0]
    
    if not duplicate_only_changes:
        ws["A1"].value = "No rows with duplicate-column-only changes."
        info("  build_duplicate_changes_sheet: 0 duplicate-only changes")
        return
    
    ncols = 4

    ws.merge_cells(f"A1:{get_column_letter(ncols)}1")
    c = ws["A1"]
    c.value     = (f"Duplicate Column Changes ({len(duplicate_only_changes)} rows) — "
                   f"Rows where ONLY 'duplicate' column changed")
    c.font      = Font(name="Arial", bold=True, size=12, color="FF8C00")
    c.alignment = Alignment(horizontal="center", vertical="center")
    ws.row_dimensions[1].height = 24

    ws["B3"].value     = SCHEMA_A
    ws["B3"].fill      = SCHEMA_A_FILL()
    ws["B3"].font      = Font(name="Arial", bold=True, size=10, color="1F4E79")
    ws["B3"].alignment = Alignment(horizontal="center")

    ws["C3"].value     = SCHEMA_B
    ws["C3"].fill      = SCHEMA_B_FILL()
    ws["C3"].font      = Font(name="Arial", bold=True, size=10, color="375623")
    ws["C3"].alignment = Alignment(horizontal="center")

    apply_header(ws.cell(4, 1), "#")
    apply_header(ws.cell(4, 2), pk_col,   fill=SUBHEADER_FILL(), font=SUBHEADER_FONT)
    apply_header(ws.cell(4, 3), pkid_col, fill=SUBHEADER_FILL(), font=SUBHEADER_FONT)
    apply_header(ws.cell(4, 4), "Changed Columns")

    info("  Writing %d duplicate-only change(s) to sheet", len(duplicate_only_changes))
    for ri, (row_a, row_b) in enumerate(duplicate_only_changes, 5):
        _seq_cell(ws, ri).value = ri - 4
        apply_normal(ws.cell(ri, 2), row_a[0], SCHEMA_A_FILL())
        apply_normal(ws.cell(ri, 3), row_b[0], SCHEMA_B_FILL())
        c = ws.cell(ri, 4)
        apply_normal(c, "duplicate", CHANGED_FILL())
        c.alignment = Alignment(wrap_text=True, vertical="top")

    ws.column_dimensions["A"].width = 8
    auto_width(ws)
    info("  build_duplicate_changes_sheet: done — %d row(s) written", len(duplicate_only_changes))

def parse_args():
    info("parse_args: raw argv = %s", sys.argv)
    args = sys.argv[1:]
    if not args:
        err("parse_args: no table name supplied. "
            "Usage: testcmp.py <table_name> [--sort col1,col2,...]")
        sys.exit(1)

    table     = args[0]
    sort_cols = []

    if len(args) >= 3 and args[1] == "--sort":
        sort_cols = [c.strip() for c in args[2].split(",") if c.strip()]
        info("parse_args: --sort flag (positional)  raw value=%r", args[2])
    elif len(args) == 2 and args[1].startswith("--sort="):
        sort_cols = [c.strip() for c in args[1][7:].split(",") if c.strip()]
        info("parse_args: --sort= flag (inline)  raw value=%r", args[1][7:])
    elif len(args) > 1 and not args[1].startswith("--sort"):
        err("parse_args: unexpected argument %r — "
            "Usage: testcmp.py <table_name> [--sort col1,col2,...]", args[1])
        sys.exit(1)

    info("parse_args: table=%r  sort_cols=%s  (%d sort column(s))",
         table, sort_cols or "(none)", len(sort_cols))
    return table, sort_cols

def run_comparison(table: str, sort_cols: list, ignore_cols: list = None, filename_suffix: str = "", site: str = "", addl_column_data: list = None) -> Path:
    import time
    start = time.time()
    
    if ignore_cols is None:
        ignore_cols = []

    info("=" * 60)
    info("run_comparison START  table=%s  sort_cols=%s  ignore_cols=%s  suffix=%s country=%s addl_cols=%s",
         table, sort_cols or "(none)", ignore_cols or "(none)", filename_suffix or "(none)", site or "(none)", addl_column_data or "(none)")

    cfg  = load_config()
    conn = connect(cfg)
    cur  = conn.cursor()
    try:
        # Row counts 
        info("── Step 1: Row counts")
        count_a = row_count(cur, SCHEMA_A, table)
        count_b = row_count(cur, SCHEMA_B, table)
        info("Row counts — %s: %s   %s: %s   delta: %+d",
             SCHEMA_A, f"{count_a:,}", SCHEMA_B, f"{count_b:,}", count_b - count_a)

        # Fetch rows 
        info("── Step 2: Fetching rows from both schemas")
        columns_a, rows_a = fetch_rows(cur, SCHEMA_A, table, sort_cols or None)
        columns_b, rows_b = fetch_rows(cur, SCHEMA_B, table, sort_cols or None)
        info("Columns %s (%d): %s", SCHEMA_A, len(columns_a), columns_a)
        info("Columns %s (%d): %s", SCHEMA_B, len(columns_b), columns_b)

        # Unified data normalisation (all fixes in single pass for memory efficiency)
        info("── Step 3: Data normalisation (unified pass)")
        info("  Normalising %s.%s (%s rows)", SCHEMA_A, table, f"{len(rows_a):,}")
        rows_a = normalise_all(rows_a, columns_a, SCHEMA_A, table)
        info("  Normalising %s.%s (%s rows)", SCHEMA_B, table, f"{len(rows_b):,}")
        rows_b = normalise_all(rows_b, columns_b, SCHEMA_B, table)
        info("Data normalisation complete")

        # Resolve sort key indices
        info("── Step 4: Resolving sort key indices")
        key_indices = []
        if sort_cols:
            info("  %d sort column(s) requested: %s", len(sort_cols), sort_cols)
            col_lower_a = [c.lower() for c in columns_a]
            col_lower_b = [c.lower() for c in columns_b]
            for sc in sort_cols:
                sc_l = sc.lower()

                # Resolve index in saphyb
                if sc_l not in col_lower_a:
                    err("  Sort column %r not found in %s.%s — available: %s",
                        sc, SCHEMA_A, table, columns_a)
                    sys.exit(1)
                idx = col_lower_a.index(sc_l)
                if idx == 0:
                    warn("  Sort column %r resolves to index 0 (the PK/PKID column) "
                         "in %s — SKIPPED.  PK is never used for row matching.",
                         sc, SCHEMA_A)
                    continue
                key_indices.append(idx)
                info("  Sort column %r → %s column index %d (maps to %r)",
                     sc, SCHEMA_A, idx, columns_a[idx])

                # Cross-check: warn if the same column name is absent in sapcc2
                if sc_l not in col_lower_b:
                    warn("  Sort column %r found in %s but NOT in %s — "
                         "key matching may produce unexpected results",
                         sc, SCHEMA_A, SCHEMA_B)
                else:
                    b_idx = col_lower_b.index(sc_l)
                    info("  Sort column %r also found in %s at index %d (maps to %r)",
                         sc, SCHEMA_B, b_idx, columns_b[b_idx])

            info("  Final key_indices: %s  (column names: %s)",
                 key_indices, [columns_a[i] for i in key_indices])
        else:
            info("  No sort key supplied — full-row identity comparison will be used")
            info("  NOTE: PK column (index 0) will still be excluded from comparisons")

        # Resolve ignore column indices
        ignore_indices = []
        if ignore_cols:
            info("  Resolving ignore columns: %s", ignore_cols)
            for ic in ignore_cols:
                ic_l = ic.lower()
                try:
                    idx = col_lower_a.index(ic_l)
                    ignore_indices.append(idx)
                    info("  Ignore column %r → %s column index %d (maps to %r)",
                         ic, SCHEMA_A, idx, columns_a[idx])
                except ValueError:
                    warn("  Ignore column %r not found in %s — skipping", ic, SCHEMA_A)
            info("  Final ignore_indices: %s  (column names: %s)",
                 ignore_indices, [columns_a[i] for i in ignore_indices])
        else:
            info("  No ignore columns specified")

        # Compare 
        info("── Step 5: Comparing rows")
        missing, extra, changed = compare_rows(rows_a, rows_b, key_indices, ignore_indices)

        if key_indices:
            info("  Sorting missing rows (%s) by key columns %s",
                 f"{len(missing):,}", [columns_a[i] for i in key_indices])
            missing.sort(key=lambda r: tuple(strip_tz(r[i]) for i in key_indices))
            info("  Sorting extra rows (%s) by key columns", f"{len(extra):,}")
            extra.sort(  key=lambda r: tuple(strip_tz(r[i]) for i in key_indices))
            info("  Sort complete")
        else:
            info("  No sort key — missing/extra left in fetch order")

        info("Comparison results — missing: %s   extra: %s   changed: %s",
             f"{len(missing):,}", f"{len(extra):,}", f"{len(changed):,}")
        if not missing and not extra and not changed:
            info("  *** TABLES ARE IDENTICAL (all business columns match) ***")

        # Build Excel workbook 
        info("── Step 6: Building Excel workbook")
        if filename_suffix:
        #   output_file = f"prod_{table}_{filename_suffix}-{datetime.now().strftime('%Y%m%d%H%M%S')}.xlsx"
            output_file = f"qa_{site}_{table}_{filename_suffix}-{datetime.now().strftime('%Y%m%d%H%M%S')}.xlsx"
        else:
        #   output_file = f"prod_{table}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx"
            output_file = f"qa_{site}_{table}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx"
        output_path = Path("/home/sbabu_smythstoys_com/project") / "output" / output_file
        info("Output dir: %s", output_path.parent)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        info("Output file: %s", output_file)

        wb = Workbook()
        wb.remove(wb.active)   # remove default blank sheet
        info("Workbook initialised — building sheets")

        # Build sheets - Changed Rows returns duplicate-only changes for separate sheet
        duplicate_only_changes = []
        
        sheet_builders = [
            ("Summary",      lambda: build_summary_sheet( wb.create_sheet(), table, count_a, count_b, len(missing), len(extra), len(changed))),
            ("Row Count",    lambda: build_rowcount_sheet( wb.create_sheet(), table, count_a, count_b)),
            ("Missing Rows", lambda: build_missing_sheet( wb.create_sheet(), columns_a, missing, addl_column_data)),
            ("Extra Rows",   lambda: build_extra_sheet( wb.create_sheet(), columns_b, extra, addl_column_data)),
        ]
            
        for sheet_name, builder_fn in sheet_builders:
            info("  Building sheet: %r", sheet_name)
            try:
                builder_fn()
                info("  Sheet %r complete", sheet_name)
            except Exception as exc: 
                err("  FAILED building sheet %r: %s", sheet_name, exc)
                import traceback
                err("  Traceback:\n%s", traceback.format_exc())
                raise


        # Build Changed Rows sheet and capture duplicate-only changes
        info("  Building sheet: 'Changed Rows'")
        try:
            duplicate_only_changes = build_changed_sheet(
                wb.create_sheet(), columns_a, columns_b, changed, addl_column_data, ignore_cols)
            info("  Sheet 'Changed Rows' complete")
        except Exception as exc:
            err("  FAILED building sheet 'Changed Rows': %s", exc)
            import traceback
            err("  Traceback:\n%s", traceback.format_exc())
            raise
        
        # Build Duplicate Column Changes sheet with filtered list
        info("  Building sheet: 'Duplicate Column Changes'")
        try:
            build_duplicate_changes_sheet(
                wb.create_sheet(), columns_a, columns_b, duplicate_only_changes)
            info("  Sheet 'Duplicate Column Changes' complete")
        except Exception as exc:
            err("  FAILED building sheet 'Duplicate Column Changes': %s", exc)
            import traceback
            err("  Traceback:\n%s", traceback.format_exc())
            raise

        info("── Step 7: Saving workbook")
        try:
            wb.save(str(output_path))
            info("Report saved → %s  (%.1f MB)",
                 output_path, output_path.stat().st_size / 1_048_576)
        except Exception as exc:
            err("Failed to save workbook to %s: %s", output_path, exc)
            raise

        elapsed = time.time() - start
        info("run_comparison DONE — table=%s  elapsed=%.1fs  report=%s",
             table, elapsed, output_path.name)
        info("=" * 60)
        return output_path

    except Exception as exc:
        import traceback
        err("run_comparison FAILED for table=%s: %s", table, exc)
        err("Full traceback:\n%s", traceback.format_exc())
        err("=" * 60)
        raise
    finally:
        info("Closing DB cursor and connection")
        try:
            cur.close()
        except Exception as exc:
            warn("Error closing cursor: %s", exc)
        try:
            conn.close()
            info("DB connection closed")
        except Exception as exc:
            warn("Error closing connection: %s", exc)



def main():
    """
    CLI wrapper: parse sys.argv then delegate to run_comparison().
    Called when testcmp.py is run directly on the command line.
    processcsv.py calls run_comparison() directly — not this function.
    """
    table, sort_cols = parse_args()
    info("main: table=%s  sort_cols=%s", table, sort_cols or "(none)")
    try:
        output_path = run_comparison(table, sort_cols)
        info("main: report written to %s", output_path)
    except (ValueError, psycopg2.errors.UndefinedColumn) as exc:
        # Clean error for user - already logged in detail
        err("=" * 60)
        err("COMPARISON FAILED")
        err("Table: %s", table)
        err("Reason: %s", str(exc).split('\n')[0])  # First line only
        err("=" * 60)
        err("Please check the error messages above and correct the --sort columns.")
        sys.exit(1)
    except SystemExit:
        raise
    except Exception as exc:
        err("=" * 60)
        err("UNEXPECTED ERROR: %s", exc)
        err("=" * 60)
        sys.exit(1)


if __name__ == "__main__":
    main()
