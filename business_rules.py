"""
Business Rules Validation Engine
Validates the 5 incoming MART files (SALES, INVENTORY, RETURNS, PAYMENTS,
CUSTOMER) after file_validation.py has passed them and moved them into
validation_success_folder.

Reads from validation_success_folder only — files that failed the first
stage never reach here. Incoming files carry natural/business IDs only
(customer_id, product_id, store_id). Surrogate keys are generated
downstream in the CDC/SCD2 stage.

DIM_PRODUCTS and DIM_STORES are loaded as read-only reference tables for
FK and active-status lookups.
"""

import os
import io
import re
import json
import csv as _csv
import pandas as pd
import psycopg2
from datetime import datetime

# ---------------------------------------------------------------------------
# Load config — shared with file_validation.py as single source of truth
# ---------------------------------------------------------------------------
_CONFIG_PATH = os.environ.get(
    "VALIDATION_CONFIG_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "validation_config.json")
)
with open(_CONFIG_PATH, "r", encoding="utf-8") as _f:
    _CFG = json.load(_f)

# Resolve relative folder paths against this script's own directory, so
# the pipeline stores everything inside the project folder rather than
# relying on an absolute, machine-specific path in the config file.
_BASE_DIR = os.path.dirname(os.path.abspath(__file__))

def _resolve_folder(path):
    return path if os.path.isabs(path) else os.path.join(_BASE_DIR, path)

DATA_PATH   = _resolve_folder(_CFG["validation_success_folder"])
OUTPUT_PATH = _CFG.get("br_success_folder",  os.path.join(DATA_PATH, "_br_passing"))
FAILED_PATH = _CFG.get("br_failed_folder",   os.path.join(DATA_PATH, "_br_failing"))

# Warehouse schema + connection info. SCHEMA is used to qualify every
# warehouse lookup query issued by the _augment_* helpers below (so they
# work regardless of the connecting role's search_path). db_config is only
# consumed by _get_cursor() in __main__, for standalone runs of this file —
# when this module is imported and driven by pipeline.py, pipeline.py opens
# its own connection and passes the cursor into run_all_rules() directly.
SCHEMA  = _CFG.get("schema", "insightlens")
_DB_CFG = _CFG.get("db_config")

os.makedirs(OUTPUT_PATH, exist_ok=True)
os.makedirs(FAILED_PATH, exist_ok=True)

# Maps internal table keys to their MART filename keyword
TABLE_TO_KEYWORD = {
    "FACT_SALES":     "SALES",
    "FACT_INVENTORY": "INVENTORY",
    "FACT_RETURNS":   "RETURNS",
    "FACT_PAYMENTS":  "PAYMENTS",
    "DIM_CUSTOMERS":  "CUSTOMER",
}
_KEYWORD_TO_TABLE = {v: k for k, v in TABLE_TO_KEYWORD.items()}

# Column definitions pulled from config — same source as file_validation.py
EXPECTED_COLUMNS = {
    table: list(_CFG["required_headers"][keyword])
    for table, keyword in TABLE_TO_KEYWORD.items()
}

# Filename pattern: MART_<TYPE>_<STORE>_<DATE>.csv
_FILE_TYPES_REGEX = "|".join(_KEYWORD_TO_TABLE.keys())
FILENAME_PATTERN = re.compile(
    rf"^MART_(?P<file_type>{_FILE_TYPES_REGEX})_(?P<store_id>S\d{{3}})_(?P<file_date>\d{{8}})\.csv$",
    re.IGNORECASE
)

# Reference tables — loaded for lookups only, never validated or routed
_REFERENCE_FILES = {
    "DIM_PRODUCTS": "dim_product.csv",
    "DIM_STORES":   "dim_store.csv",
}

# ETL file metadata — maps source filename to file_id for error tracing
_FILE_INFO_FILE = "etl_file_info.csv"

# ID and phone columns forced to string to avoid pandas dropping leading
# zeros or converting integers to floats (e.g. 201 becoming 201.0)
FORCE_STR_COLS = {
    "FACT_SALES":     {"transaction_id": str, "customer_id": str, "product_id": str, "store_id": str},
    "FACT_INVENTORY": {"product_id": str, "store_id": str},
    "FACT_RETURNS":   {"transaction_id": str, "customer_id": str, "product_id": str},
    "FACT_PAYMENTS":  {"transaction_id": str, "customer_id": str, "store_id": str},
    "DIM_CUSTOMERS":  {"customer_id": str, "mobile": str},
    "DIM_PRODUCTS":   {"product_id": str},
    "DIM_STORES":     {"store_id": str},
}

errors: list[dict] = []
malformed_records: dict[str, list[dict]] = {}   # {table: [{"file", "fields", "expected", "found"}, ...]}
malformed_row_indices: dict[str, set] = {}
FILE_ID_MAP: dict = {}  # {filename: file_id} — populated during load
_numeric_format_flagged: set = set()


# ---------------------------------------------------------------------------
# Warehouse connection helper — used only for standalone runs of this file
# (python Business_Rules_Engine.py). When driven by pipeline.py, pipeline.py
# opens its own connection and passes the cursor into run_all_rules(cur=...)
# directly; this function is never called in that path.
# ---------------------------------------------------------------------------
def _get_cursor():
    """Opens a warehouse connection using db_config from the validation
    config (validation_config.json / the pipeline-generated bridge file).
    Returns (conn, cur), or (None, None) if no db_config is present or the
    connection fails — callers should treat that as "run in-batch only",
    not as a fatal error."""
    if not _DB_CFG:
        print("  [warning] No db_config found in validation config — "
              "running in-batch only (no warehouse augmentation).")
        return None, None
    try:
        conn = psycopg2.connect(
            host=_DB_CFG["host"],
            port=_DB_CFG["port"],
            dbname=_DB_CFG.get("dbname", _DB_CFG.get("database")),
            user=_DB_CFG["user"],
            password=_DB_CFG.get("password", ""),
        )
        cur = conn.cursor()
        cur.execute(f"SET search_path TO {SCHEMA}")
        return conn, cur
    except Exception as e:
        print(f"  [warning] Could not connect to warehouse, falling back to "
              f"in-batch-only validation: {e}")
        return None, None


# ---------------------------------------------------------------------------
# Error collector — all rule functions funnel violations through here
# ---------------------------------------------------------------------------
def record_error(rule_id: str, table: str, column: str,
                 row_id, value, message: str, row_index=None):
    errors.append({
        "rule_id":   rule_id,
        "table":     table,
        "column":    column,
        "row_id":    str(row_id),
        "value":     str(value),
        "message":   message,
        "row_index": row_index,
    })

# ---------------------------------------------------------------------------
def check_column_count(filepath: str, table: str):
    malformed_indices = set()
    sanitized_rows = []
    with open(filepath, "r", encoding="utf-8-sig", newline="") as f:
        reader = _csv.reader(f)
        try:
            header = next(reader)
        except StopIteration:
            return malformed_indices, io.StringIO("")
        expected_count = len(header)
        for logical_idx, fields in enumerate(reader):
            if len(fields) != expected_count:
                record_error(
                    "BR-22", table, "ROW_STRUCTURE",
                    f"row_index={logical_idx}", ",".join(fields),
                    f"This row has the wrong number of fields - expected {expected_count}, "
                    f"found {len(fields)}. The file may be corrupted or have a misplaced comma",
                    row_index=logical_idx
                )
                malformed_indices.add(logical_idx)
                if len(fields) > expected_count:
                    # Merge the overflow back into the last column so the
                    # row has exactly `expected_count` fields again.
                    fields = fields[:expected_count - 1] + \
                             [",".join(fields[expected_count - 1:])]
                # Too-few-fields rows fall through unchanged — pandas pads
                # them with NaN itself, which already worked correctly.
            sanitized_rows.append(fields)

    buffer = io.StringIO()
    writer = _csv.writer(buffer)
    writer.writerow(header)
    writer.writerows(sanitized_rows)
    buffer.seek(0)
    return malformed_indices, buffer


def _normalise_columns(df: pd.DataFrame) -> pd.DataFrame:
    # Lowercase and strip all column names so header casing never matters
    df.columns = [c.strip().lower() for c in df.columns]
    return df


def _to_natural_key_str(v):
    # Converts a natural key value to a clean string, stripping the
    # synthetic '.0' suffix that pandas adds when an int column has NaNs
    if pd.isna(v):
        return v
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v).strip()


def _apply_force_str(df: pd.DataFrame, table_key: str) -> pd.DataFrame:
    for col in FORCE_STR_COLS.get(table_key, {}):
        if col in df.columns:
            df[col] = df[col].apply(_to_natural_key_str)
    return df


def _force_str_dtype_map(header: list, table_key: str) -> dict:
    """Builds a {actual_column_name: str} dtype map for pd.read_csv, matching
    a file's real header (any casing) against the lowercase FORCE_STR_COLS
    keys for this table.

    This MUST be applied at read time, via pd.read_csv(..., dtype=...) — not
    after the fact. Once pandas has already inferred a column as int64 or
    float64 during the read (e.g. "0042" -> 42, or a NaN-bearing int column
    -> 201.0), the leading zero or original string form is gone for good;
    no later .astype(str) or .apply() call can recover it. _apply_force_str()
    is kept as a secondary safety net below (it still fixes the
    NaN-forces-float-adds-".0" case for columns NOT covered here), but it
    cannot undo this class of loss on its own.
    """
    force_cols = FORCE_STR_COLS.get(table_key, {})
    return {col: str for col in header if col.strip().lower() in force_cols}


def _canonical(df: pd.DataFrame, key: str) -> pd.DataFrame:
    """Returns df reduced to one row per `key` value (first occurrence kept).

    Used to sanitize the LOOKUP/master side of a merge-based check before
    that merge happens. Without this, a duplicate key on the lookup side
    (itself a BR-02 violation, or just two rows that happen to share a key)
    fans the merge out, and a perfectly valid child row ends up compared
    against every duplicate — including the non-canonical one — producing
    false positives that have nothing to do with the child row itself.

    Only call this on tables where the lookup side is *meant* to have at
    most one row per key (e.g. FACT_SALES.transaction_id, DIM_STORES.store_id).
    Do NOT call this on a table where multiple rows per key are legitimate
    (e.g. FACT_PAYMENTS.transaction_id for split payments) — deduping that
    side would silently hide real child-side mismatches on every row after
    the first.
    """
    if key not in df.columns:
        return df
    return df.drop_duplicates(subset=[key], keep="first")

# ---------------------------------------------------------------------------
# Warehouse-backed cross-table checks — lets BR rules validate child rows
# (RETURNS, PAYMENTS) against a parent (SALES) even when that parent
# arrived in an earlier, separate batch and is sitting in the warehouse,
# not in this run's in-memory `dfs`. cur defaults to None so this module
# still runs standalone (plain `python Business_Rules_Engine.py`) with
# unchanged, in-batch-only behavior when no DB connection is supplied.
# ---------------------------------------------------------------------------
def _fetch_warehouse_keys(cur, table: str, column: str) -> set:
    """Live set of natural-key values already present in a warehouse table.
    Returns an empty set on any failure (missing cur, bad query, etc.) so a
    DB hiccup degrades to in-batch-only checking instead of crashing the
    whole BR run."""
    if cur is None:
        return set()
    try:
        cur.execute(f"SELECT DISTINCT {column} FROM {SCHEMA}.{table}")
        return {str(r[0]).strip() for r in cur.fetchall() if r[0] is not None}
    except Exception as e:
        print(f"  [warning] Warehouse key lookup failed for {table}.{column}: {e}")
        return set()


def _augment_with_warehouse(cur, in_batch_df: pd.DataFrame, needed_keys: set,
                            warehouse_from: str, key_select: str, key_col: str,
                            value_selects: list, value_cols: list) -> pd.DataFrame:
    """
    Returns in_batch_df UNIONED with warehouse rows for any key in
    needed_keys that ISN'T already present in in_batch_df[key_col].

    warehouse_from   : FROM clause, e.g. "fact_sales fs JOIN dim_date dd
                        ON fs.date_key = dd.date_key" (can be a plain
                        table name with no join). Table names here are
                        NOT schema-qualified by the caller — this function
                        qualifies them via the connection's search_path
                        (set to SCHEMA in _get_cursor() / by pipeline.py),
                        not by string-prefixing, so callers can keep using
                        bare table names.
    key_select       : qualified SELECT expr for the join key,
                        e.g. "fs.transaction_id".
    key_col          : the BR-stage column name to populate/compare on
                        (e.g. "transaction_id") — used for the WHERE filter
                        and as the output column name.
    value_selects    : qualified SELECT exprs for the value columns,
                        e.g. ["dd.full_date", "fs.quantity", "fs.net_amount"].
    value_cols       : the BR-stage column names these map onto, in the
                        same order, e.g. ["transaction_date_time",
                        "quantity", "total_amount"].

    cur=None or no missing keys -> returns in_batch_df unchanged.
    """
    if cur is None or not needed_keys:
        return in_batch_df

    already_have = set(in_batch_df[key_col].astype(str).str.strip()) \
        if key_col in in_batch_df.columns else set()
    missing = {k for k in needed_keys if k not in already_have}
    if not missing:
        return in_batch_df

    select_cols = [key_select] + value_selects
    out_cols    = [key_col] + value_cols
    cols_sql    = ", ".join(select_cols)

    try:
        cur.execute(
            f"SELECT {cols_sql} FROM {warehouse_from} WHERE {key_select}::text = ANY(%s)",
            (list(missing),)
        )
        rows = cur.fetchall()
    except Exception as e:
        print(f"  [warning] Warehouse augment failed for {warehouse_from}: {e}")
        return in_batch_df

    if not rows:
        return in_batch_df

    wh_df = pd.DataFrame(rows, columns=out_cols)
    wh_df[key_col] = wh_df[key_col].astype(str).str.strip()
    return pd.concat([in_batch_df, wh_df], ignore_index=True)

def _augment_dim_with_warehouse(cur, in_batch_df: pd.DataFrame, warehouse_table: str,
                                natural_key: str, extra_cols: list = None) -> pd.DataFrame:
    """
    Unions the in-batch dim reference DataFrame (loaded from dim_*.csv) with
    LIVE natural keys from the warehouse dim table, so check_foreign_key
    also catches a customer/product/store that exists in the warehouse but
    wasn't included in this run's CSV export (e.g. stale or partial/delta
    export). Pulls the FULL natural-key set every time (not just "needed"
    keys, unlike _augment_with_warehouse) since dim tables are small and
    check_foreign_key needs the complete valid-set upfront.

    extra_cols lets check_active_status reuse this same unioned set instead
    of a second query (e.g. extra_cols=["store_status", "is_active"]).

    cur=None -> returns in_batch_df unchanged (standalone mode untouched).
    On overlap, the in-batch row wins (keep="first") — this run's own CSV
    export is treated as authoritative for any key it contains; the
    warehouse only fills in keys the CSV is missing entirely.
    """
    if cur is None:
        return in_batch_df

    cols = [natural_key] + (extra_cols or [])
    try:
        cur.execute(f"SELECT {', '.join(cols)} FROM {SCHEMA}.{warehouse_table} "
                    f"WHERE is_active = TRUE AND effective_to = DATE '9999-12-31'")
        rows = cur.fetchall()
    except Exception as e:
        print(f"  [warning] Warehouse dim augment failed for {warehouse_table}: {e}")
        return in_batch_df

    if not rows:
        return in_batch_df

    wh_df = pd.DataFrame(rows, columns=cols)
    wh_df[natural_key] = wh_df[natural_key].astype(str).str.strip()

    if in_batch_df.empty:
        return wh_df

    combined = pd.concat([in_batch_df, wh_df], ignore_index=True)
    return combined.drop_duplicates(subset=[natural_key], keep="first")
# ---------------------------------------------------------------------------
# Step 1 — Load incoming MART files and reference tables
# ---------------------------------------------------------------------------
def load_tables(cur=None):
    dfs = {}

    # Group all matching CSV files by their table type
    grouped: dict[str, list[str]] = {}
    for fname in sorted(os.listdir(DATA_PATH)):
        if not fname.lower().endswith(".csv"):
            continue
        match = FILENAME_PATTERN.match(fname.upper())
        if not match:
            continue
        table_key = _KEYWORD_TO_TABLE.get(match.group("file_type").upper())
        if table_key:
            grouped.setdefault(table_key, []).append(fname)
            print(f"  [detected] {fname} -> {table_key}")

    # Concatenate all files of the same type into one dataframe
    for table_key, filenames in grouped.items():
        frames     = []
        cum_offset = 0
        malformed  = set()

        for fname in sorted(filenames):
            full_path = os.path.join(DATA_PATH, fname)
            bad, sanitized_buffer = check_column_count(full_path, table_key)
            malformed |= {i + cum_offset for i in bad}

            # Peek the buffer's real header so FORCE_STR_COLS dtypes can be
            # passed into read_csv itself (see _force_str_dtype_map). This
            # MUST happen before the read — by the time _apply_force_str
            # ran (below), leading zeros / int-cast IDs were already lost.
            header_line = sanitized_buffer.readline()
            sanitized_buffer.seek(0)
            header = next(_csv.reader(io.StringIO(header_line)))
            dtype_map = _force_str_dtype_map(header, table_key)

            # Read from the sanitized buffer (BOM already stripped, and any
            # too-many-fields row already repaired) instead of the raw file
            # directly — this is what stops the ParserError crash.
            part = pd.read_csv(sanitized_buffer, dtype=dtype_map)
            part = _normalise_columns(part)
            part = _apply_force_str(part, table_key)  # secondary safety net
            part["_source_file"] = fname  # tracked internally for file_id lookup
            frames.append(part)
            cum_offset += len(part)

        dfs[table_key] = pd.concat(frames, ignore_index=True)
        malformed_row_indices[table_key] = malformed
        print(f"Loaded {table_key}: {len(dfs[table_key])} rows from {len(filenames)} file(s)")

    # Create empty frames for any table type with no files in this batch
    for table_key in TABLE_TO_KEYWORD:
        if table_key not in dfs:
            print(f"  [warning] No incoming files found for {table_key}")
            dfs[table_key] = pd.DataFrame(columns=EXPECTED_COLUMNS.get(table_key, []))
            malformed_row_indices[table_key] = set()

    # Load reference tables — missing files are skipped, not fatal
    for table_key, fname in _REFERENCE_FILES.items():
        full_path = os.path.join(DATA_PATH, fname)
        if not os.path.exists(full_path):
            print(f"  [warning] Reference file missing, skipping: {fname}")
            dfs[table_key] = pd.DataFrame()
            continue

        # Same fix as above: peek the header and pass dtype=str at read time
        # for FORCE_STR_COLS columns, instead of fixing it up after the fact.
        with open(full_path, "r", encoding="utf-8-sig", newline="") as _hf:
            ref_header = next(_csv.reader(_hf))
        dtype_map = _force_str_dtype_map(ref_header, table_key)

        part = pd.read_csv(full_path, encoding="utf-8-sig", dtype=dtype_map)
        part = _normalise_columns(part)
        part = _apply_force_str(part, table_key)  # secondary safety net
        dfs[table_key] = part
        print(f"Loaded {table_key} (reference): {len(dfs[table_key])} rows")

    global FILE_ID_MAP
    FILE_ID_MAP = _load_file_id_map(cur=cur)
    return dfs


def _load_file_id_map(cur=None) -> dict:
    """Builds a {filename: file_id} lookup.

    When a warehouse cursor is available (normal pipeline / standalone run
    with db_config present), queries the etl_file_info table directly so
    no CSV export is needed.  Falls back to etl_file_info.csv in the
    validation_success_folder for fully offline / test runs where the
    warehouse isn't reachable.
    """
    # ── Primary: live warehouse query ────────────────────────────────────
    if cur is not None:
        try:
            cur.execute(
                f"SELECT file_name, file_id FROM {SCHEMA}.etl_file_info"
            )
            rows = cur.fetchall()
            if rows:
                result = {str(r[0]).strip(): r[1] for r in rows if r[0]}
                print(f"  [warehouse] etl_file_info: loaded {len(result)} "
                      f"file_id mappings from warehouse")
                return result
            print("  [warning] etl_file_info table is empty in warehouse — "
                  "falling back to CSV")
        except Exception as e:
            print(f"  [warning] Warehouse etl_file_info query failed: {e} — "
                  f"falling back to CSV")

    # ── Fallback: CSV in validation_success_folder ────────────────────────
    full_path = os.path.join(DATA_PATH, _FILE_INFO_FILE)
    if not os.path.exists(full_path):
        print(f"  [warning] {_FILE_INFO_FILE} missing and no warehouse — "
              f"file_id will be blank on error rows")
        return {}
    info = pd.read_csv(full_path, encoding="utf-8-sig")
    info = _normalise_columns(info)
    if "file_name" not in info.columns or "file_id" not in info.columns:
        print(f"  [warning] {_FILE_INFO_FILE} missing file_name/file_id columns")
        return {}
    info = info.dropna(subset=["file_name"])
    return dict(zip(info["file_name"], info["file_id"]))


# ---------------------------------------------------------------------------
# Step 2 — Business rule helper functions
# ---------------------------------------------------------------------------

def check_not_null(df, table, column, id_col):
    mask = df[column].isna() | (df[column].astype(str).str.strip() == "")
    for _, row in df[mask].iterrows():
        record_error("BR-01", table, column, row[id_col], row[column],
                     f"'{column}' is required but was left blank", row_index=row.name)


def check_unique(df, table, column, id_col, scope_col=None):
    """Flags every row that shares a duplicated value in `column`.

    A duplicated value means the data itself is ambiguous — there's no
    principled way to know which occurrence (if any) is the "real" one,
    so ALL rows sharing that value are flagged (keep=False), not just
    the occurrences after the first. Previously this used keep="first",
    which spared exactly one row per duplicate group regardless of
    whether that row was actually any more trustworthy than the rest —
    if 10 rows shared the same key, 9 failed and 1 was silently counted
    as passing. See bug_br02_canonical_first_row.txt for the original
    report (all-duplicate batches showing an unexpected 1 pass / 9 fail
    split instead of the expected 0 pass / 10 fail).

    scope_col=None (default): duplicate-checks across the ENTIRE batch —
    correct for insert-only tables (FACT_SALES.transaction_id, etc.), where
    every incoming file represents distinct events and a repeated key
    anywhere in the batch is always a data error.

    scope_col="some_col": duplicate-checks WITHIN each scope_col group only
    (e.g. per source file). Needed for SCD2 dimensions like DIM_CUSTOMERS,
    where the same natural key legitimately recurs across different files/
    batches — that's the whole point of change tracking, not a duplicate.
    Only a repeat within the SAME file is a genuine data-entry error there.
    See bug_br02_scd2_conflict.txt.
    """
    if scope_col and scope_col in df.columns:
        dupes = df[df.duplicated(subset=[scope_col, column], keep=False) & df[column].notna()]
    else:
        dupes = df[df.duplicated(subset=[column], keep=False) & df[column].notna()]
    for _, row in dupes.iterrows():
        record_error("BR-02", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' is duplicated - every row sharing this value is being flagged",
                     row_index=row.name)


def check_valid_date(df, table, column, id_col):
    # Pre-parse the entire column; only rows that could not be parsed are flagged
    # FIX: source timestamps are DD-MM-YYYY. Without dayfirst=True, pandas
    # defaults to MM-DD-YYYY — a day <= 12 is silently misread as
    # month/day-swapped, and a day > 12 (which can't be a month) is wrongly
    # flagged as an invalid date instead of being parsed correctly.
    parsed = pd.to_datetime(df[column], errors="coerce", dayfirst=True)
    bad_mask = df[column].notna() & parsed.isna()
    for _, row in df[bad_mask].iterrows():
        record_error("BR-03", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' isn't a valid date/timestamp", row_index=row.name)


def check_no_future_date(df, table, column, id_col):
    parsed = pd.to_datetime(df[column], errors="coerce", dayfirst=True)
    mask   = parsed.notna() & (parsed > pd.Timestamp.now())
    for _, row in df[mask].iterrows():
        record_error("BR-04", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' is a future date, which isn't allowed", row_index=row.name)


def check_foreign_key(df, table, column, master_df, master_column, id_col):
    # Skips gracefully if the reference table wasn't loaded
    if master_df.empty or master_column not in master_df.columns:
        return
    left_raw  = df[column].astype(str).str.strip()
    right_set = set(master_df[master_column].astype(str).str.strip())
    mask = df[column].notna() & (left_raw != "") & ~left_raw.isin(right_set)
    for _, row in df[mask].iterrows():
        record_error("BR-06", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' doesn't match any known {master_column}", row_index=row.name)


def check_active_status(df, table, column, master_df, master_key,
                        status_cols, id_col):
    """Flags rows that reference a master entity where any of the given
    status columns are explicitly false. A null status is treated as
    unknown and skipped — only an explicit false/0/no value is inactive.

    Callers should pass an already-deduped master_df (see _canonical) when
    master_key is meant to be unique, so a duplicate master row can't fan
    out the merge below."""
    if master_df.empty or master_key not in master_df.columns:
        return

    left = df[[id_col, column]].copy()
    left["_orig_index"] = left.index

    keep_cols = [master_key] + [c for c in status_cols if c in master_df.columns]
    merged = left.merge(master_df[keep_cols], left_on=column,
                        right_on=master_key, how="left")

    def _is_false(val):
        if pd.isna(val):
            return False  # null status = unknown, not inactive
        if isinstance(val, bool):
            return not val
        return str(val).strip().lower() in ("false", "f", "0", "no")

    inactive_mask = pd.Series(False, index=merged.index)
    for c in status_cols:
        if c in merged.columns:
            inactive_mask = inactive_mask | merged[c].apply(_is_false)

    mask = merged[column].notna() & inactive_mask
    for _, row in merged[mask].iterrows():
        record_error("BR-07", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' refers to a store/entity that is marked inactive",
                     row_index=int(row["_orig_index"]))


def check_allowed_values(df, table, column, allowed, id_col):
    def _norm(s):
        return re.sub(r"[\s_\-]+", "", str(s).strip().upper())
    allowed_norm = {_norm(v) for v in allowed}
    normalized = df[column].astype(str).map(_norm)
    mask = df[column].notna() & ~normalized.isin(allowed_norm)
    for _, row in df[mask].iterrows():
        record_error("BR-08", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' isn't one of the accepted options {allowed}", row_index=row.name)


def check_numeric_format(df, table, column, id_col):
    """Flags values that are present but cannot be parsed as numeric at all.
    """
    num     = pd.to_numeric(df[column], errors="coerce")
    present = df[column].notna() & (df[column].astype(str).str.strip() != "")
    bad     = present & num.isna()
    for _, row in df[bad].iterrows():
        key = (table, column, row.name)
        if key in _numeric_format_flagged:
            continue
        _numeric_format_flagged.add(key)
        record_error("BR-23", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' should be a number, but isn't numeric", row_index=row.name)


def check_gte_zero(df, table, column, id_col):
    check_numeric_format(df, table, column, id_col)
    num  = pd.to_numeric(df[column], errors="coerce")
    mask = num.notna() & (num < 0)
    for _, row in df[mask].iterrows():
        record_error("BR-09", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' can't be negative", row_index=row.name)


def check_gt_zero(df, table, column, id_col):
    check_numeric_format(df, table, column, id_col)
    num  = pd.to_numeric(df[column], errors="coerce")
    mask = num.notna() & (num <= 0)
    for _, row in df[mask].iterrows():
        record_error("BR-10", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' must be greater than zero", row_index=row.name)


def check_is_integer(df, table, column, id_col):
    check_numeric_format(df, table, column, id_col)
    num  = pd.to_numeric(df[column], errors="coerce")
    mask = num.notna() & (num % 1 != 0)
    for _, row in df[mask].iterrows():
        record_error("BR-11", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' has to be a whole number (no decimals)", row_index=row.name)


def check_value_lte_ref(df, table, column, ref_column, id_col):
    # Checks that column does not exceed another column in the same row
    col_num = pd.to_numeric(df[column],     errors="coerce")
    ref_num = pd.to_numeric(df[ref_column], errors="coerce")
    mask    = col_num.notna() & ref_num.notna() & (col_num > ref_num)
    for _, row in df[mask].iterrows():
        record_error("BR-12", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' is higher than the allowed '{ref_column}' of {row[ref_column]}",
                     row_index=row.name)


def check_value_lte_derived(df, table, column, derived_series, formula_label, id_col):
    # Checks that column does not exceed a computed series (e.g. qty * price)
    val  = pd.to_numeric(df[column], errors="coerce")
    mask = val.notna() & derived_series.notna() & (val > derived_series)
    for idx, row in df[mask].iterrows():
        record_error("BR-12", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' is higher than the calculated {formula_label} of {derived_series.loc[idx]:.2f}",
                     row_index=idx)


def check_derived_value(df, table, column, derived_series, formula_label,
                        id_col, tolerance=0.01):
    # Verifies a stored value matches its expected formula within tolerance
    stored = pd.to_numeric(df[column], errors="coerce")
    diff   = (stored - derived_series).abs()
    mask   = stored.notna() & derived_series.notna() & (diff > tolerance)
    for idx, row in df[mask].iterrows():
        record_error("BR-13", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' doesn't match the expected calculation - {formula_label} should be {derived_series.loc[idx]:.2f}",
                     row_index=idx)


def check_cross_compare(df, table, column, linked_df, linked_col, join_key,
                        id_col, op, message, numeric=True,
                        exclude_indices=None):
    """Compares a column in df against a column in linked_df after joining
    on join_key. op='lte' checks column <= linked_col, op='gte' checks >=.
    exclude_indices can be used to skip rows already flagged for a primary
    error, preventing misleading cascade violations.

    Callers should pass an already-deduped linked_df (see _canonical) when
    join_key is meant to be unique on that side, so a duplicate parent row
    can't fan out the merge and get a valid child row compared against the
    non-canonical duplicate."""
    if linked_df.empty or join_key not in linked_df.columns \
            or linked_col not in linked_df.columns:
        return

    working_df = df if exclude_indices is None \
        else df[~df.index.isin(exclude_indices)]

    work   = working_df.reset_index().rename(columns={"index": "_orig_idx"})
    merged = work.merge(linked_df[[join_key, linked_col]], on=join_key, how="left")

    if numeric:
        left  = pd.to_numeric(merged[column],     errors="coerce")
        right = pd.to_numeric(merged[linked_col], errors="coerce")
    else:
        left  = pd.to_datetime(merged[column],     errors="coerce", dayfirst=True)
        right = pd.to_datetime(merged[linked_col], errors="coerce", dayfirst=True)
        # BUG FIX (BR-05 same-day return false failure): return_date is
        # date-only (parses to midnight) while transaction_date_time is a
        # full timestamp. Comparing them directly meant a same-day return
        # (midnight) almost always evaluated as "before" the sale (any
        # time after 00:00:00), failing BR-05 for same-day returns that
        # are legitimately valid. Normalize both sides to date-only
        # granularity before comparing so only a return genuinely dated
        # on an earlier calendar day still fails.
        left  = left.dt.normalize()
        right = right.dt.normalize()

    if op == "lte":
        mask, rule = (left.notna() & right.notna() & (left > right)), "BR-12"
    else:  # gte
        mask, rule = (left.notna() & right.notna() & (left < right)), "BR-05"

    for _, row in merged[mask].iterrows():
        record_error(rule, table, column, row[id_col], row[column],
                     message.format(linked_val=row[linked_col], column=column, value=row[column]),
                     row_index=int(row["_orig_idx"]))


def check_cross_record_equal(df, table, column, linked_df, linked_col,
                             join_key_self, join_key_linked, id_col, tolerance=0.01):
    """Groups df by join_key_self, sums column, and compares to linked_df
    value (e.g. sum of split-payment amounts for a transaction vs the
    sale's total_amount).

    Callers should pass an already-deduped linked_df (see _canonical) when
    join_key_linked is meant to be unique on that side — otherwise a
    duplicate parent row fans out the merge and the single grouped-sum row
    ends up compared against several different target values at once."""
    if linked_df.empty or join_key_linked not in linked_df.columns:
        return
    work = df.copy()
    work[column] = pd.to_numeric(work[column], errors="coerce")
    grouped = work.groupby(join_key_self, as_index=False)[column].sum()
    merged = grouped.merge(linked_df[[join_key_linked, linked_col]],
                           left_on=join_key_self, right_on=join_key_linked, how="left")
    group_sum  = pd.to_numeric(merged[column],     errors="coerce")
    linked_num = pd.to_numeric(merged[linked_col], errors="coerce")
    mismatch_mask = group_sum.notna() & linked_num.notna() & \
                    ((group_sum - linked_num).abs() > tolerance)
    mismatched_keys = set(merged.loc[mismatch_mask, join_key_self])
    sum_by_key      = dict(zip(merged[join_key_self], group_sum))
    expected_by_key = dict(zip(merged[join_key_self], linked_num))
    affected = df[df[join_key_self].isin(mismatched_keys)]
    for _, row in affected.iterrows():
        key = row[join_key_self]
        record_error("BR-14", table, column, row[id_col], row[column],
                     f"Total '{column}' for {join_key_self}={key} adds up to {sum_by_key.get(key)}, "
                     f"but {linked_col} is {expected_by_key.get(key)} - they should match",
                     row_index=row.name)


def check_cross_field_equal(df, table, col_a, linked_df, col_b, join_key, id_col):
    """Verifies that col_a in df matches col_b in linked_df for every shared
    join_key value. Used to ensure the payment method recorded in SALES matches
    what is recorded in PAYMENTS for the same transaction.

    NOTE: linked_df is intentionally NOT deduped here. PAYMENTS legitimately
    has multiple rows per transaction_id for split payments, so every split
    row's payment_method must still be checked against SALES.payment_mode —
    deduping would silently stop checking all but the first split row."""
    if linked_df.empty or join_key not in linked_df.columns \
            or col_b not in linked_df.columns:
        return

    work   = df.reset_index().rename(columns={"index": "_orig_idx"})
    merged = work.merge(linked_df[[join_key, col_b]], on=join_key, how="inner")

    left  = merged[col_a].astype(str).str.strip().str.upper()
    right = merged[col_b].astype(str).str.strip().str.upper()
    mask  = merged[col_a].notna() & merged[col_b].notna() & (left != right)

    for _, row in merged[mask].iterrows():
        record_error(
            "BR-21", table, col_a, row[id_col], row[col_a],
            f"'{col_a}' value '{row[col_a]}' doesn't match PAYMENTS.'{col_b}' value "
            f"'{row[col_b]}' for {join_key}={row[join_key]}",
            row_index=int(row["_orig_idx"])
        )


def check_email_format(df, table, column, id_col):
    _EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
    non_null = df[df[column].notna()].copy()
    bad_mask = ~non_null[column].astype(str).str.strip().apply(
        lambda v: bool(_EMAIL_RE.match(v)))
    for _, row in non_null[bad_mask].iterrows():
        record_error("BR-15", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' doesn't look like a valid email address", row_index=row.name)


def check_numeric_only(df, table, column, id_col):
    col_as_str = df[column].astype(str).str.strip()
    mask = df[column].notna() & ~col_as_str.str.match(r"^\d+$")
    for _, row in df[mask].iterrows():
        record_error("BR-16", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' should contain digits only", row_index=row.name)


def check_length_range(df, table, column, min_len, max_len, id_col):
    lengths = df[column].astype(str).str.strip().str.len()
    mask    = df[column].notna() & ((lengths < min_len) | (lengths > max_len))
    for _, row in df[mask].iterrows():
        record_error("BR-17", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' must be between {min_len} and {max_len} characters long",
                     row_index=row.name)


def check_max_length(df, table, column, max_length, id_col):
    lengths = df[column].astype(str).str.strip().str.len()
    mask    = df[column].notna() & (lengths > max_length)
    for _, row in df[mask].iterrows():
        record_error("BR-18", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' is too long - max allowed is {max_length} characters", row_index=row.name)


def check_required_when_in(df, table, column, condition_column,
                           trigger_values, id_col):
    """column must not be null when condition_column is one of trigger_values.
    Example: payment_provider is required when payment_method is CARD or UPI."""
    trigger_upper = {v.upper() for v in trigger_values}
    is_null  = df[column].isna() | (df[column].astype(str).str.strip() == "")
    cond_met = df[condition_column].astype(str).str.upper().str.strip() \
                                   .isin(trigger_upper)
    mask = is_null & cond_met
    for _, row in df[mask].iterrows():
        record_error(
            "BR-20", table, column, row[id_col], row[column],
            f"'{column}' is required when {condition_column} is '{row[condition_column]}', but it's missing",
            row_index=row.name
        )


def check_required_when_null(df, table, column, condition_column,
                             trigger_values, id_col):
    """column must be empty when condition_column is one of trigger_values.
    Inverse of check_required_when_in.
    Example: payment_provider must be empty when payment_method is CASH."""
    trigger_upper = {v.upper() for v in trigger_values}
    has_value = df[column].notna() & (df[column].astype(str).str.strip() != "")
    cond_met  = df[condition_column].astype(str).str.upper().str.strip() \
                                    .isin(trigger_upper)
    mask = has_value & cond_met
    for _, row in df[mask].iterrows():
        record_error(
            "BR-19", table, column, row[id_col], row[column],
            f"'{column}' value '{row[column]}' should be blank when {condition_column} is '{row[condition_column]}'",
            row_index=row.name
        )


def check_is_boolean(df, table, column, id_col):
    valid_bool = {"true", "false", "1", "0", "t", "f", "yes", "no"}
    mask = df[column].notna() & \
           ~df[column].astype(str).str.strip().str.lower().isin(valid_bool)
    for _, row in df[mask].iterrows():
        record_error("BR-08", table, column, row[id_col], row[column],
                     f"'{column}' value '{row[column]}' should be Yes/No (true/false), but isn't", row_index=row.name)


# ---------------------------------------------------------------------------
# Step 3 — Apply all rules across the 5 incoming tables
# ---------------------------------------------------------------------------
def run_all_rules(dfs: dict, cur=None):
    sales = dfs["FACT_SALES"]
    inv   = dfs["FACT_INVENTORY"]
    ret   = dfs["FACT_RETURNS"]
    pay   = dfs["FACT_PAYMENTS"]
    cust  = dfs["DIM_CUSTOMERS"]
    prod  = dfs.get("DIM_PRODUCTS", pd.DataFrame())
    store = dfs.get("DIM_STORES",   pd.DataFrame())

    sales_by_txn = _canonical(sales, "transaction_id")
    store_by_id  = _canonical(store, "store_id")
     # ── Augment dim reference tables with live warehouse data ──────────
    # Catches a customer/product/store that's in the warehouse but missing
    # from this run's dim_*.csv export (stale or partial export).
    cust_augmented  = _augment_dim_with_warehouse(cur, cust,  "dim_customer", "customer_id")
    prod_augmented  = _augment_dim_with_warehouse(cur, prod,  "dim_product",  "product_id")
    store_augmented = _augment_dim_with_warehouse(
        cur, store_by_id, "dim_store", "store_id",
        extra_cols=["store_status", "is_active"],
    )

    # ── SALES ────────────────────────────────────────────────────────────
    for col in ["transaction_id", "customer_id", "product_id", "store_id",
                "transaction_date_time"]:
        check_not_null(sales, "FACT_SALES", col, "transaction_id")
    check_not_null(sales, "FACT_SALES", "file_id", "transaction_id")
    check_is_integer(sales, "FACT_SALES", "file_id", "transaction_id")

    # NOTE: file_id is NOT validated against etl_file_info here. The CSV's
    # file_id is whatever the source system stamped on it; etl_file_info.file_id
    # is a warehouse-side BIGSERIAL assigned at load time based on insertion
    # order. They are two unrelated ID spaces — there is no transformation
    # that makes them comparable, so no such check belongs here. The warehouse
    # file_id used for fact_sales.file_id is resolved separately via
    # _source_file -> FILE_ID_MAP (see get_file_id_for_row), not read from
    # this column.
    check_unique(sales, "FACT_SALES", "transaction_id", "transaction_id", scope_col=None)

    check_foreign_key(sales, "FACT_SALES", "customer_id", cust_augmented,  "customer_id", "transaction_id")
    check_foreign_key(sales, "FACT_SALES", "product_id",  prod_augmented,  "product_id",  "transaction_id")
    check_foreign_key(sales, "FACT_SALES", "store_id",    store_augmented, "store_id",    "transaction_id")
    check_active_status(sales, "FACT_SALES", "store_id", store_augmented, "store_id",
                        ["store_status", "is_active"], "transaction_id")

    check_allowed_values(sales, "FACT_SALES", "payment_mode",
                         ["CASH", "CARD", "UPI","WALLET","NET BANKING"], "transaction_id")

    check_gt_zero(sales,  "FACT_SALES", "quantity",        "transaction_id")
    check_gte_zero(sales, "FACT_SALES", "unit_price",      "transaction_id")
    check_gte_zero(sales, "FACT_SALES", "discount_amount", "transaction_id")
    check_gte_zero(sales, "FACT_SALES", "gross_amount",    "transaction_id")
    check_gte_zero(sales, "FACT_SALES", "total_amount",    "transaction_id")

    qty_valid = pd.to_numeric(sales["quantity"], errors="coerce") > 0
    sales_valid_qty = sales[qty_valid]

    derived_gross = (pd.to_numeric(sales_valid_qty["quantity"],   errors="coerce") *
                     pd.to_numeric(sales_valid_qty["unit_price"], errors="coerce"))
    check_derived_value(sales_valid_qty, "FACT_SALES", "gross_amount", derived_gross,
                        "quantity * unit_price", "transaction_id")
    check_value_lte_derived(sales_valid_qty, "FACT_SALES", "discount_amount", derived_gross,
                            "unit_price * quantity", "transaction_id")

    # NOTE: discount_amount is a PERCENTAGE (0-100), not a flat currency
    # deduction -- confirmed against source data (values like 5, 10, 15, 20,
    # 36...; gross_amount * (1 - discount_amount/100) matches total_amount
    # on 100% of rows, whereas a flat subtraction only matched the 50% of
    # rows where discount_amount happened to be 0).
    derived_net = (pd.to_numeric(sales_valid_qty["gross_amount"],    errors="coerce") *
                   (1 - pd.to_numeric(sales_valid_qty["discount_amount"], errors="coerce") / 100))
    check_derived_value(sales_valid_qty, "FACT_SALES", "total_amount", derived_net,
                        "gross_amount * (1 - discount_amount / 100)", "transaction_id")

    check_valid_date(sales,     "FACT_SALES", "transaction_date_time", "transaction_id")
    check_no_future_date(sales, "FACT_SALES", "transaction_date_time", "transaction_id")

    # ── Augment SALES with warehouse data for any transaction_id that
    # RETURNS or PAYMENTS in this batch reference but that isn't in this
    # batch's own sales file (i.e. the sale arrived in an earlier batch).
    #
    # BUG FIX (returns-reference-invalid-sale): this must be built from only
    # the sales rows that actually PASSED the checks directly above — not
    # the raw incoming batch. A sales row that fails its own validation
    # (e.g. an invalid date) never reaches the warehouse in Stage 3; letting
    # RETURNS/PAYMENTS treat it as a legitimate FK target here just defers
    # that same failure silently into Stage 3, where it's dropped with only
    # a log warning instead of a visible Stage 2 rejection. See
    # Bugs_in_BR.txt Bug 4 — concrete case: RET000139 -> TXN000373, where
    # TXN000373 had an invalid date and was rejected, but the return was
    # still marked "valid" because this check looked at "does the
    # transaction_id exist somewhere in the file" rather than "did it pass".
    _sales_failed_idx = (
        {e["row_index"] for e in errors
         if e["table"] == "FACT_SALES" and e.get("row_index") is not None}
        | malformed_row_indices.get("FACT_SALES", set())
    )
    sales_by_txn_valid = sales_by_txn[~sales_by_txn.index.isin(_sales_failed_idx)]

    # NOTE for fact_sales.quantity in the exact conflict scenario below the
    # RETURNS/PAYMENTS FK check against sales_augmented has no interior
    # dependency: sales_qty_bad_txns (used for the return-quantity
    # cross-check) is computed off the FULL in-batch sales again below —
    # unaffected by this change.
    needed_txn_ids = (
        set(ret["transaction_id"].dropna().astype(str).str.strip())
        | set(pay["transaction_id"].dropna().astype(str).str.strip())
    )
    # key_select uses source_transaction_id (the natural key stored in the
    # warehouse) not transaction_id (which is a DB-generated BIGSERIAL
    # surrogate). Filtering surrogate integers against natural-key strings
    # always returns zero rows even with the ::text cast.
    # Aliased back to "transaction_id" so all downstream code is unchanged.
    sales_augmented = _augment_with_warehouse(
        cur, sales_by_txn_valid, needed_txn_ids,
        warehouse_from=f"{SCHEMA}.fact_sales fs JOIN {SCHEMA}.dim_date dd ON fs.date_key = dd.date_key",
        key_select="fs.source_transaction_id", key_col="transaction_id",
        value_selects=["dd.full_date", "fs.quantity", "fs.net_amount"],
        value_cols=["transaction_date_time", "quantity", "total_amount"],
    )

    # ── PAYMENTS-vs-SALES field equality — augment payments with warehouse
    # dim_payment rows for any transaction_id present in this batch's sales
    # but missing from this batch's payments file (payment arrived earlier).
    needed_pay_txn_ids = set(sales["transaction_id"].dropna().astype(str).str.strip())
    # dim_payment.transaction_id is a BIGINT FK to fact_sales.transaction_id
    # (the surrogate) — no direct natural key on dim_payment. Must join
    # through fact_sales to filter by source_transaction_id.
    pay_augmented = _augment_with_warehouse(
        cur, pay, needed_pay_txn_ids,
        warehouse_from=(
            f"{SCHEMA}.dim_payment dp "
            f"JOIN {SCHEMA}.fact_sales fs ON dp.transaction_id = fs.transaction_id"
        ),
        key_select="fs.source_transaction_id", key_col="transaction_id",
        value_selects=["dp.payment_method"], value_cols=["payment_method"],
    )
    check_cross_field_equal(sales, "FACT_SALES", "payment_mode",
                            pay_augmented, "payment_method", "transaction_id", "transaction_id")

    # BUG FIX (BR-21-runs-after-exclusion-snapshot): BR-21 above is the one
    # FACT_SALES check that runs AFTER the _sales_failed_idx snapshot/
    # sales_augmented build a few lines up (it needs pay_augmented, which is
    # itself only buildable once `sales` is available). A sale that fails
    # ONLY BR-21 was therefore still sitting in sales_augmented as a
    # "valid" parent when RETURNS/PAYMENTS run their FK checks against it,
    # letting a payment/return on that sale pass Stage 2 with no FK
    # violation, then get silently dropped in Stage 3 when the sale never
    # lands in fact_sales — the identical failure pattern the original fix
    # targeted, just entered through BR-21 instead of a null/date/FK error.
    # Concrete case: TXN000014 fails only BR-21 (payment_mode mismatch);
    # PAY000046 references it and got zero FK errors before this fix.
    #
    # Recompute the failed-index set now that BR-21 has run, and drop any
    # newly-failed transaction_id back out of sales_augmented before
    # RETURNS/PAYMENTS consume it below.
    _sales_failed_idx_post_br21 = (
        {e["row_index"] for e in errors
         if e["table"] == "FACT_SALES" and e.get("row_index") is not None}
        | malformed_row_indices.get("FACT_SALES", set())
    )
    _newly_failed_idx = _sales_failed_idx_post_br21 - _sales_failed_idx
    if _newly_failed_idx:
        _newly_failed_txn_ids = set(
            sales.loc[sales.index.isin(_newly_failed_idx), "transaction_id"]
            .astype(str).str.strip()
        )
        sales_augmented = sales_augmented[
            ~sales_augmented["transaction_id"].astype(str).str.strip()
              .isin(_newly_failed_txn_ids)
        ].reset_index(drop=True)

    # ── INVENTORY ────────────────────────────────────────────────────────
    for col in ["inventory_id", "product_id", "store_id", "date"]:
        check_not_null(inv, "FACT_INVENTORY", col, "inventory_id")

    check_unique(inv, "FACT_INVENTORY", "inventory_id", "inventory_id", scope_col=None)

    check_foreign_key(inv, "FACT_INVENTORY", "product_id", prod_augmented,  "product_id", "inventory_id")
    check_foreign_key(inv, "FACT_INVENTORY", "store_id",   store_augmented, "store_id",   "inventory_id")
    check_active_status(inv, "FACT_INVENTORY", "store_id", store_augmented, "store_id",
                        ["store_status", "is_active"], "inventory_id")

    check_allowed_values(inv, "FACT_INVENTORY", "inventory_status",
                         ["IN_STOCK", "LOW_STOCK", "OUT_OF_STOCK", "OVERSTOCK"], "inventory_id")

    for col in ["stock_capacity", "reorder_level", "available_stock"]:
        check_gte_zero(inv,   "FACT_INVENTORY", col, "inventory_id")
        check_is_integer(inv, "FACT_INVENTORY", col, "inventory_id")

    check_value_lte_ref(inv, "FACT_INVENTORY", "available_stock",
                        "stock_capacity", "inventory_id")

    check_valid_date(inv,     "FACT_INVENTORY", "date", "inventory_id")
    check_no_future_date(inv, "FACT_INVENTORY", "date", "inventory_id")

    # ── RETURNS ──────────────────────────────────────────────────────────
    for col in ["return_id", "transaction_id", "customer_id", "product_id", "return_date"]:
        check_not_null(ret, "FACT_RETURNS", col, "return_id")

    check_unique(ret, "FACT_RETURNS", "return_id", "return_id", scope_col=None)

    # FK now checks sales_augmented (batch + warehouse), not bare sales —
    # a return whose sale arrived in a previous batch now resolves correctly.
    check_foreign_key(ret, "FACT_RETURNS", "transaction_id", sales_augmented,
                      "transaction_id", "return_id")
    check_foreign_key(ret, "FACT_RETURNS", "customer_id", cust_augmented, "customer_id", "return_id")
    check_foreign_key(ret, "FACT_RETURNS", "product_id",  prod_augmented, "product_id",  "return_id")

    check_not_null(ret, "FACT_RETURNS", "reason", "return_id")
    check_max_length(ret, "FACT_RETURNS", "reason", 100, "return_id")

    check_allowed_values(ret, "FACT_RETURNS", "return_status",
                         ["PENDING", "APPROVED", "REJECTED", "COMPLETED"], "return_id")

    check_gt_zero(ret,    "FACT_RETURNS", "return_qty",    "return_id")
    check_is_integer(ret, "FACT_RETURNS", "return_qty",    "return_id")
    check_gte_zero(ret,   "FACT_RETURNS", "return_amount", "return_id")

    check_valid_date(ret,     "FACT_RETURNS", "return_date", "return_id")
    check_no_future_date(ret, "FACT_RETURNS", "return_date", "return_id")

    # sales_qty_bad_txns / ret_linked_to_bad_qty still computed off the
    # in-batch `sales` only — a warehouse sale's quantity was already
    # validated when IT was processed in its own batch, so there's no
    # "bad quantity" risk to re-check for warehouse-sourced sales here.
    sales_qty_bad_txns = set(
        sales.loc[pd.to_numeric(sales["quantity"], errors="coerce") <= 0,
                  "transaction_id"].astype(str)
    )
    ret_linked_to_bad_qty = set(
        ret.index[ret["transaction_id"].astype(str).isin(sales_qty_bad_txns)]
    )

    # All three cross-checks now use sales_augmented — zero skipping when
    # the parent sale is warehouse-only.
    check_cross_compare(ret, "FACT_RETURNS", "return_date",
                        sales_augmented, "transaction_date_time",
                        "transaction_id", "return_id", op="gte",
                        message="'{column}' value '{value}' is earlier than the original sale date ({linked_val})",
                        numeric=False)
    check_cross_compare(ret, "FACT_RETURNS", "return_qty",
                        sales_augmented, "quantity",
                        "transaction_id", "return_id", op="lte",
                        message="'{column}' value '{value}' exceeds the originally purchased quantity ({linked_val})",
                        exclude_indices=ret_linked_to_bad_qty)
    check_cross_compare(ret, "FACT_RETURNS", "return_amount",
                        sales_augmented, "total_amount",
                        "transaction_id", "return_id", op="lte",
                        message="'{column}' value '{value}' exceeds the original sale amount ({linked_val})")

    # ── PAYMENTS ─────────────────────────────────────────────────────────
    for col in ["payment_id", "transaction_id", "store_id", "customer_id"]:
        check_not_null(pay, "FACT_PAYMENTS", col, "payment_id")

    check_unique(pay, "FACT_PAYMENTS", "payment_id", "payment_id", scope_col=None)

    check_foreign_key(pay, "FACT_PAYMENTS", "transaction_id", sales_augmented,
                      "transaction_id", "payment_id")
    check_foreign_key(pay, "FACT_PAYMENTS", "store_id",    store_augmented, "store_id",    "payment_id")
    check_foreign_key(pay, "FACT_PAYMENTS", "customer_id", cust_augmented,  "customer_id", "payment_id")
    check_active_status(pay, "FACT_PAYMENTS", "store_id", store_augmented, "store_id",
                        ["store_status", "is_active"], "payment_id")

    check_allowed_values(pay, "FACT_PAYMENTS", "payment_method",
                         ["CASH", "CARD", "UPI","WALLET","NET BANKING"], "payment_id")
    check_required_when_in(pay, "FACT_PAYMENTS", "payment_provider",
                           "payment_method", ["CARD", "UPI"], "payment_id")
    check_required_when_null(pay, "FACT_PAYMENTS", "payment_provider",
                             "payment_method", ["CASH"], "payment_id")

    check_allowed_values(pay, "FACT_PAYMENTS", "payment_status",
                         ["SUCCESS", "FAILED", "PENDING", "REFUNDED"], "payment_id")
    check_gte_zero(pay, "FACT_PAYMENTS", "amount", "payment_id")

    check_cross_compare(pay, "FACT_PAYMENTS", "amount",
                        sales_augmented, "total_amount",
                        "transaction_id", "payment_id", op="lte",
                        message="'{column}' value '{value}' exceeds the sale total_amount ({linked_val})")

    # BUG FIX (BR-14 over-strict split-payment sum): only payments that
    # actually succeeded represent money collected against the sale. Retried
    # card declines, refunds, etc. are real rows in the PAYMENTS file but
    # must not be added into the total — summing every attempt regardless of
    # status (e.g. FAILED ₹500 + FAILED ₹500 + SUCCESS ₹500 = ₹1500) produces
    # a false mismatch against the ₹500 sale total on every transaction that
    # had a retry. See Bugs_in_BR.txt Bug 3.
    pay_successful = pay[pay["payment_status"].astype(str).str.strip().str.upper() == "SUCCESS"]
    check_cross_record_equal(pay_successful, "FACT_PAYMENTS", "amount",
                             sales_augmented, "total_amount",
                             "transaction_id", "transaction_id", "payment_id")

    # ── CUSTOMERS ────────────────────────────────────────────────────────
    for col in ["customer_id", "customer_name", "city", "segment",
                "gender", "mobile", "email", "join_date"]:
        check_not_null(cust, "DIM_CUSTOMERS", col, "customer_id")

    check_unique(cust, "DIM_CUSTOMERS", "customer_id", "customer_id", scope_col="_source_file")

    check_allowed_values(cust, "DIM_CUSTOMERS", "segment",
                         ["RETAIL", "WHOLESALE", "ONLINE"], "customer_id")
    check_allowed_values(cust, "DIM_CUSTOMERS", "gender",
                         ["M", "F", "OTHER"], "customer_id")

    check_numeric_only(cust,  "DIM_CUSTOMERS", "mobile", "customer_id")
    check_length_range(cust,  "DIM_CUSTOMERS", "mobile", 10, 15, "customer_id")
    check_email_format(cust,  "DIM_CUSTOMERS", "email", "customer_id")
    check_max_length(cust,    "DIM_CUSTOMERS", "customer_name", 100, "customer_id")

    check_valid_date(cust,     "DIM_CUSTOMERS", "join_date", "customer_id")
    check_no_future_date(cust, "DIM_CUSTOMERS", "join_date", "customer_id")

# ---------------------------------------------------------------------------
# Primary key per table — used to identify rows in error output
# ---------------------------------------------------------------------------
PK_MAP = {
    "FACT_SALES":     "transaction_id",
    "FACT_INVENTORY": "inventory_id",
    "FACT_RETURNS":   "return_id",
    "FACT_PAYMENTS":  "payment_id",
    "DIM_CUSTOMERS":  "customer_id",
}


def _normalise_pk(val: str) -> str:
    # Strips the '.0' suffix that pandas adds to integer PKs read as float
    if val.endswith(".0"):
        candidate = val[:-2]
        if candidate.lstrip("-").isdigit():
            return candidate
    return val


def get_file_id_for_row(row) -> int | None:
    # Looks up the file_id for a row using the source filename it was loaded from.
    # file_validation.py stores etl_file_info.file_name UPPERCASED
    # (file_name_upper), but _source_file retains the on-disk case — so a
    # direct dict lookup here almost never matched, and every etl_error_log
    # row silently got a blank file_id. Normalize case on the lookup key.
    fname = row.get("_source_file")
    if fname is None:
        return None
    fid = FILE_ID_MAP.get(fname.upper())
    return None if pd.isna(fid) else int(fid)


# ---------------------------------------------------------------------------
# Step 4 — Write passing rows to br_success_folder,
#           failing rows with violation details to br_failed_folder
# ---------------------------------------------------------------------------
def route_to_csv(dfs: dict, errors: list[dict], malformed_row_indices: dict = None):
    if malformed_row_indices is None:
        malformed_row_indices = {}
    df_err = pd.DataFrame(errors) if errors else pd.DataFrame(
        columns=["rule_id", "table", "column", "row_id",
                 "value", "message", "row_index"]
    )
    error_id_counter = 1

    for table, pk_col in PK_MAP.items():
        if table not in dfs:
            continue

        df = dfs[table].copy()

        if df_err.empty:
            failed_indices = set()
        else:
            table_errs     = df_err[df_err["table"] == table]
            failed_indices = set(table_errs["row_index"].dropna().astype(int))

        failed_indices |= malformed_row_indices.get(table, set())

        fail_mask = df.index.isin(failed_indices)

        # Build a violations lookup (pk -> list of violation dicts) once,
        # shared across all source files for this table
        err_lookup = {}
        if not df_err.empty:
            temp = df_err[df_err["table"] == table].copy()
            temp["row_id"] = (temp["row_id"].astype(str)
                                           .str.strip()
                                           .apply(_normalise_pk))
            for _, erow in temp.iterrows():
                err_lookup.setdefault(erow["row_id"], []).append({
                    "rule_id": erow["rule_id"],
                    "column":  erow["column"],
                    "value":   erow["value"],
                    "message": erow["message"],
                })

        # ── Route per source file, not per table ──────────────────────
        source_files = df["_source_file"].dropna().unique() \
            if "_source_file" in df.columns else []

        for src_fname in sorted(source_files):
            # Strip the .csv / .CSV extension to get the bare MART name
            bare_name = os.path.splitext(src_fname)[0]   # e.g. MART_SALES_S001_20260626

            df_src      = df[df["_source_file"] == src_fname]
            fail_src    = df_src[df_src.index.isin(failed_indices)]
            pass_src    = df_src[~df_src.index.isin(failed_indices)]

            # Drop internal tracking column before writing
            pass_out = pass_src.drop(columns=["_source_file"], errors="ignore")
            fail_out = fail_src  # keep _source_file for error assembly below

            pass_path  = os.path.join(OUTPUT_PATH, f"{bare_name}_pass.csv")
            error_path = os.path.join(FAILED_PATH, f"{bare_name}_fail.csv")

            pass_out.to_csv(pass_path, index=False)

            etl_error_cols = ["error_id", "file_id", "record_data",
                              "error_message", "error_timestamp"]

            if not fail_out.empty:
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                etl_rows  = []

                for _, row in fail_out.iterrows():
                    pk_val     = _normalise_pk(str(row[pk_col]).strip())
                    violations = err_lookup.get(pk_val, [])

                    # Deduplicate violations
                    seen, unique = set(), []
                    for v in violations:
                        key = (v["rule_id"], v["column"], v["message"])
                        if key not in seen:
                            seen.add(key)
                            unique.append(v)

                    record_data = json.dumps({
                        "source_table": table,
                        "primary_key":  {pk_col: pk_val},
                        "row_data": {
                            k: (None if pd.isna(v) else str(v))
                            for k, v in row.items() if k != "_source_file"
                        },
                        "violations": unique,
                    })
                    error_message = (
                        "; ".join(
                            f"[{v['rule_id']}] {v['column']}: {v['message']}"
                            for v in unique
                        ) or "Row flagged by malformed-column check (BR-22)"
                    )
                    etl_rows.append({
                        "error_id":        error_id_counter,
                        "file_id":         get_file_id_for_row(row),
                        "record_data":     record_data,
                        "error_message":   error_message,
                        "error_timestamp": timestamp,
                    })
                    error_id_counter += 1

                pd.DataFrame(etl_rows, columns=etl_error_cols).to_csv(
                    error_path, index=False)
            else:
                pd.DataFrame(columns=etl_error_cols).to_csv(error_path, index=False)

            print(f"  {src_fname}: {len(pass_out)} pass -> {os.path.basename(pass_path)} | "
                  f"{len(fail_out)} fail -> {os.path.basename(error_path)}")


def _archive_processed_files(dfs: dict):
    """Moves all MART files that were loaded this run out of
    validation_success_folder into a dated archive subfolder so
    subsequent runs don't reprocess them.

    Returns (archive_dir, moved) so callers (e.g. main_pipeline.py) can
    log or report the final on-disk location instead of relying on the
    print() below, which doesn't go through the caller's own logging
    setup. archive_dir is always the computed path, even if `moved` is
    empty (nothing to archive this run) — callers should check `moved`
    before treating archive_dir as meaningful.
    """
    archive_dir = os.path.join(
        DATA_PATH, "processed",
        datetime.now().strftime("%Y%m%d_%H%M%S")
    )
    os.makedirs(archive_dir, exist_ok=True)
    moved = set()
    for table_df in dfs.values():
        if "_source_file" not in table_df.columns:
            continue
        for fname in table_df["_source_file"].dropna().unique():
            if fname in moved:
                continue
            src = os.path.join(DATA_PATH, fname)
            if os.path.exists(src):
                os.rename(src, os.path.join(archive_dir, fname))
                moved.add(fname)
    if moved:
        print(f"\n  Archived {len(moved)} processed file(s) -> {archive_dir}")
    return archive_dir, moved

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    print("=" * 60)
    print("Step 1a: Connecting to warehouse (if db_config is present)...")
    _conn, _cur = _get_cursor()
    if _cur is not None:
        print(f"  + Connected — warehouse augmentation enabled (schema={SCHEMA}).")
    else:
        print("  + No warehouse connection — running in-batch-only validation.")

    print("\nStep 1b: Loading incoming MART files + reference data...")
    dfs = load_tables(cur=_cur)
    print(f"\n  FILE_ID_MAP: {FILE_ID_MAP}")

    print("\nStep 2: Running all business rules...")
    try:
        run_all_rules(dfs, cur=_cur)
    finally:
        if _conn is not None:
            _cur.close()
            _conn.close()

    df_errs = pd.DataFrame(errors)

    if df_errs.empty:
        print("\nNo violations found.")
    else:
        for table_name in PK_MAP.keys():
            print(f"\n[{table_name}]")
            table_errs = df_errs[df_errs["table"] == table_name]
            print("  No violations" if table_errs.empty
                  else table_errs[["rule_id", "column", "row_id",
                                   "value", "message"]].to_string(index=False))

    print(f"\nStep 3: Routing {len(errors)} violation(s) to CSV files...")
    route_to_csv(dfs, errors, malformed_row_indices)

    print(f"\nStep 4: Archiving processed files...")
    _archive_processed_files(dfs)

    print("\n" + "=" * 60)
    print(f"Validation complete — {len(errors)} total violation(s).")

    if errors:
        print("\nViolation Summary:")
        print("-" * 60)
        summary = (df_errs.groupby(["rule_id", "table", "column"])
                          .size()
                          .reset_index(name="violations"))
        print(summary.to_string(index=False))

    print("=" * 60)