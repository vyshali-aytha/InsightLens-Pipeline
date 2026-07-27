"""
load_db.py
----------
Stage 3 of the InsightLens ETL pipeline: CDC + SCD2 for dimensions, and
insert-only CDC dedup for fact tables, run against the live warehouse
(Postgres is the "current state" snapshot — there is no current_df.csv).

Called from main_pipeline.py, after Stage 2 (business_rules) has produced
`dfs` (raw loaded tables) and `splits` (pass/fail split per PK_MAP table),
and BEFORE conn.commit().

    dim_stats  = run_cdc_scd2(cur, dfs, splits)
    fact_stats = run_fact_cdc_dedup(cur, splits)

Requires one schema migration before first use — see
migration_source_inventory_id.sql (adds fact_inventory.source_inventory_id,
mirroring the existing source_transaction_id / source_payment_id columns).
"""

import hashlib
import json
from datetime import datetime, date

import pandas as pd

import db_utils
import business_rules
import error_log_sync

SCHEMA   = db_utils.SCHEMA
TODAY    = datetime.now().strftime("%Y-%m-%d")
ETL_USER = "etl_admin"


# ---------------------------------------------------------------------------
# Casters — normalise CSV strings / warehouse-native types so fingerprints
# and bind values compare like-for-like regardless of where a value came from.
# ---------------------------------------------------------------------------
def _clean(val):
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    s = str(val).strip()
    return s if s else None


def _to_float(val):
    v = _clean(val)
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _to_int(val):
    v = _clean(val)
    if v is None:
        return None
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def _to_bool(val):
    v = _clean(val)
    if v is None:
        return None
    return str(v).strip().lower() in {"true", "1", "t", "yes"}


def _to_date(val):
    """Accepts a date/datetime/string and returns a date-only string
    (YYYY-MM-DD) for dim_date lookups. Truncates any time component."""
    v = _clean(val)
    if v is None:
        return None
    if isinstance(val, (pd.Timestamp, datetime, date)):
        return val.strftime("%Y-%m-%d")
    parsed = pd.to_datetime(v, errors="coerce")
    return None if pd.isna(parsed) else parsed.strftime("%Y-%m-%d")


_SCD2_CASTERS = {
    "unit_price":   _to_float,
    "store_status": _to_bool,
}


def _scd2_cast(col: str, val):
    return _SCD2_CASTERS.get(col, _clean)(val)


def _fingerprint(row: dict, cols: list) -> str:
    raw = "|".join(
        str(_scd2_cast(c, row.get(c))).strip().lower()
        if row.get(c) is not None else ""
        for c in cols
    )
    return hashlib.md5(raw.encode()).hexdigest()


# ===========================================================================
# PART 1 — SCD2 dimensions (dim_customer, dim_product, dim_store)
# ===========================================================================
# source: "splits" -> read splits[br_table]["pass"] (rows that passed BR rules)
# source: "dfs"     -> read dfs[br_table] directly (dim_product/dim_store
#                      currently bypass the rules split entirely, per
#                      main_pipeline.run_stage2_business_rules)
DIM_CONFIG = {
    "dim_customer": {
        "br_table":      "DIM_CUSTOMERS",
        "source":        "splits",
        "natural_key":   "customer_id",
        "surrogate_key": "customer_key",
        "tracked_cols":  ["customer_name", "city", "segment", "gender", "mobile", "email"],
        "static_cols":   ["join_date"],
        "key_seq":       f"{SCHEMA}.dim_customer_customer_key_seq",
    },
    "dim_product": {
        "br_table":      "DIM_PRODUCTS",
        "source":        "dfs",
        "natural_key":   "product_id",
        "surrogate_key": "product_key",
        "tracked_cols":  ["product_name", "category", "subcategory", "company_name", "unit_price"],
        "static_cols":   [],
        "key_seq":       f"{SCHEMA}.dim_product_product_key_seq",
    },
    "dim_store": {
        "br_table":      "DIM_STORES",
        "source":        "dfs",
        "natural_key":   "store_id",
        "surrogate_key": "store_key",
        "tracked_cols":  ["store_name", "city", "state", "store_status"],
        "static_cols":   [],
        "key_seq":       f"{SCHEMA}.dim_store_store_key_seq",
    },
}


def _fetch_current_dim(cur, table: str) -> dict:
    """Live 'current state' snapshot for one SCD2 dimension: the active
    version of every row, keyed by natural key."""
    cfg      = DIM_CONFIG[table]
    surrogate = cfg["surrogate_key"]
    natural   = cfg["natural_key"]
    all_cols  = [surrogate, natural] + cfg["tracked_cols"] + cfg["static_cols"]

    cur.execute(
        f"SELECT {', '.join(all_cols)} FROM {SCHEMA}.{table} "
        f"WHERE is_active = TRUE AND effective_to = DATE '9999-12-31'"
    )
    current = {}
    for record in cur.fetchall():
        rec = dict(zip(all_cols, record))
        current[str(rec[natural])] = rec
    return current


def run_cdc(incoming_df: pd.DataFrame, current_by_nk: dict, natural_key: str,
            tracked_cols: list) -> tuple:
    """Classifies each incoming row as NEW / CHANGED / UNCHANGED against
    the live warehouse state. Returns (new_rows, changed_rows, unchanged_rows)."""
    new_rows, changed_rows, unchanged_rows = [], [], []

    for _, inc_row in incoming_df.iterrows():
        row_dict = inc_row.to_dict()
        nk = _clean(row_dict.get(natural_key))
        if nk is None:
            continue

        current = current_by_nk.get(nk)
        if current is None:
            new_rows.append(row_dict)
        elif _fingerprint(row_dict, tracked_cols) != _fingerprint(current, tracked_cols):
            changed_rows.append(row_dict)
        else:
            unchanged_rows.append(row_dict)

    return new_rows, changed_rows, unchanged_rows


def apply_scd2(cur, table: str, new_rows: list, changed_rows: list,
               current_by_nk: dict) -> dict:
    """CHANGED -> expire current active row, insert new version (carrying
    static_cols forward). NEW -> insert fresh active row."""
    cfg          = DIM_CONFIG[table]
    surrogate    = cfg["surrogate_key"]
    natural      = cfg["natural_key"]
    tracked_cols = cfg["tracked_cols"]
    static_cols  = cfg["static_cols"]
    stats        = {"new": 0, "changed": 0}

    if changed_rows:
        changed_nks = [_clean(r[natural]) for r in changed_rows]
        cur.execute(
            f"""
            UPDATE {SCHEMA}.{table}
               SET effective_to = %s,
                   is_active    = FALSE,
                   updated_at   = CURRENT_TIMESTAMP,
                   updated_by   = %s
             WHERE {natural} = ANY(%s)
               AND is_active = TRUE
            """,
            (TODAY, ETL_USER, changed_nks),
        )

    for row_dict, is_changed in (
        [(r, True) for r in changed_rows] + [(r, False) for r in new_rows]
    ):
        nk = _clean(row_dict.get(natural))

        static_vals = {}
        if is_changed:
            old = current_by_nk.get(nk, {})
            for sc in static_cols:
                static_vals[sc] = old.get(sc, row_dict.get(sc))
        else:
            for sc in static_cols:
                static_vals[sc] = row_dict.get(sc)

        cur.execute(f"SELECT nextval('{cfg['key_seq']}')")
        new_key = cur.fetchone()[0]

        attr_cols = [surrogate, natural] + tracked_cols + static_cols
        attr_vals = (
            [new_key, nk]
            + [_scd2_cast(c, row_dict.get(c)) for c in tracked_cols]
            + [_clean(static_vals.get(c)) for c in static_cols]
        )
        placeholders = ", ".join(["%s"] * len(attr_vals)) + \
                       ", TRUE, CURRENT_DATE, DATE '9999-12-31'"
        cols = attr_cols + ["is_active", "effective_from", "effective_to"]

        cur.execute(
            f"INSERT INTO {SCHEMA}.{table} ({', '.join(cols)}) "
            f"VALUES ({placeholders}) "
            f"ON CONFLICT ({surrogate}) DO NOTHING",
            attr_vals,
        )

        current_by_nk[nk] = {**row_dict, surrogate: new_key, **static_vals}

        if is_changed:
            stats["changed"] += 1
        else:
            stats["new"] += 1

    return stats


def run_cdc_scd2(cur, dfs: dict, splits: dict) -> dict:
    """Runs CDC + SCD2 across dim_customer, dim_product, dim_store.

    dim_customer reads splits[...]["pass"] (post-business-rules).
    dim_product / dim_store read dfs[...] directly, since those two
    currently bypass run_all_rules() and the pass/fail split entirely.

    Returns {table_name: {"new": n, "changed": n, "unchanged": n, "by_file": {...}}}.
    "by_file" ({source_file: {"new": n, "changed": n, "unchanged": n}}) is
    only populated for splits-sourced tables (currently just dim_customer)
    — dim_product/dim_store are reference files with no etl_file_info row
    (see main_pipeline.py Stage 4's reference-file skip), so there's
    nothing in etl_process_log/etl_file_info for load_log_sync.py to
    update for them; by_file is left as {} for those.
    """
    all_stats = {}
    for table, cfg in DIM_CONFIG.items():
        br_table = cfg["br_table"]

        if cfg["source"] == "splits":
            if br_table not in splits:
                continue
            df_incoming = splits[br_table]["pass"]
        else:
            if br_table not in dfs or dfs[br_table].empty:
                continue
            df_incoming = dfs[br_table]

        current_by_nk = _fetch_current_dim(cur, table)
        new_rows, changed_rows, unchanged_rows = run_cdc(
            df_incoming, current_by_nk, cfg["natural_key"], cfg["tracked_cols"]
        )
        result = apply_scd2(cur, table, new_rows, changed_rows, current_by_nk)
        result["unchanged"] = len(unchanged_rows)

        if cfg["source"] == "splits":
            result["by_file"] = _merge_by_file(
                _rows_by_file_counts(new_rows, "new"),
                _rows_by_file_counts(changed_rows, "changed"),
                _rows_by_file_counts(unchanged_rows, "unchanged"),
            )
            for fcounts in result["by_file"].values():
                fcounts.setdefault("new", 0)
                fcounts.setdefault("changed", 0)
                fcounts.setdefault("unchanged", 0)
        else:
            result["by_file"] = {}

        all_stats[table] = result

    return all_stats


# ===========================================================================
# PART 2 — surrogate-key resolution (natural CSV keys -> warehouse surrogates)
# ===========================================================================
def _current_key_map(cur, table: str, natural: str, surrogate: str) -> dict:
    """{natural_key -> surrogate_key} for the currently-active version of
    every row in an SCD2 dimension."""
    cur.execute(
        f"SELECT {natural}, {surrogate} FROM {SCHEMA}.{table} "
        f"WHERE is_active = TRUE AND effective_to = DATE '9999-12-31'"
    )
    return {str(nk): sk for nk, sk in cur.fetchall()}


def _date_key_map(cur, dates: set) -> dict:
    """{'YYYY-MM-DD' -> date_key} for a specific set of dates."""
    dates = {d for d in dates if d}
    if not dates:
        return {}
    cur.execute(
        f"SELECT full_date, date_key FROM {SCHEMA}.dim_date WHERE full_date = ANY(%s::date[])",
        (list(dates),),
    )
    return {str(fd): dk for fd, dk in cur.fetchall()}


def _bump_process_log_for_drops(cur, file_id, dropped_count: int) -> None:
    """BUG FIX (etl_error_log / etl_process_log mismatch): _log_unresolved_rows
    writes one etl_error_log row per dropped fact row, but that row's file
    already had its etl_process_log.records_success/records_failed set by
    Stage 2 (error_log_sync.sync_business_rule_errors_to_db), *before* Stage 3
    ever runs resolve_fact_keys(). Without this, a file could show up in
    etl_error_log with failures that etl_process_log still says are zero —
    exactly the mismatch error_report.validate_counts() is designed to catch,
    causing that file's Stage 4 report to fail with a Rejected Record
    Mismatch ValueError.

    Reuses error_log_sync's own process-log lookup (_latest_process_id)
    rather than duplicating that query here, and increments/decrements
    relative to the current stored counts rather than overwriting them,
    since Stage 2's counts must be preserved and only adjusted by what
    Stage 3 additionally rejected.
    """
    if file_id is None or dropped_count <= 0:
        return
    process_id = error_log_sync._latest_process_id(cur, file_id)
    if process_id is None:
        import logging
        logging.getLogger(__name__).warning(
            "_bump_process_log_for_drops: no etl_process_log row found for "
            "file_id=%s — skipping records_success/records_failed adjustment.",
            file_id,
        )
        return
    cur.execute(
        f"""
        UPDATE {SCHEMA}.etl_process_log
        SET records_success = GREATEST(0, records_success - %s),
            records_failed  = records_failed + %s,
            updated_at = CURRENT_TIMESTAMP
        WHERE process_id = %s
        """,
        (dropped_count, dropped_count, process_id),
    )


def _log_unresolved_rows(cur, unresolved: pd.DataFrame, resolved_cols: list, table: str = None) -> None:
    """BUG FIX (dim_date gap silently drops fact rows): previously,
    rows that failed key resolution (most commonly: transaction date not
    yet present in dim_date) were only logged via logging.warning() and
    then dropped, leaving no etl_error_log trail and no record of which
    source rows were lost.

    Decision: route these into etl_error_log (visibility) rather than
    auto-upserting a dim_date row on the fly (prevention). dim_date is
    reference/master data — synthesizing a row here would mean guessing
    at day/month/quarter/year/weekday derivation outside its normal
    seeding path, and would silently mask what is usually a real gap in
    the seed range that ops should know about and fix at the source
    (seed_dim_date.sql). Surfacing the failure preserves an audit trail
    and doesn't risk seeding subtly-wrong dim_date rows.

    record_data now mirrors the exact structured JSON shape
    business_rules.py's Stage 2 writer uses (source_table / primary_key /
    row_data / violations) instead of str(dict) — which produced
    single-quoted, non-JSON-parseable output (Python None/nan literals)
    that the reporting module couldn't parse the same way it parses
    Stage 2's errors. See etl_error_log_format_inconsistency.txt.
    """
    if unresolved.empty:
        return
    file_id_map_upper = {k.upper(): v for k, v in business_rules.FILE_ID_MAP.items()}
    pk_col = business_rules.PK_MAP.get(table) if table else None
    drop_counts_by_file = {}
    for _, row in unresolved.iterrows():
        failed_cols = [c for c in resolved_cols if pd.isna(row.get(c))]
        src_file = row.get("_source_file")
        file_id = file_id_map_upper.get(str(src_file).upper()) if src_file else None
        message = (
            f"resolve_fact_keys: failed to resolve {', '.join(failed_cols)} "
            f"— row dropped from load."
        )
        row_data = {
            k: (None if pd.isna(v) else str(v))
            for k, v in row.items() if k != "_source_file"
        }
        pk_val = row_data.get(pk_col) if pk_col else None
        record_data = json.dumps({
            "source_table": table or "UNKNOWN",
            "primary_key":  {pk_col: pk_val} if pk_col else {},
            "row_data":     row_data,
            "violations": [{
                "rule_id":  "STAGE3-KEY-RESOLUTION",
                "column":   ", ".join(failed_cols),
                "value":    None,
                "message":  message,
            }],
        })
        cur.execute(
            f"""
            INSERT INTO {SCHEMA}.etl_error_log (file_id, record_data, error_message)
            VALUES (%s, %s, %s)
            """,
            (file_id, record_data, message),
        )
        if file_id is not None:
            drop_counts_by_file[file_id] = drop_counts_by_file.get(file_id, 0) + 1

    for file_id, dropped_count in drop_counts_by_file.items():
        _bump_process_log_for_drops(cur, file_id, dropped_count)


def resolve_fact_keys(cur, df: pd.DataFrame, *, customer_col=None, product_col=None,
                       store_col=None, date_col=None, table: str = None) -> pd.DataFrame:
    """Adds *_key surrogate columns to df by joining against the current
    active version of each dimension, plus dim_date. Rows that fail to
    resolve (shouldn't happen — business rules already FK-checked pass
    rows) are dropped, and now also written to etl_error_log for
    visibility (see _log_unresolved_rows).

    table: the business_rules.py table name (e.g. "FACT_SALES") this df
    corresponds to — passed through to _log_unresolved_rows so it can look
    up the right primary-key column (business_rules.PK_MAP) for
    record_data.primary_key, matching Stage 2's JSON error shape exactly.
    """
    out = df.copy()

    if customer_col:
        cmap = _current_key_map(cur, "dim_customer", "customer_id", "customer_key")
        out["customer_key"] = out[customer_col].apply(lambda v: cmap.get(str(_clean(v))))
    if product_col:
        pmap = _current_key_map(cur, "dim_product", "product_id", "product_key")
        out["product_key"] = out[product_col].apply(lambda v: pmap.get(str(_clean(v))))
    if store_col:
        smap = _current_key_map(cur, "dim_store", "store_id", "store_key")
        out["store_key"] = out[store_col].apply(lambda v: smap.get(str(_clean(v))))
    if date_col:
        out["_date_norm"] = out[date_col].apply(_to_date)
        dmap = _date_key_map(cur, set(out["_date_norm"].dropna()))
        out["date_key"] = out["_date_norm"].map(dmap)
        out.drop(columns=["_date_norm"], inplace=True)

    resolved_cols = [c for c in ("customer_key", "product_key", "store_key", "date_key")
                     if c in out.columns]
    if resolved_cols:
        mask_ok = out[resolved_cols].notna().all(axis=1)
        unresolved = out[~mask_ok]
        if not unresolved.empty:
            _log_unresolved_rows(cur, unresolved, resolved_cols, table=table)
            import logging
            logging.getLogger(__name__).warning(
                "resolve_fact_keys: dropped %d row(s) that failed key resolution "
                "(unexpected — business rules should have caught these). "
                "Details written to etl_error_log.", len(unresolved)
            )
        out = out[mask_ok]

    return out


# ===========================================================================
# PART 3 — insert-only fact / event tables (no updates, ever)
# ===========================================================================
# Dict order matters: fact_sales must load before dim_payment (dim_payment
# resolves its transaction_id FK by looking up fact_sales.source_transaction_id
# rows that were just inserted). fact_returns / fact_inventory have no
# ordering dependency on each other.
FACT_CONFIG = {
    "fact_sales":     {"br_table": "FACT_SALES",     "dedup_col": "source_transaction_id"},
    "dim_payment":    {"br_table": "FACT_PAYMENTS",  "dedup_col": "source_payment_id"},
    "fact_returns":   {"br_table": "FACT_RETURNS",   "dedup_col": "return_id"},
    "fact_inventory": {"br_table": "FACT_INVENTORY", "dedup_col": "source_inventory_id"},
}


def _fetch_existing_keys(cur, table: str, dedup_col: str) -> set:
    cur.execute(f"SELECT {dedup_col} FROM {SCHEMA}.{table} WHERE {dedup_col} IS NOT NULL")
    return {str(r[0]) for r in cur.fetchall()}


def run_fact_cdc(incoming_df: pd.DataFrame, existing_keys: set, source_key_col: str) -> tuple:
    """Every row is either genuinely new (insert) or a duplicate of
    something already warehoused (skip). No updates, no versioning."""
    is_new = ~incoming_df[source_key_col].astype(str).isin(existing_keys)
    return incoming_df[is_new].copy(), incoming_df[~is_new].copy()



def insert_fact_sales(cur, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    resolved = resolve_fact_keys(
        cur, df, customer_col="customer_id", product_col="product_id",
        store_col="store_id", date_col="transaction_date_time",
        table="FACT_SALES",
    )
    # fact_sales.file_id must be the warehouse's own etl_file_info.file_id,
    # resolved via the filename each row was actually loaded from. The CSV's
    # own file_id column is stamped by the source system and has no relation
    # to our autoincrement etl_file_info.file_id — comparing or trusting it
    # directly is a category error (see business_rules.py FACT_SALES notes),
    # so it is never read here.
    # file_validation.py stores etl_file_info.file_name UPPERCASED
    # (file_name_upper), but _source_file retains the on-disk case — so
    # FILE_ID_MAP's keys are uppercase and a direct lookup by _source_file
    # almost never matches. Normalize both sides here. (Note: business_rules.
    # get_file_id_for_row() has this same latent bug — it's why etl_error_log
    # rows currently get a blank file_id. Worth fixing there too, separately.)
    file_id_map_upper = {k.upper(): v for k, v in business_rules.FILE_ID_MAP.items()}
    resolved["_warehouse_file_id"] = resolved["_source_file"].str.upper().map(file_id_map_upper)
    unresolved = resolved["_warehouse_file_id"].isna()
    if unresolved.any():
        import logging
        logging.getLogger(__name__).warning(
            "insert_fact_sales: %d row(s) reference a source file not found "
            "in etl_file_info — skipping: %s", unresolved.sum(),
            sorted(resolved.loc[unresolved, "_source_file"].unique()),
        )
        resolved = resolved[~unresolved]

    n = 0
    for _, row in resolved.iterrows():
        cur.execute(
            f"""
            INSERT INTO {SCHEMA}.fact_sales
                (file_id, customer_key, product_key, store_key, date_key,
                 quantity, unit_price, discount, gross_amount, net_amount,
                 source_transaction_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_transaction_id) DO NOTHING
            """,
            (
                _to_int(row["_warehouse_file_id"]), row["customer_key"], row["product_key"],
                row["store_key"], row["date_key"], _to_int(row.get("quantity")),
                _to_float(row.get("unit_price")), _to_float(row.get("discount_amount")),
                _to_float(row.get("gross_amount")), _to_float(row.get("total_amount")),
                _clean(row.get("transaction_id")),
            ),
        )
        n += cur.rowcount
    return n


def insert_fact_returns(cur, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    resolved = resolve_fact_keys(
        cur, df, customer_col="customer_id", product_col="product_id",
        date_col="return_date",
        table="FACT_RETURNS",
    )
    # transaction_id here is a business key shared with fact_sales.source_transaction_id
    txn_map = {}
    if not resolved.empty:
        cur.execute(
            f"SELECT source_transaction_id, transaction_id FROM {SCHEMA}.fact_sales "
            f"WHERE source_transaction_id = ANY(%s)",
            (list(resolved["transaction_id"].dropna().astype(str).unique()),),
        )
        txn_map = {str(k): v for k, v in cur.fetchall()}

    n = 0
    for _, row in resolved.iterrows():
        sales_txn_key = txn_map.get(str(_clean(row.get("transaction_id"))))
        if sales_txn_key is None:
            # Should never happen — business_rules.check_foreign_key already
            # validated this transaction_id against sales_augmented before
            # this row was allowed into the "pass" split. If this fires,
            # Stage 2 and Stage 3 disagree about warehouse state; surface it
            # rather than silently dropping the return.
            import logging
            logging.getLogger(__name__).warning(
                "insert_fact_returns: return_id=%s references transaction_id=%s "
                "which was not found in fact_sales — skipping despite passing "
                "Stage 2 FK validation. Investigate.",
                row.get("return_id"), row.get("transaction_id"),
            )
            continue
        cur.execute(
            f"""
            INSERT INTO {SCHEMA}.fact_returns
                (return_id, transaction_id, customer_key, product_key, date_key,
                 return_qty, return_amount, reason, return_status)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (return_id) DO NOTHING
            """,
            (
                _clean(row.get("return_id")), sales_txn_key, row["customer_key"],
                row["product_key"], row["date_key"], _to_int(row.get("return_qty")),
                _to_float(row.get("return_amount")), _clean(row.get("reason")),
                _clean(row.get("return_status")),
            ),
        )
        n += cur.rowcount
    return n


def insert_fact_inventory(cur, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    resolved = resolve_fact_keys(cur, df, product_col="product_id", store_col="store_id",
                                  date_col="date", table="FACT_INVENTORY")
    n = 0
    for _, row in resolved.iterrows():
        cur.execute(
            f"""
            INSERT INTO {SCHEMA}.fact_inventory
                (product_key, store_key, date_key, stock_capacity, reorder_level,
                 available_stock, inventory_status, source_inventory_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_inventory_id) DO NOTHING
            """,
            (
                row["product_key"], row["store_key"], row["date_key"],
                _to_int(row.get("stock_capacity")), _to_int(row.get("reorder_level")),
                _to_int(row.get("available_stock")), _clean(row.get("inventory_status")),
                _clean(row.get("inventory_id")),
            ),
        )
        n += cur.rowcount
    return n


def insert_dim_payment(cur, df: pd.DataFrame) -> int:
    if df.empty:
        return 0
    resolved = resolve_fact_keys(cur, df, customer_col="customer_id", store_col="store_id",
                                  table="FACT_PAYMENTS")

    txn_map = {}
    if not resolved.empty:
        cur.execute(
            f"SELECT source_transaction_id, transaction_id FROM {SCHEMA}.fact_sales "
            f"WHERE source_transaction_id = ANY(%s)",
            (list(resolved["transaction_id"].dropna().astype(str).unique()),),
        )
        txn_map = {str(k): v for k, v in cur.fetchall()}

    n = 0
    for _, row in resolved.iterrows():
        sales_txn_key = txn_map.get(str(_clean(row.get("transaction_id"))))
        if sales_txn_key is None:
            import logging
            logging.getLogger(__name__).warning(
                "insert_dim_payment: payment_id=%s references transaction_id=%s "
                "which was not found in fact_sales — skipping despite passing "
                "Stage 2 FK validation. Investigate.",
                row.get("payment_id"), row.get("transaction_id"),
            )
            continue
        cur.execute(
            f"""
            INSERT INTO {SCHEMA}.dim_payment
                (transaction_id, store_key, customer_key, payment_method,
                 payment_provider, payment_status, amount, is_active, source_payment_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source_payment_id) DO NOTHING
            RETURNING payment_id
            """,
            (
                sales_txn_key, row["store_key"], row["customer_key"],
                _clean(row.get("payment_method")), _clean(row.get("payment_provider")),
                _clean(row.get("payment_status")), _to_float(row.get("amount")),
                _to_bool(row.get("is_active")), _clean(row.get("payment_id")),
            ),
        )
        inserted = cur.fetchone()
        if inserted:
            n += 1
            # close the circular FK: point fact_sales.payment_id back at the
            # payment row we just created, via the shared source_transaction_id
            cur.execute(
                f"""
                UPDATE {SCHEMA}.fact_sales SET payment_id = %s
                 WHERE transaction_id = %s AND payment_id IS NULL
                """,
                (inserted[0], sales_txn_key),
            )
    return n


_FACT_LOADERS = {
    "fact_sales":     (insert_fact_sales, "transaction_id"),
    "fact_returns":   (insert_fact_returns, "return_id"),
    "fact_inventory": (insert_fact_inventory, "inventory_id"),
    "dim_payment":    (insert_dim_payment, "payment_id"),
}


def _log_cdc_duplicates(cur, dupe_df: pd.DataFrame, br_table: str, source_key_col: str) -> None:
    """BUG FIX (Stage 3 CDC duplicates had zero DB-level audit trail):
    previously, rows skipped by run_fact_cdc() because their key already
    exists in the warehouse were only reflected in an in-memory count
    (all_stats[table]["duplicates"]) and a single summary line via
    logger.info() in main_pipeline.py — nothing was ever written to
    etl_error_log. A fully re-submitted file (or a file resubmitted with
    edited data under the same source key) would pass Stage 1 and Stage 2
    with zero errors, get silently skipped here, and leave no queryable
    record anywhere that anything was rejected — only a terminal log line
    that scrolls away. See etl_error_log_missing_cdc_duplicates.txt.

    record_data uses the same structured JSON shape as every other writer
    (source_table / primary_key / row_data / violations) so this can be
    read by the same reporting logic as Stage 1/Stage 2/Stage 3
    key-resolution errors.
    """
    if dupe_df.empty:
        return
    file_id_map_upper = {k.upper(): v for k, v in business_rules.FILE_ID_MAP.items()}
    pk_col = business_rules.PK_MAP.get(br_table)
    for _, row in dupe_df.iterrows():
        src_file = row.get("_source_file")
        file_id = file_id_map_upper.get(str(src_file).upper()) if src_file else None
        pk_val = row.get(source_key_col)
        message = (
            f"{br_table}: {source_key_col}={pk_val} already exists in the warehouse "
            f"— row skipped (insert-only CDC, no updates)."
        )
        row_data = {
            k: (None if pd.isna(v) else str(v))
            for k, v in row.items() if k != "_source_file"
        }
        record_data = json.dumps({
            "source_table": br_table,
            "primary_key":  {pk_col: (None if pd.isna(pk_val) else str(pk_val))} if pk_col else {},
            "row_data":     row_data,
            "violations": [{
                "rule_id":  "STAGE3-CDC-DUPLICATE",
                "column":   source_key_col,
                "value":    None if pd.isna(pk_val) else str(pk_val),
                "message":  message,
            }],
        })
        cur.execute(
            f"""
            INSERT INTO {SCHEMA}.etl_error_log (file_id, record_data, error_message)
            VALUES (%s, %s, %s)
            """,
            (file_id, record_data, message),
        )


def _by_file_counts(df: pd.DataFrame, key: str) -> dict:
    """{source_file: count} from a DataFrame's _source_file column. Used to
    turn Stage 3's per-table CDC results into the per-file breakdown
    load_log_sync.py needs (etl_process_log/etl_file_info are keyed by
    file, not by table)."""
    if df.empty or "_source_file" not in df.columns:
        return {}
    return {fname: {key: int(n)} for fname, n in df["_source_file"].value_counts().items()}


def _rows_by_file_counts(rows: list, key: str) -> dict:
    """Same as _by_file_counts, but for a list of row dicts (what run_cdc
    returns) rather than a DataFrame."""
    if not rows:
        return {}
    counts: dict = {}
    for r in rows:
        fname = r.get("_source_file")
        if fname is None:
            continue
        counts.setdefault(fname, {key: 0})
        counts[fname][key] += 1
    return counts


def _merge_by_file(*count_dicts) -> dict:
    """Merges several {fname: {key: n}} dicts (e.g. one for inserted, one
    for duplicates) into {fname: {key1: n1, key2: n2, ...}}."""
    merged: dict = {}
    for cd in count_dicts:
        for fname, counts in cd.items():
            merged.setdefault(fname, {}).update(counts)
    return merged


def run_fact_cdc_dedup(cur, splits: dict) -> dict:
    """Insert-only CDC dedup across fact_sales, fact_returns, fact_inventory,
    dim_payment. fact_sales + dim_payment are loaded first (in that config
    order) so the circular FK between them resolves correctly.

    Returns {table_name: {"inserted": n, "duplicates": n, "by_file": {...}}}.
    "by_file" is {source_file: {"inserted": n, "duplicates": n}} — added so
    load_log_sync.py can mark individual files LOADED after Stage 3
    (etl_process_log/etl_file_info are keyed per file, not per table).
    A file only appears here at all if at least one of its rows reached
    Stage 3 (i.e. survived Stage 2) — a file that was 100% rejected by
    business rules never shows up in df_pass and correctly stays at
    Stage 2's CHECKED status rather than advancing to LOADED.
    """
    all_stats = {}
    for table, cfg in FACT_CONFIG.items():
        br_table = cfg["br_table"]
        if br_table not in splits:
            continue
        df_pass = splits[br_table]["pass"]
        if df_pass.empty:
            all_stats[table] = {"inserted": 0, "duplicates": 0, "by_file": {}}
            continue

        loader, csv_key_col = _FACT_LOADERS[table]
        existing_keys = _fetch_existing_keys(cur, table, cfg["dedup_col"])
        new_df, dupe_df = run_fact_cdc(df_pass, existing_keys, csv_key_col)

        if not dupe_df.empty:
            _log_cdc_duplicates(cur, dupe_df, br_table, csv_key_col)

        by_file = _merge_by_file(
            _by_file_counts(new_df, "inserted"),
            _by_file_counts(dupe_df, "duplicates"),
        )
        # Fill in the zero side for files that only appear in one bucket
        # (e.g. a file with 0 duplicates only shows up via new_df above),
        # so every file's dict always has both keys.
        for fcounts in by_file.values():
            fcounts.setdefault("inserted", 0)
            fcounts.setdefault("duplicates", 0)

        n_inserted = loader(cur, new_df) if not new_df.empty else 0
        all_stats[table] = {"inserted": n_inserted, "duplicates": len(dupe_df), "by_file": by_file}

    return all_stats
