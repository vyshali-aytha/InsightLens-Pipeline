"""
error_log_sync.py
------------------
Bridges Stage 2 (business_rules.py) row-level rejections into the
warehouse, so error_report.py can build its Excel reports from real
business-rule failures instead of only Stage 1 file-level failures.

business_rules.py is immutable and only writes its row-level violations
to local CSV files — one per source file, at
    {business_rules.FAILED_PATH}/{bare_name}_fail.csv
built inside route_to_csv(). That CSV already carries a correctly
resolved file_id per row (see business_rules.get_file_id_for_row()),
plus the JSON record_data and error_message business_rules.py assembled
for that row's violations.

Rather than re-deriving record_data / error_message from
business_rules.errors + malformed_row_indices (duplicating formatting
logic that lives in business_rules.py and risking drift from it), this
module reads those *_fail.csv files back and:

    1. Inserts each rejected row into insightlens.etl_error_log.
    2. Updates insightlens.etl_process_log.records_success /
       records_failed for that file's most recent process_log entry,
       replacing Stage 1's placeholder counts (records_failed is always
       0 out of Stage 1) with the real Stage 2 pass/fail split, and sets
       that process_log row's status (and the file's etl_file_info.status)
       to "CHECKED" — marking that business rules have actually run
       against this file, distinct from Stage 1's VALIDATED/FAILED.

Trade-off worth remembering: this couples the sync step to the *_fail.csv
column layout business_rules.py writes today (error_id, file_id,
record_data, error_message, error_timestamp). If that layout ever
changes, this module needs updating alongside it.

Reference-table files (dim_product.csv / dim_store.csv) never appear in
`splits` (see main_pipeline.run_stage2_business_rules) — they bypass the
pass/fail flow entirely and are intentionally left untouched here: no
etl_error_log entries, no process_log updates.

Must be called with the SAME cursor/connection main_pipeline uses for
Stage 2/3, and BEFORE conn.commit() — these updates belong in the same
transaction as the data load they describe.
"""

import os
import logging

import pandas as pd
from psycopg2.extras import execute_values

import business_rules

logger = logging.getLogger("error_log_sync")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _bare_name(source_file: str) -> str:
    return os.path.splitext(source_file)[0]


def _fail_csv_path(source_file: str) -> str:
    return os.path.join(
        business_rules.FAILED_PATH, f"{_bare_name(source_file)}_fail.csv"
    )


def _insert_error_rows(cur, fail_df: pd.DataFrame) -> int:
    """Bulk-inserts one file's rejected rows (read from its *_fail.csv)
    into insightlens.etl_error_log. Returns the number of rows inserted."""
    if fail_df.empty:
        return 0

    rows = [
        (
            None if pd.isna(r.get("file_id")) else int(r["file_id"]),
            r.get("record_data"),
            r.get("error_message"),
            r.get("error_timestamp"),
        )
        for _, r in fail_df.iterrows()
    ]

    execute_values(
        cur,
        """
        INSERT INTO insightlens.etl_error_log
            (file_id, record_data, error_message, error_timestamp)
        VALUES %s
        """,
        rows,
    )
    return len(rows)


def _latest_process_id(cur, file_id):
    cur.execute(
        """
        SELECT process_id
        FROM insightlens.etl_process_log
        WHERE file_id=%s
        ORDER BY process_id DESC
        LIMIT 1;
        """,
        (file_id,),
    )
    row = cur.fetchone()
    return row[0] if row else None


def _update_process_log_counts(cur, file_id, records_success, records_failed):
    process_id = _latest_process_id(cur, file_id)
    if process_id is None:
        logger.warning(
            "error_log_sync: no etl_process_log row found for file_id=%s — "
            "skipping records_success/records_failed/status update.",
            file_id,
        )
        return

    # Stage 2 (business rules) has now actually run against this file's
    # rows — mark that explicitly via status="CHECKED", distinct from
    # Stage 1's VALIDATED/FAILED (file-structure only) and from whatever
    # Stage 3 later sets once the rows are loaded. Set unconditionally
    # here, regardless of the pass/fail split below: CHECKED describes
    # "business rules were run on this file", not "every row passed" —
    # that data-quality outcome is what records_success/records_failed
    # already carries.
    cur.execute(
        """
        UPDATE insightlens.etl_process_log
        SET records_success=%s,
            records_failed=%s,
            status='CHECKED',
            updated_at=CURRENT_TIMESTAMP
        WHERE process_id=%s;
        """,
        (records_success, records_failed, process_id),
    )


def _update_file_info_status(cur, file_id):
    """Mirrors the CHECKED status onto etl_file_info for this file_id, so
    the file's own record — not just its latest process_log run — reflects
    that Stage 2 business rules have executed against it."""
    cur.execute(
        """
        UPDATE insightlens.etl_file_info
        SET status='CHECKED',
            updated_at=CURRENT_TIMESTAMP
        WHERE file_id=%s;
        """,
        (file_id,),
    )


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------
def sync_business_rule_errors_to_db(cur, splits: dict):
    """
    For every source file that went through Stage 2 (present in `splits`
    via its "_source_file" column, across all tables):
      - reads that file's *_fail.csv
      - inserts its rejected rows into etl_error_log
      - updates etl_process_log with the real pass/fail row counts

    `splits` is the dict returned by main_pipeline.run_stage2_business_rules:
        {table: {"pass": df, "fail": df}}
    Each df still carries "_source_file" per row (this is why
    main_pipeline keeps it on the in-memory splits, unlike the on-disk
    *_pass.csv which drops it).
    """
    # Flatten table-keyed splits into {source_file: {"pass": n, "fail": n}}
    # — one physical file maps to exactly one table, but the split dict is
    # table-keyed, so this collects each file's counts across whichever
    # table it landed in.
    file_counts: dict[str, dict[str, int]] = {}

    for table, split in splits.items():
        for kind in ("pass", "fail"):
            df = split[kind]
            if "_source_file" not in df.columns or df.empty:
                continue
            for fname, n in df["_source_file"].value_counts().items():
                file_counts.setdefault(fname, {"pass": 0, "fail": 0})
                file_counts[fname][kind] += int(n)

    total_inserted = 0

    for fname, counts in sorted(file_counts.items()):
        fail_csv_path = _fail_csv_path(fname)

        if os.path.exists(fail_csv_path):
            fail_df = pd.read_csv(fail_csv_path)
        else:
            logger.warning(
                "error_log_sync: expected fail CSV not found for %s (looked "
                "for %s) — no etl_error_log rows will be inserted for it, "
                "but process_log counts will still be updated from splits.",
                fname, fail_csv_path,
            )
            fail_df = pd.DataFrame(
                columns=["file_id", "record_data", "error_message", "error_timestamp"]
            )

        # Resolve this file's file_id: prefer the value business_rules.py
        # already resolved per-row in the fail CSV; fall back to its own
        # FILE_ID_MAP (populated during load_tables()) for files with zero
        # rejected rows, so process_log still gets updated even when there's
        # nothing to insert into etl_error_log.
        file_id = None
        if not fail_df.empty and "file_id" in fail_df.columns:
            non_null_ids = fail_df["file_id"].dropna()
            if not non_null_ids.empty:
                file_id = int(non_null_ids.iloc[0])
        if file_id is None:
            file_id = business_rules.FILE_ID_MAP.get(fname.upper())

        if file_id is None:
            logger.warning(
                "error_log_sync: could not resolve file_id for %s — skipping "
                "etl_error_log insert and process_log update entirely.",
                fname,
            )
            continue

        inserted = _insert_error_rows(cur, fail_df)
        total_inserted += inserted

        _update_process_log_counts(
            cur, file_id,
            records_success=counts["pass"],
            records_failed=counts["fail"],
        )
        _update_file_info_status(cur, file_id)

        logger.info(
            "error_log_sync: %-45s file_id=%-5s pass=%-4d fail=%-4d "
            "(%d etl_error_log row(s) inserted)",
            fname, file_id, counts["pass"], counts["fail"], inserted,
        )

    logger.info(
        "error_log_sync: complete. %d etl_error_log row(s) inserted across %d file(s).",
        total_inserted, len(file_counts),
    )
