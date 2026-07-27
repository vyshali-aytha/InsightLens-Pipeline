"""
load_log_sync.py
-----------------
Bridges Stage 3 (load_db.py) load outcomes into etl_process_log /
etl_file_info status, mirroring the role error_log_sync.py plays for
Stage 2.

Status trail today, end to end:
    Stage 1 (file_validation.py)      -> VALIDATED / FAILED
    Stage 2 (error_log_sync.py)       -> CHECKED
    Stage 3 (load_log_sync.py, here)  -> LOADED

Before this module existed, nothing ran after Stage 3 at all — a file
that was fully warehoused and a file whose rows were all CDC-skipped as
duplicates looked identical in etl_process_log/etl_file_info: both sat
at CHECKED forever, with no signal that Stage 3 had even run.

Design decisions (confirmed before implementation):
  - Final status value is the literal string "LOADED". No schema
    migration needed — etl_process_log.status / etl_file_info.status are
    both plain VARCHAR(20) with no CHECK constraint.
  - records_success / records_failed are NOT touched here. They keep
    their existing Stage 2 (business-rule pass/fail) meaning, set by
    error_log_sync.py and adjusted only by load_db._bump_process_log_for_drops
    for Stage 3 key-resolution drops. CDC duplicates and other Stage 3
    load outcomes are tracked separately (etl_error_log rows with
    rule_id="STAGE3-CDC-DUPLICATE", plus the fact_stats/dim_stats "by_file"
    breakdown this module reads) rather than overloading those two columns.
  - end_time IS set here (to CURRENT_TIMESTAMP), unlike error_log_sync.py's
    _update_process_log_counts which deliberately leaves it alone. Stage 3
    is genuinely the last stage in the pipeline, so this is the accurate
    place to record the process's true completion time — previously
    end_time only ever reflected Stage 1's finish time.

A file only reaches LOADED if at least one of its rows survived Stage 2
and reached Stage 3 (i.e. it appears in fact_stats/dim_stats' "by_file"
breakdown) — regardless of whether those rows were actually inserted or
were CDC-skipped as duplicates, same "the stage ran on this file" logic
error_log_sync.py already uses for CHECKED (not "every row succeeded").
A file with zero rows surviving Stage 2 never reaches Stage 3 at all and
correctly stays at CHECKED.

Must be called with the SAME cursor/connection main_pipeline uses for
Stage 2/3, and BEFORE conn.commit() — same transaction-boundary rule
error_log_sync.py follows, for the same reason: this is bookkeeping
about the same load, not a separate unit of work.
"""

import logging

import business_rules
import error_log_sync

logger = logging.getLogger("load_log_sync")

FINAL_STATUS = "LOADED"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _resolve_file_id(fname: str):
    """Same lookup error_log_sync.py falls back to: business_rules.FILE_ID_MAP
    is already populated by the time Stage 3 runs (built during Stage 2's
    load_tables())."""
    return business_rules.FILE_ID_MAP.get(fname.upper())


def _mark_file_loaded(cur, file_id) -> None:
    """Sets status=LOADED + end_time + updated_at on this file's most
    recent etl_process_log row, and status=LOADED + updated_at on its
    etl_file_info row. Reuses error_log_sync._latest_process_id rather
    than duplicating that lookup query here.
    """
    process_id = error_log_sync._latest_process_id(cur, file_id)
    if process_id is None:
        logger.warning(
            "load_log_sync: no etl_process_log row found for file_id=%s — "
            "skipping status/end_time update.",
            file_id,
        )
        return

    cur.execute(
        """
        UPDATE insightlens.etl_process_log
        SET status=%s,
            end_time=CURRENT_TIMESTAMP,
            updated_at=CURRENT_TIMESTAMP
        WHERE process_id=%s;
        """,
        (FINAL_STATUS, process_id),
    )

    cur.execute(
        """
        UPDATE insightlens.etl_file_info
        SET status=%s,
            updated_at=CURRENT_TIMESTAMP
        WHERE file_id=%s;
        """,
        (FINAL_STATUS, file_id),
    )


def _collect_loaded_files(stats: dict) -> set:
    """Union of every filename appearing in any table's "by_file" breakdown
    across a dim_stats or fact_stats dict. A given filename will only ever
    appear under exactly one table (one physical file maps to one table),
    but this is collected as a set regardless so a file is never marked
    LOADED more than once even if that assumption ever changes."""
    files = set()
    for table_stats in stats.values():
        files.update(table_stats.get("by_file", {}).keys())
    return files


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------
def sync_load_status_to_db(cur, dim_stats: dict, fact_stats: dict) -> int:
    """
    Marks every file that reached Stage 3 (present in dim_stats/fact_stats'
    per-table "by_file" breakdown) as LOADED in etl_process_log and
    etl_file_info.

    dim_stats / fact_stats: the dicts returned by load_db.run_cdc_scd2()
    and load_db.run_fact_cdc_dedup() respectively — each table's stats
    dict now carries a "by_file" key (see load_db.py) added specifically
    to support this lookup.

    Returns the number of files marked LOADED.
    """
    fnames = _collect_loaded_files(dim_stats) | _collect_loaded_files(fact_stats)

    marked = 0
    for fname in sorted(fnames):
        file_id = _resolve_file_id(fname)
        if file_id is None:
            logger.warning(
                "load_log_sync: could not resolve file_id for %s — skipping "
                "LOADED status update for it.",
                fname,
            )
            continue
        _mark_file_loaded(cur, file_id)
        marked += 1
        logger.info(
            "load_log_sync: %-45s file_id=%-5s status -> %s",
            fname, file_id, FINAL_STATUS,
        )

    logger.info(
        "load_log_sync: complete. %d file(s) marked %s.",
        marked, FINAL_STATUS,
    )
    return marked
