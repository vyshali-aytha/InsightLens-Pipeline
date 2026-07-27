"""
main_pipeline.py
-----------------
Orchestrates Stage 1 (file_validation.py) and Stage 2 (business_rules.py)
for the InsightLens ETL pipeline, end-to-end.

file_validation.py remains untouched/read-only. business_rules.py has one
small, deliberate change (_archive_processed_files now returns the archive
directory + moved-file set) so this orchestrator can log the final
processed-file location instead of relying on a bare print() statement.

Stage 3 (CDC / SCD2 / warehouse load) is explicitly OUT OF SCOPE. This
orchestrator stops once the in-memory pass/fail split ("splits") is built
and held, ready for a future Stage 3 to consume.

Two ways to run this module:
    python main_pipeline.py            -> single end-to-end run, then exit
    python main_pipeline.py --watch     -> full pipeline re-runs automatically
                                           whenever new files land in the
                                           input folder (see watch_and_run())
"""

import os
import sys
import time
import logging
import threading

import pandas as pd
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler

import file_validation
import business_rules
import db_utils
import load_db
import error_log_sync
import load_log_sync
import error_report
import checker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("main_pipeline")


# ---------------------------------------------------------------------------
# Stage 1 — file_validation.py
# ---------------------------------------------------------------------------
def run_precheck_input_files(cur):
    """Decide whether each incoming file should be skipped, retried, or processed."""
    input_folder = file_validation.INPUT_FOLDER
    if not os.path.isdir(input_folder):
        return []

    files = sorted(
        f for f in os.listdir(input_folder) if f.lower().endswith(".csv")
    )
    candidates = []
    for fname in files:
        file_path = os.path.join(input_folder, fname)
        if not os.path.isfile(file_path):
            continue
        decision = checker.decide_file_action(cur, fname)
        logger.info(
            "Checker: %s -> %s (%s)",
            fname,
            decision["action"],
            decision["reason"],
        )
        if decision["action"] == "SKIP":
            # FIX: previously moved straight into VALIDATION_SUCCESS_FOLDER's
            # root, which business_rules.load_tables() unconditionally
            # re-scans every run (it has no memory of which files Stage 1
            # just validated vs. which arrived via this SKIP branch). That
            # meant a file the checker had already confirmed was fully
            # processed still got swept into the full Stage 2 business-rules
            # run and Stage 3 CDC/SCD2 on every subsequent pipeline
            # execution. SKIP means "nothing left to do for this file" —
            # archive it directly, the same way already-processed files end
            # up in DATA_PATH/processed/<timestamp>/ once Stage 2 finishes
            # with them, instead of leaving it in the root folder Stage 2
            # scans.
            skip_archive_dir = os.path.join(
                file_validation.VALIDATION_SUCCESS_FOLDER, "processed",
                "skipped_" + time.strftime("%Y%m%d_%H%M%S"),
            )
            os.makedirs(skip_archive_dir, exist_ok=True)
            file_validation.move_file_to_folder(file_path, skip_archive_dir)
            continue
        candidates.append(fname)
    return candidates


def run_stage1_file_validation():
    """
    Runs Stage 1 once (watch=False) over the configured input folder.

    file_validation.start_validation() returns a list of internal
    process_ids, not filenames — so instead of parsing that return value,
    we confirm what passed by listing the CSV files physically present in
    file_validation.VALIDATION_SUCCESS_FOLDER after it completes. That
    folder's contents ARE the success path.

    Returns the sorted list of CSV filenames found there.
    """
    logger.info(
        "Stage 1: starting file validation (input_folder=%s)",
        file_validation.INPUT_FOLDER,
    )

    file_validation.start_validation(
        input_folder=file_validation.INPUT_FOLDER,
        db_config=file_validation.DB_CONFIG,
        watch=False,
    )

    success_folder = file_validation.VALIDATION_SUCCESS_FOLDER
    if not os.path.isdir(success_folder):
        logger.info(
            "Stage 1: validation_success_folder %s does not exist yet — "
            "nothing passed validation.",
            success_folder,
        )
        return []

    success_files = sorted(
        f for f in os.listdir(success_folder) if f.lower().endswith(".csv")
    )
    logger.info(
        "Stage 1: complete. %d file(s) present in validation_success_folder: %s",
        len(success_files), success_files,
    )
    return success_files


# ---------------------------------------------------------------------------
# Stage 2 — business_rules.py
# ---------------------------------------------------------------------------
def run_stage2_business_rules(cur):
    """
    Reproduces business_rules.py's own __main__ call sequence exactly:
        load_tables(cur=...) -> run_all_rules(dfs, cur=...) -> route_to_csv(...)

    load_tables() takes no filename argument and re-scans its own DATA_PATH
    (= validation_success_folder) directly off disk, so Stage 1's file list
    is not passed in here — the folder handoff between the two modules is
    implicit and already works.

    Returns `splits`: dict[str, dict[str, pd.DataFrame]] — one entry per
    table in business_rules.PK_MAP, each holding {"pass": df, "fail": df}.
    """
    logger.info(
        "Stage 2: loading incoming MART files + reference data from %s",
        business_rules.DATA_PATH,
    )
    dfs = business_rules.load_tables(cur=cur)

    # load_tables() will also pick up dim_product.csv / dim_store.csv if
    # they're sitting in validation_success_folder. Those never go through
    # run_all_rules() or the pass/fail split — call that out explicitly
    # rather than silently ignoring it or inventing rules for them.
    for table_key, fname in business_rules._REFERENCE_FILES.items():
        if table_key in dfs and not dfs[table_key].empty:
            logger.info(
                "Stage 2: %s (%s) was loaded as a read-only reference table "
                "for FK/lookup purposes only. It bypasses run_all_rules() "
                "and the pass/fail split entirely.",
                table_key, fname,
            )

    logger.info("Stage 2: running business rules (BR-01 through BR-22)...")
    business_rules.run_all_rules(dfs, cur=cur)

    # run_all_rules() returns nothing — it mutates these two module-level
    # globals in place. Read them back from the module object, not from a
    # return value.
    errors = business_rules.errors
    malformed_row_indices = business_rules.malformed_row_indices
    logger.info(
        "Stage 2: rule run complete. %d violation(s) recorded across all tables.",
        len(errors),
    )

    logger.info("Stage 2: writing pass/fail audit-trail CSVs via route_to_csv()...")
    business_rules.route_to_csv(dfs, errors, malformed_row_indices)

    # Without this, load_tables() re-scans and re-concatenates EVERY file
    # ever placed in validation_success_folder on every single run, not just
    # newly-arrived ones. That was silently masked for DIM_CUSTOMERS by the
    # old batch-wide BR-02 check (it rejected all but one occurrence of any
    # repeated customer_id, so old files effectively couldn't re-apply
    # themselves) — but now that BR-02 correctly allows legitimate SCD2
    # updates through (see bug_br02_scd2_conflict.txt), reprocessing old
    # files on every run means an OLDER file's stale row can overwrite a
    # NEWER change during the same Stage 3 run, depending on concatenation
    # order. Archiving each file the moment it's been loaded into `dfs` (and
    # therefore already reflected in `splits`) prevents that entirely.
    business_rules._archive_processed_files(dfs)

    # Separately from route_to_csv()'s file output, rebuild the pass/fail
    # split as in-memory DataFrames using the IDENTICAL logic route_to_csv()
    # uses internally: failed row indices = rows referenced in `errors` for
    # that table, unioned with malformed_row_indices.get(table, set());
    # everything else is "pass". Built directly from `dfs` + `errors` /
    # `malformed_row_indices` already in memory — never by re-reading the
    # *_pass.csv files back off disk.
    df_err = pd.DataFrame(errors) if errors else pd.DataFrame(
        columns=["rule_id", "table", "column", "row_id",
                 "value", "message", "row_index"]
    )

    splits = {}
    for table in business_rules.PK_MAP:
        df = dfs[table]

        if df_err.empty:
            failed_indices = set()
        else:
            table_errs = df_err[df_err["table"] == table]
            failed_indices = set(table_errs["row_index"].dropna().astype(int))

        failed_indices |= malformed_row_indices.get(table, set())

        fail_mask = df.index.isin(failed_indices)
        fail_df = df[fail_mask]
        # _source_file is kept here (unlike the on-disk *_pass.csv written by
        # route_to_csv, which drops it) — Stage 3 needs it to resolve each
        # row's actual warehouse file_id via _source_file -> FILE_ID_MAP,
        # since the CSV's own file_id column is not warehouse-authoritative
        # (see business_rules.py note on FACT_SALES file_id validation).
        pass_df = df[~fail_mask]

        splits[table] = {"pass": pass_df, "fail": fail_df}
        logger.info(
            "Stage 2: %-15s pass=%d  fail=%d",
            table, len(pass_df), len(fail_df),
        )

    # dfs is returned alongside splits because DIM_PRODUCTS / DIM_STORES
    # bypass the pass/fail split entirely (see log message above) — Stage 3
    # needs the raw dfs to CDC/SCD2 those two dimensions.
    return splits, dfs


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
def main():
    logger.info("=" * 70)
    logger.info("InsightLens Pipeline — Stage 1 (File Validation) + Stage 2 (Business Rules)")
    logger.info("=" * 70)

    conn = None
    splits = None
    dim_stats = fact_stats = {}
    try:
        conn = db_utils.get_connection()
        cur = conn.cursor()
        cur.execute(f"SET search_path TO {db_utils.SCHEMA}, public")

        run_precheck_input_files(cur)
        try:
            success_files = run_stage1_file_validation()
        except Exception:
            logger.exception("Stage 1 raised an unexpected error. Stopping pipeline run.")
            raise

        if not success_files:
            logger.info(
                "Pipeline: no files reached validation_success_folder. Stopping "
                "cleanly — there is nothing for Stage 2 to do."
            )
            return None

        splits, dfs = run_stage2_business_rules(cur)

        # ------------------------------------------------------------
        # Stage 2b — sync business-rule rejections into the warehouse
        # ------------------------------------------------------------
        # business_rules.py only ever writes its row-level violations to
        # local *_fail.csv files (route_to_csv()). Without this step,
        # insightlens.etl_error_log only ever contains Stage 1 file-level
        # failures, and etl_process_log.records_failed stays hardcoded to
        # 0 regardless of what Stage 2 actually rejected — error_report.py
        # would then generate reports showing zero rejected rows even when
        # BR-01..BR-22 rejected real ones. This must run in the SAME
        # transaction as the load below, before conn.commit().
        logger.info(
            "Stage 2b: syncing business-rule rejections into "
            "etl_error_log / etl_process_log..."
        )
        error_log_sync.sync_business_rule_errors_to_db(cur, splits)

        logger.info("Stage 3: running CDC + SCD2 for dim_customer / dim_product / dim_store...")
        dim_stats = load_db.run_cdc_scd2(cur, dfs, splits)
        for tbl, s in dim_stats.items():
            logger.info(
                "  ✓ %-13s new=%-4d changed=%-4d unchanged=%-4d",
                tbl, s["new"], s["changed"], s["unchanged"],
            )

        logger.info("Stage 3: running insert-only CDC dedup for fact tables...")
        fact_stats = load_db.run_fact_cdc_dedup(cur, splits)
        for tbl, s in fact_stats.items():
            logger.info(
                "  ✓ %-14s inserted=%-4d duplicates_skipped=%-4d",
                tbl, s["inserted"], s["duplicates"],
            )

        logger.info("Stage 3: marking loaded files' status...")
        load_log_sync.sync_load_status_to_db(cur, dim_stats, fact_stats)

        conn.commit()
        logger.info("Pipeline: transaction committed (business-rule sync + dim/fact load).")
    except Exception:
        logger.exception("Stage 2/3 raised an error — rolling back DB connection.")
        if conn is not None:
            conn.rollback()
            conn.close()
            logger.info("Pipeline: DB connection closed after rollback.")
        raise

    # ------------------------------------------------------------------
    # Stage 4 — per-file error reports (strictly AFTER commit)
    # ------------------------------------------------------------------
    # Runs only once the data load has actually committed successfully.
    # Each file's report is wrapped individually so a report-generation
    # failure (e.g. a mismatched count) is logged and skipped, never
    # rolls back or aborts the already-committed pipeline run. The
    # connection stays open through this stage since generate_error_report
    # reuses it, and is closed once here at the end regardless of outcome.
    logger.info("Stage 4: generating per-file error reports...")
    # BUG FIX (Stage 4 crash on reference files): dim_product.csv /
    # dim_store.csv sit in validation_success_folder like any other file,
    # but they never go through Stage 1 (no etl_file_info row) and never
    # go through Stage 2's pass/fail split — they're read-only reference
    # data (see run_stage2_business_rules() above and
    # error_log_sync.py's own handling of business_rules._REFERENCE_FILES).
    # generate_error_report() looks up etl_file_info by name and throws
    # FileNotFoundError for both, every run. Reuse the same reference-file
    # list error_log_sync.py already treats specially instead of
    # hardcoding a second copy of it here.
    reference_filenames = {
        fname.upper() for fname in business_rules._REFERENCE_FILES.values()
    }
    for fname in success_files:
        if fname.upper() in reference_filenames:
            logger.info(
                "Stage 4: skipping %s — reference file, no etl_file_info row.",
                fname,
            )
            continue
        try:
            # etl_file_info.file_name is stored uppercased by
            # file_validation.py; success_files preserves on-disk casing.
            error_report.generate_error_report(conn, fname.upper())
        except Exception:
            logger.exception(
                "Stage 4: error report generation failed for %s — "
                "continuing with remaining files.", fname,
            )

    conn.close()
    logger.info("Pipeline: DB connection closed.")

    logger.info("=" * 70)
    logger.info("Pipeline run summary:")
    for table, split in splits.items():
        logger.info(
            "  %-15s pass=%-6d fail=%-6d",
            table, len(split["pass"]), len(split["fail"]),
        )
    logger.info("=" * 70)

    return {"splits": splits, "dim_stats": dim_stats, "fact_stats": fact_stats}


# ---------------------------------------------------------------------------
# Full-pipeline watcher
# ---------------------------------------------------------------------------
def watch_and_run(input_folder=None, debounce_seconds=2.0):
    """
    Watches `input_folder` (defaults to file_validation.INPUT_FOLDER) for
    new .csv files and runs the FULL pipeline (main()) automatically once
    arrivals settle — unlike file_validation.py's own watcher, which only
    ever triggers Stage 1 validation for the single file that arrived.

    Debouncing: main() processes the entire validation_success folder as
    one batch per run (business rules like duplicate/FK checks need the
    whole batch, not one file at a time). Without debouncing, N files
    landing within the same second would fire N full pipeline runs. Each
    new .csv event instead (re)starts a `debounce_seconds` timer; main()
    only fires once no new file has shown up for that long, so a batch of
    files dropped together triggers exactly one run.

    Error handling: main() can legitimately raise (e.g. a Stage 1/2/3
    failure) — that's intentional for a single foreground run, so a bad
    run doesn't fail silently. Here, since this runs on a background
    thread, an uncaught exception would just kill the watcher thread with
    no visible error in normal use. So exceptions are caught and logged
    instead: the watcher stays alive and will simply try again on the
    next file arrival.
    """
    input_folder = input_folder or file_validation.INPUT_FOLDER
    timer_lock = threading.Lock()
    pending = {"timer": None}

    def _run_pipeline_safely():
        logger.info("Watcher: debounce window elapsed — running full pipeline...")
        try:
            main()
        except Exception:
            logger.exception(
                "Watcher: a full pipeline run failed. Watcher stays alive "
                "and will retry on the next file arrival."
            )

    class _FullPipelineHandler(FileSystemEventHandler):
        def on_created(self, event):
            if event.is_directory:
                return
            if not event.src_path.lower().endswith(".csv"):
                return
            logger.info(
                "Watcher: detected new file %s — (re)starting %.1fs debounce window",
                os.path.basename(event.src_path), debounce_seconds,
            )
            with timer_lock:
                if pending["timer"] is not None:
                    pending["timer"].cancel()
                pending["timer"] = threading.Timer(debounce_seconds, _run_pipeline_safely)
                pending["timer"].daemon = True
                pending["timer"].start()

    observer = Observer()
    observer.schedule(_FullPipelineHandler(), path=input_folder, recursive=False)
    observer.start()
    logger.info(
        "Watcher: watching %s for new files (full-pipeline mode, debounce=%.1fs). "
        "Press Ctrl+C to stop.",
        input_folder, debounce_seconds,
    )

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        with timer_lock:
            if pending["timer"] is not None:
                pending["timer"].cancel()
        observer.stop()
        logger.info("Watcher: stopped by user.")
    observer.join()


if __name__ == "__main__":
    if "--watch" in sys.argv:
        watch_and_run()
    else:
        main()
