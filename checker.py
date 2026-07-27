from typing import Optional


class CheckerDecisionError(RuntimeError):
    """Raised when the checker cannot safely decide how to proceed."""


def _clean_record_count(value) -> Optional[int]:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def inspect_file_state(cur, file_name: str) -> dict:
    """Look up the latest warehouse state for a file name."""
    cur.execute(
        """
        SELECT
            f.file_id,
            f.file_name,
            f.status AS file_status,
            f.total_records,
            (
                SELECT p.status
                FROM insightlens.etl_process_log p
                WHERE p.file_id = f.file_id
                ORDER BY p.process_id DESC
                LIMIT 1
            ) AS process_status,
            (
                SELECT p.records_success
                FROM insightlens.etl_process_log p
                WHERE p.file_id = f.file_id
                ORDER BY p.process_id DESC
                LIMIT 1
            ) AS records_success,
            (
                SELECT p.records_failed
                FROM insightlens.etl_process_log p
                WHERE p.file_id = f.file_id
                ORDER BY p.process_id DESC
                LIMIT 1
            ) AS records_failed
        FROM insightlens.etl_file_info f
        WHERE UPPER(f.file_name) = UPPER(%s)
        ORDER BY f.updated_at DESC, f.file_id DESC
        LIMIT 1
        """,
        (file_name,),
    )
    row = cur.fetchone()
    if row is None:
        return {}

    return {
        "file_name": row[1],
        "file_status": row[2],
        "total_records": row[3],
        "process_status": row[4],
        "records_success": row[5],
        "records_failed": row[6],
    }


def classify_previous_state(previous_state: dict) -> dict:
    """Return a pipeline decision from warehouse state alone.

    The checker uses the latest warehouse values from etl_file_info and
    etl_process_log, which is the source of truth after updates in
    main_pipeline.py are done to write row counts and status values there.
    """
    if not previous_state:
        return {"action": "PROCESS", "reason": "No prior warehouse state found."}

    file_status = str(previous_state.get("file_status") or "").upper()
    process_status = str(previous_state.get("process_status") or "").upper()
    total_records = _clean_record_count(previous_state.get("total_records"))
    records_success = _clean_record_count(previous_state.get("records_success"))
    records_failed = _clean_record_count(previous_state.get("records_failed"))

    completed_statuses = {"CHECKED", "COMPLETED", "SUCCESS", "LOADED", "DONE", "PROCESSED"}
    failed_statuses = {"FAILED", "ERROR", "RETRY", "REJECTED"}
    status_seen = {file_status, process_status}

    if (
        total_records is not None
        and records_success is not None
        and records_failed is not None
        and total_records > 0
        and records_success >= total_records
        and records_failed == 0
        and status_seen & completed_statuses
    ):
        return {
            "action": "SKIP",
            "reason": "The warehouse shows this file was fully processed successfully.",
        }

    if (records_failed or 0) > 0 or status_seen & failed_statuses:
        return {
            "action": "RETRY",
            "reason": "The warehouse shows prior failed records; retrying failed rows.",
        }

    return {"action": "PROCESS", "reason": "No completed prior run was found; processing file."}


def decide_file_action(cur, file_name: str) -> dict:
    """Return the action the pipeline should take for this file."""
    previous_state = inspect_file_state(cur, file_name)
    return classify_previous_state(previous_state)


def maybe_skip_file(cur, file_name: str) -> bool:
    """Return True when the pipeline should skip processing this file."""
    decision = decide_file_action(cur, file_name)
    return decision.get("action") == "SKIP"


def maybe_retry_file(cur, file_name: str) -> bool:
    """Return True when the pipeline should retry prior failed rows."""
    decision = decide_file_action(cur, file_name)
    return decision.get("action") == "RETRY"


def maybe_process_file(cur, file_name: str) -> bool:
    """Return True when the pipeline should continue with normal processing."""
    decision = decide_file_action(cur, file_name)
    return decision.get("action") == "PROCESS"
