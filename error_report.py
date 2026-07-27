import os
import re
import json
from openpyxl import Workbook
from openpyxl.styles import Font, Alignment

from rule_messages import build_error_message, build_row_summary

# ---------------------------------------------------------------------------
# Load output folder from the central validation_config.json — same pattern
# and same env var (VALIDATION_CONFIG_PATH) used by business_rules.py, so
# this stays in sync with the rest of the pipeline's folder configuration.
# Falls back to the previous relative path if the config file or key is
# missing, so nothing breaks if this file is ever run standalone without it.
# ---------------------------------------------------------------------------
_CONFIG_PATH = os.environ.get(
    "VALIDATION_CONFIG_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "validation_config.json")
)
try:
    with open(_CONFIG_PATH, "r", encoding="utf-8") as _f:
        _CFG = json.load(_f)
except FileNotFoundError:
    _CFG = {}

_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
_output_folder_cfg = _CFG.get("error_report_folder", "error_report/reports")
OUTPUT_FOLDER = (
    _output_folder_cfg if os.path.isabs(_output_folder_cfg)
    else os.path.join(_BASE_DIR, _output_folder_cfg)
)
os.makedirs(OUTPUT_FOLDER, exist_ok=True)


# ============================================================
# Fetch File Details
# ============================================================
def get_file_details(cursor, file_name):
    # BUG FIX: etl_process_log is a log table — a file that has been through
    # the pipeline more than once (retries, resubmissions, hash-skip re-runs)
    # has multiple process_id rows per file_id. The previous query joined
    # etl_file_info to ALL of them with no ORDER BY/LIMIT, so Postgres could
    # return any one of them and fetchone() silently kept whichever came
    # back first — often a stale row from an earlier run, causing
    # validate_counts() to compare today's total_records against a
    # completely unrelated old records_success/records_failed pair (this
    # is what produced the "Total 10 / Processed 0 / Rejected 1" crash on
    # every file in a real run). Always take the most recent process_id.
    cursor.execute("""
        SELECT
            f.file_id,
            f.file_name,
            f.file_received,
            f.total_records,
            f.status,
            p.records_success,
            p.records_failed
        FROM insightlens.etl_file_info f
        JOIN insightlens.etl_process_log p
            ON f.file_id = p.file_id
        WHERE f.file_name=%s
        ORDER BY p.process_id DESC
        LIMIT 1;
    """, (file_name,))
    return cursor.fetchone()


# ============================================================
# Fetch Error Records
# ============================================================
def get_error_records(cursor, file_id):
    cursor.execute("""
        SELECT
            record_data,
            error_message
        FROM insightlens.etl_error_log
        WHERE file_id=%s
        ORDER BY error_id;
    """, (file_id,))
    return cursor.fetchall()


# ============================================================
# Helpers - record_data (JSONB) parsing
# ============================================================
def _parse_record_data(record_data):
    """
    Normalize etl_error_log.record_data into a dict regardless of whether
    the driver already deserialized the JSONB column (typical for psycopg2)
    or returned it as a raw JSON string.
    """
    if record_data is None:
        return {}
    if isinstance(record_data, dict):
        return record_data
    if isinstance(record_data, str):
        try:
            return json.loads(record_data)
        except (ValueError, TypeError):
            return {}
    return {}


# ============================================================
# Validation
# ============================================================
def validate_counts(total_records,
                    records_success,
                    records_failed,
                    error_rows):
    if total_records is None or records_success is None or records_failed is None:
        raise ValueError(
            f"""
Missing Record Counts (NULL value)
Total Records : {total_records}
Processed     : {records_success}
Rejected      : {records_failed}
"""
        )
    if total_records < 0 or records_success < 0 or records_failed < 0:
        raise ValueError(
            f"""
Negative Record Count
Total Records : {total_records}
Processed     : {records_success}
Rejected      : {records_failed}
"""
        )
    if total_records != (records_success + records_failed):
        raise ValueError(
            f"""
Record Count Mismatch
Total Records : {total_records}
Processed     : {records_success}
Rejected      : {records_failed}
"""
        )
    if len(error_rows) != records_failed:
        raise ValueError(
            f"""
Rejected Record Mismatch
Rejected Records in Process Log : {records_failed}
Rejected Records in Error Log   : {len(error_rows)}
"""
        )



# ============================================================
# Create Excel
# ============================================================
def create_excel(file_name,
                 file_received,
                 total_records,
                 records_success,
                 records_failed,
                 error_rows):
    match = re.search(r'(S\d{3})', file_name)
    store_id = match.group(1) if match else "UNKNOWN"
    wb = Workbook()
    ws = wb.active
    ws.title = "Rejected Records"
    bold = Font(bold=True)
    # ----------------------------------------
    # Header
    # ----------------------------------------
    ws["A1"] = f"Store ID : {store_id}"
    ws["A2"] = f"Date : {file_received}"
    ws["A3"] = f"File Name : {file_name}"
    ws["A5"] = "File Statistics"
    ws["A5"].font = bold
    ws["A6"] = f"Total Records : {total_records}"
    ws["A7"] = f"Processed Records : {records_success}"
    ws["A8"] = f"Rejected Records : {records_failed}"
    # ----------------------------------------
    # Table
    # ----------------------------------------
    start_row = 11
    headers = [
        "Sr No.",
        "Rejected Record",
        "Reason for Rejection"
    ]
    for col, header in enumerate(headers, start=1):
        cell = ws.cell(row=start_row, column=col)
        cell.value = header
        cell.font = bold
    wrap_top = Alignment(wrap_text=True, vertical="top")
    row = start_row + 1
    for index, (record_data, error_message) in enumerate(error_rows, start=1):
        parsed = _parse_record_data(record_data)

        # Column B: flat "value, value, value" view of the rejected row -
        # no JSON, no internal keys (source_table, primary_key, etc.)
        row_summary = build_row_summary(parsed)
        if not row_summary:
            row_summary = "(row data unavailable)"

        # Column C: plain-English reason(s), no rule codes (e.g. "[BR-02]")
        # or internal validator wording. Falls back to the raw DB message
        # only if record_data has no parseable violations at all.
        if parsed.get("violations"):
            friendly_message = build_error_message(parsed)
        else:
            friendly_message = error_message or "This record failed validation."

        ws.cell(row=row, column=1).value = index
        ws.cell(row=row, column=2).value = row_summary
        ws.cell(row=row, column=2).alignment = wrap_top
        ws.cell(row=row, column=3).value = friendly_message
        ws.cell(row=row, column=3).alignment = wrap_top
        row += 1
    # ----------------------------------------
    # Width
    # ----------------------------------------
    ws.column_dimensions["A"].width = 12
    ws.column_dimensions["B"].width = 60
    ws.column_dimensions["C"].width = 65
    base_name = os.path.splitext(file_name)[0]
    report_name = f"ERROR_REPORT_{base_name}.xlsx"
    os.makedirs(OUTPUT_FOLDER, exist_ok=True)
    report_path = os.path.join(
        OUTPUT_FOLDER,
        report_name
    )
    wb.save(report_path)
    return report_path


# ============================================================
# Public Function
# ============================================================
def generate_error_report(conn, file_name):
    cursor = conn.cursor()
    try:
        file_details = get_file_details(cursor, file_name)
        if file_details is None:
            raise FileNotFoundError(
                f"{file_name} not found in etl_file_info."
            )
        (
            file_id,
            file_name,
            file_received,
            total_records,
            status,
            records_success,
            records_failed
        ) = file_details
        if (status or "").strip().upper() not in ("CHECKED", "LOADED"):
            print(
                f"{file_name} has status '{status}', not CHECKED/LOADED — "
                f"report generation skipped."
            )
            return False
        error_rows = get_error_records(cursor, file_id)
        validate_counts(
            total_records,
            records_success,
            records_failed,
            error_rows
        )
        report_path = create_excel(
            file_name,
            file_received,
            total_records,
            records_success,
            records_failed,
            error_rows
        )
        print(f"Report Generated : {report_path}")
        return True
    finally:
        cursor.close()


if __name__ == "__main__":
    import psycopg2
    conn = psycopg2.connect(
        host="localhost",
        database="bbi",
        user="postgres",
        password="admin"
    )
    generate_error_report(conn, "MART_SALES_S001_20260621.CSV")
    conn.close()
    