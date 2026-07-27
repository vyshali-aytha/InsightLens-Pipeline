import os 
import re 
import csv 
import json
import shutil
import time
import hashlib
import threading
from datetime import datetime, date
import psycopg2 
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler 

# Load configuration from config file
def load_config(config_file="validation_config.json"):
    config_path = os.path.join(os.path.dirname(__file__), config_file)
    with open(config_path, "r") as f:
        return json.load(f)

CONFIG = load_config()

# Base directory of this script — all relative folder paths in
# validation_config.json are resolved against this, so the pipeline
# always stores its working folders inside the project folder itself,
# regardless of which machine/user account it runs under. An absolute
# path in the config (if someone ever wants one) is still honored as-is.
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

def _resolve_folder(path):
    return path if os.path.isabs(path) else os.path.join(BASE_DIR, path)

INPUT_FOLDER = _resolve_folder(CONFIG["input_folder"])
VALIDATION_SUCCESS_FOLDER = _resolve_folder(CONFIG["validation_success_folder"])
VALIDATION_FAILED_FOLDER = _resolve_folder(CONFIG["validation_failed_folder"])
DB_CONFIG = CONFIG["db_config"]

# Create output folders if they don't exist
def ensure_output_folders():
    for folder in [VALIDATION_SUCCESS_FOLDER, VALIDATION_FAILED_FOLDER]:
        if not os.path.exists(folder):
            os.makedirs(folder)
            print(f"Created folder: {folder}")

ensure_output_folders()

# constants for file processing

STATUS_RECEIVED = "RECEIVED"
STATUS_VALIDATED = "VALIDATED"
STATUS_FAILED = "FAILED"

#constants for error messages

ERR_FILENAME = (
    "Filename does not follow the required format. "
    "Expected: MART_<CUSTOMER|SALES|INVENTORY|RETURNS|PAYMENTS>_S###_YYYYMMDD.csv"
)
ERR_STORE_NOT_FOUND = "Store ID '{}' does not exist."
ERR_STORE_INACTIVE = "Store '{}' is inactive."
ERR_STORE_BEFORE_OPEN = "File date {} is before the store activation date {}."
ERR_STORE_AFTER_CLOSE = "File date {} is after the store closing date {}."
ERR_INVALID_DATE = "The date '{}' is not a valid calendar date."
ERR_FUTURE_DATE = "File date {} cannot be in the future."
ERR_EMPTY_FILE = "File '{}' is empty."
ERR_INVALID_HEADER = "File '{}' header is missing required columns for {}. Missing: {}."
ERR_INVALID_HEADER_SUGGEST = " Header appears closest to {} based on its columns."
ERR_NO_DATA_ROWS = "File '{}' contains no non-blank data rows."

VALID_FILE_TYPES = ("CUSTOMER", "SALES", "INVENTORY", "RETURNS", "PAYMENTS")
FILE_TYPES_REGEX = "|".join(VALID_FILE_TYPES)

FILENAME_PATTERN = re.compile(
    rf"^MART_(?P<file_type>{FILE_TYPES_REGEX})_(?P<store_id>S\d{{3}})_(?P<file_date>\d{{8}})\.csv$",
    re.IGNORECASE
)

# Load required headers from config
REQUIRED_HEADERS = {file_type: tuple(headers) for file_type, headers in CONFIG["required_headers"].items()}

# helper function to fingerprint a file's contents so the same file_name
# arriving again can be checked for actual changes rather than assumed to
# be an identical resubmission.
def compute_file_hash(file_path, chunk_size=65536):
    hasher = hashlib.sha256()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(chunk_size), b""):
            hasher.update(chunk)
    return hasher.hexdigest()

# helper function to move files after validation
def move_file_to_folder(file_path, destination_folder):
    try:
        if not os.path.exists(file_path):
            print(f"File not found, cannot move: {file_path}")
            return

        os.makedirs(destination_folder, exist_ok=True)

        destination_path = os.path.join(
            destination_folder,
            os.path.basename(file_path)
        )

        # overwrite existing file
        if os.path.exists(destination_path):
            os.remove(destination_path)

        shutil.move(file_path, destination_path)

        print(f"Moved -> {destination_path}")

    except Exception as e:
        print(f"ERROR moving file: {e}")

# helper function to log validation errors and update file status to FAILED in the database

def log_error_and_fail(cur, conn, file_id, file_name, reason, file_path=None, file_type=None):
    
    # Record a validation error for a file and update its status to FAILED.
    # Previous error entries are retained and new errors are appended to the log.
    #
    # record_data is stored as the same structured JSON shape
    # error_report.py / rule_messages.py expect for row-level (Stage 2)
    # violations — {"row_data": {...}, "violations": [...]}  — but scoped
    # to what's actually known at file-validation time (Stage 1 fails on
    # the whole file, not a row). No "violations" list is included here,
    # so error_report.py's create_excel() falls back to the plain-English
    # `reason` already stored in the error_message column, which is
    # exactly right for a file-level failure. row_data just gives
    # build_row_summary() something sensible to display (filename +
    # file_type, when file_type is already known at this point in
    # validation) instead of raw JSON leaking into the report.
    record_data = json.dumps({
        "row_data": {
            "file_name": file_name,
            "file_type": file_type,
        }
    })

    cur.execute(
        """
        INSERT INTO insightlens.etl_error_log (file_id, record_data, error_message)
        VALUES (%s, %s, %s)
        """,
        (file_id, record_data, reason)
    )

    cur.execute(
        """
        UPDATE insightlens.etl_file_info
        SET status=%s,
            updated_at=CURRENT_TIMESTAMP
        WHERE file_id=%s
        """,
        (STATUS_FAILED, file_id)
    )

    conn.commit()
    print(f"  FAILED : {reason}")


# to update the etl_file_info table with new information about the file being processed
def update_etl_file_info(
    cur,
    conn,
    file_id,
    file_type=None,
    file_size_kb=None,
    status=None,
    total_records=None,
    file_hash=None,
):
    cur.execute(
        """
        UPDATE insightlens.etl_file_info
        SET
            file_type = COALESCE(%s, file_type),
            file_size_kb = COALESCE(%s, file_size_kb),
            status = COALESCE(%s, status),
            total_records = COALESCE(%s, total_records),
            file_hash = COALESCE(%s, file_hash),
            updated_at = NOW()
        WHERE file_id = %s
        """,
        (
            file_type,
            file_size_kb,
            status,
            total_records,
            file_hash,
            file_id,
        ),
    )
    conn.commit()


#to retrieve the most recent entry for a given file name from the etl_file_info table
def get_existing_file_info(cur, file_name):
    cur.execute(
        """
        SELECT file_id, status, file_hash
        FROM insightlens.etl_file_info
        WHERE file_name = %s
        ORDER BY updated_at DESC
        LIMIT 1
        """,
        (file_name,),
    )
    return cur.fetchone()


#to insert a new record into the etl_file_info table when a new file is detected
def insert_etl_file_info(cur, conn, file_name, file_type, file_size_kb, file_hash=None):
    cur.execute(
        """
        INSERT INTO insightlens.etl_file_info
            (file_name, file_type, file_size_kb, file_received, updated_at, status, file_hash)
        VALUES (%s, %s, %s, NOW(), NOW(), %s, %s)
        RETURNING file_id
        """,
        (file_name, file_type, file_size_kb, STATUS_RECEIVED, file_hash),
    )
    file_id = cur.fetchone()[0]
    conn.commit()
    return file_id

def insert_etl_process_log(
    cur,
    conn,
    file_id,
    status="STARTED",
    message=None,
    start_time=None,
    end_time=None,
    records_success=0,
    records_failed=0,
    created_by=None,
    updated_by=None,
):
    """
    Creates a new ETL process log entry and returns process_id.
    """

    if file_id is None:
        raise ValueError("file_id is required for etl_process_log")

    start_time = start_time or datetime.now()

    cur.execute(
        """
        INSERT INTO insightlens.etl_process_log
        (
            file_id,
            start_time,
            end_time,
            records_success,
            records_failed,
            status,
            message,
            created_at,
            updated_at,
            created_by,
            updated_by
        )
        VALUES
        (
            %s,
            %s,
            %s,
            %s,
            %s,
            %s,
            %s,
            CURRENT_TIMESTAMP,
            CURRENT_TIMESTAMP,
            CURRENT_USER,
            CURRENT_USER
        )
        RETURNING process_id
        """,
        (
            file_id,
            start_time,
            end_time,
            records_success,
            records_failed,
            status,
            message
        ),
    )

    process_id = cur.fetchone()[0]
    conn.commit()

    return process_id

def update_etl_process_log_status(
    cur,
    conn,
    process_id,
    status,
    end_time=None,
    records_success=None,
    records_failed=None,
):
    cur.execute(
        """
        UPDATE insightlens.etl_process_log
        SET
            status = %s,
            end_time = COALESCE(%s,CURRENT_TIMESTAMP),
            records_success = COALESCE(%s, records_success),
            records_failed = COALESCE(%s, records_failed),
            updated_at = NOW(),
            updated_by = CURRENT_USER
        WHERE process_id = %s
        """,
        (
            status,
            end_time,
            records_success,
            records_failed,
            process_id,
        ),
    )
    conn.commit()

#to match header of the CSV file with the expected headers for each file type and suggest the closest match if there are missing columns
def find_best_header_match(header):
    normalized_header = {col.strip().lower() for col in header if col.strip()}
    best_type = None
    best_score = -1

    for file_type, expected in REQUIRED_HEADERS.items():
        expected_set = {col.lower() for col in expected}
        common = normalized_header & expected_set
        score = len(common)
        if score > best_score:
            best_score = score
            best_type = file_type

    return best_type

#to validate the CSV file for correct headers and non-empty data rows
def validate_csv_file(cur, conn, file_id, file_name, file_path, file_type):
    record_count = 0
    with open(file_path, newline="", encoding="utf-8-sig") as csvfile:
        reader = csv.reader(csvfile)
        try:
            header = next(reader)
        except StopIteration:
            log_error_and_fail(cur, conn, file_id, file_name, ERR_EMPTY_FILE.format(file_name), file_path, file_type=file_type)
            return False, None

        header = [col.strip() for col in header]
        if not any(header):
            log_error_and_fail(cur, conn, file_id, file_name, ERR_INVALID_HEADER.format(file_name, file_type, "header row is empty"), file_path, file_type=file_type)
            return False, None

        # Validate the header against the expected columns for the given file type
        expected = REQUIRED_HEADERS.get(file_type)
        if expected:
            normalized_header = [col.lower() for col in header]
            missing_columns = [col for col in expected if col.lower() not in normalized_header]
            if missing_columns:
                suggested_type = find_best_header_match(header)
                suggestion = ""
                if suggested_type and suggested_type != file_type:
                    suggestion = ERR_INVALID_HEADER_SUGGEST.format(suggested_type)

                log_error_and_fail(
                    cur,
                    conn,
                    file_id,
                    file_name,
                    ERR_INVALID_HEADER.format(file_name, file_type, ", ".join(missing_columns)) + suggestion,
                    file_path,
                    file_type=file_type,
                )
                return False, None

        for row in reader:
            if any(cell.strip() for cell in row):
                record_count += 1

    # If there are no non-blank data rows, log an error and mark the file as FAILED
    if record_count == 0:
        log_error_and_fail(cur, conn, file_id, file_name, ERR_NO_DATA_ROWS.format(file_name), file_path, file_type=file_type)
        return False, 0

    return True, record_count

#the actual processing of each file, including validation and database updates
def process_file(cur, conn, file_name, input_folder):
    file_id = None
    process_id = None
    file_name_upper = file_name.upper()
    # Defined up-front (not just after the filename-pattern match succeeds)
    # so the except block below can always safely pass it to
    # log_error_and_fail — it stays None for failures that happen before
    # file_type is ever determined (e.g. empty file, bad filename).
    file_type = None

    try:
        # Process a single file: validate its name, size, headers, and data rows, and update the database accordingly.
        file_path = os.path.join(input_folder, file_name)

        if not os.path.isfile(file_path):
            return None

        if not file_name.lower().endswith(".csv"):
            move_file_to_folder(file_path, VALIDATION_FAILED_FOLDER)
            print(f"  FAILED : Not a CSV file.")
            return None

        file_size_bytes = os.path.getsize(file_path)
        file_size_kb = round(file_size_bytes / 1024, 2)

        print(f"\nProcessing : {file_name}")

        file_hash = compute_file_hash(file_path)

        existing = get_existing_file_info(cur, file_name_upper)
        if existing:
            file_id, status, stored_hash = existing

            # FIX: previously this only checked status == STATUS_VALIDATED.
            # error_log_sync.py advances status to CHECKED once Stage 2 runs,
            # and load_log_sync.py advances it further to LOADED once Stage 3
            # runs — neither ever rolls the status back to VALIDATED. So on
            # any file that had already completed a full pipeline run, this
            # branch could never fire again on a hash-unchanged resubmission
            # — it was effectively dead code after the first successful run.
            # Treat VALIDATED/CHECKED/LOADED alike here: any of them means
            # "this file already went through Stage 1 successfully", which
            # is all this hash comparison is about.
            if status in (STATUS_VALIDATED, "CHECKED", "LOADED"):
                if stored_hash is not None and stored_hash == file_hash:
                    print("  Already VALIDATED, file unchanged (hash match). Skipping.")
                    move_file_to_folder(file_path, VALIDATION_SUCCESS_FOLDER)
                    return None
                print("  File content has changed since the last VALIDATED run (hash mismatch). Reprocessing.")

            if status == STATUS_FAILED:
                print("  Previously FAILED. Retrying...")

            update_etl_file_info(
                cur,
                conn,
                file_id,
                file_size_kb=file_size_kb,
                status=STATUS_RECEIVED,
                file_hash=file_hash,
            )
            print("  Status set to RECEIVED for retry.")
        else:
            file_id = insert_etl_file_info(cur, conn, file_name_upper, "UNKNOWN", file_size_kb, file_hash=file_hash)
            print("  New file detected. Status set to RECEIVED.")

        process_id = insert_etl_process_log(
            cur,
            conn,
            file_id=file_id,
            status="STARTED",
            message=f"Started validation for {file_name_upper}",
            records_success=0,
            records_failed=0,
        )

        if file_size_bytes == 0:
            log_error_and_fail(cur, conn, file_id, file_name_upper, ERR_EMPTY_FILE.format(file_name_upper), file_path)
            update_etl_process_log_status(cur, conn, process_id, "FAILED", records_success=0, records_failed=1)
            move_file_to_folder(file_path, VALIDATION_FAILED_FOLDER)
            return process_id

        # Validate the filename against the expected pattern and extract relevant components (file type, store ID, and file date)
        match = FILENAME_PATTERN.match(file_name_upper)
        if not match:
            log_error_and_fail(cur, conn, file_id, file_name_upper, ERR_FILENAME, file_path)
            update_etl_process_log_status(cur, conn, process_id, "FAILED", records_success=0, records_failed=1)
            move_file_to_folder(file_path,VALIDATION_FAILED_FOLDER)
            return process_id

        file_type = match.group("file_type").upper()
        store_id = match.group("store_id").upper()
        file_date = match.group("file_date")

        # Update the file type and size in the database for the current file being processed
        update_etl_file_info(cur, conn, file_id, file_type=file_type, file_size_kb=file_size_kb)

        is_valid, record_count = validate_csv_file(cur, conn, file_id, file_name_upper, file_path, file_type)
        if not is_valid:
            update_etl_process_log_status(cur, conn, process_id, "FAILED", records_success=0, records_failed=1)
            move_file_to_folder(file_path,VALIDATION_FAILED_FOLDER)
            print("  FAILED")
            return process_id
        
        # Validate the file date to ensure it is a valid calendar date and not in the future
        try:
            parsed_date = datetime.strptime(file_date, "%Y%m%d").date()
        except ValueError:
            log_error_and_fail(
                cur, conn, file_id, file_name_upper,
                ERR_INVALID_DATE.format(file_date), file_path, file_type=file_type
            )
            update_etl_process_log_status(cur, conn, process_id, "FAILED", records_success=0, records_failed=1)
            move_file_to_folder(file_path,VALIDATION_FAILED_FOLDER)
            return process_id

        if parsed_date > date.today():
            log_error_and_fail(
                cur, conn, file_id, file_name_upper,
                ERR_FUTURE_DATE.format(parsed_date), file_path, file_type=file_type
            )
            update_etl_process_log_status(cur, conn, process_id, "FAILED", records_success=0, records_failed=1)
            move_file_to_folder(file_path,VALIDATION_FAILED_FOLDER)
            return process_id

        # Stage 1: does the store exist at all (any effective-dated row)?
        cur.execute(
            """
            SELECT store_id, effective_from, effective_to, store_status, is_active
            FROM insightlens.dim_store
            WHERE store_id=%s
            ORDER BY effective_from DESC
            LIMIT 1
            """,
            (store_id,)
        )
        store = cur.fetchone()
        if store is None:
            log_error_and_fail(
                cur, conn, file_id, file_name_upper,
                ERR_STORE_NOT_FOUND.format(store_id), file_path, file_type=file_type
            )
            update_etl_process_log_status(cur, conn, process_id, "FAILED", records_success=0, records_failed=1)
            move_file_to_folder(file_path, VALIDATION_FAILED_FOLDER)
            return process_id

        _, effective_from, effective_to, store_status, is_active = store

        # Stage 2: is the store marked inactive/closed?
        if not store_status or not is_active:
            log_error_and_fail(
                cur, conn, file_id, file_name_upper,
                ERR_STORE_INACTIVE.format(store_id), file_path, file_type=file_type
            )
            update_etl_process_log_status(cur, conn, process_id, "FAILED", records_success=0, records_failed=1)
            move_file_to_folder(file_path, VALIDATION_FAILED_FOLDER)
            return process_id

        # Stage 3: is the file date before the store's activation date?
        if effective_from is not None and parsed_date < effective_from:
            log_error_and_fail(
                cur, conn, file_id, file_name_upper,
                ERR_STORE_BEFORE_OPEN.format(parsed_date, effective_from), file_path, file_type=file_type
            )
            update_etl_process_log_status(cur, conn, process_id, "FAILED", records_success=0, records_failed=1)
            move_file_to_folder(file_path, VALIDATION_FAILED_FOLDER)
            return process_id

        # Stage 4: is the file date after the store's closing date?
        if effective_to is not None and parsed_date > effective_to:
            log_error_and_fail(
                cur, conn, file_id, file_name_upper,
                ERR_STORE_AFTER_CLOSE.format(parsed_date, effective_to), file_path, file_type=file_type
            )
            update_etl_process_log_status(cur, conn, process_id, "FAILED", records_success=0, records_failed=1)
            move_file_to_folder(file_path, VALIDATION_FAILED_FOLDER)
            return process_id
    except Exception as e:
        conn.rollback()
        log_error_and_fail(cur, conn, file_id, file_name_upper, str(e), file_path, file_type=file_type)
        if process_id is not None:
            update_etl_process_log_status(cur, conn, process_id, "FAILED", records_success=0, records_failed=1)
        return process_id

    update_etl_file_info(cur, conn, file_id, status=STATUS_VALIDATED, total_records=record_count, file_hash=file_hash)
    update_etl_process_log_status(cur, conn, process_id, "VALIDATED", records_success=record_count, records_failed=0)
    print("  VALIDATED")
    move_file_to_folder(file_path, VALIDATION_SUCCESS_FOLDER)
    return process_id


# Main function to run the file validation process for all files in the specified input folder
def run_file_validation(input_folder=INPUT_FOLDER, db_config=DB_CONFIG):
    conn = psycopg2.connect(**db_config)
    cur = conn.cursor()
    process_ids = []

    try:
        for file_name in os.listdir(input_folder):
            try:
                process_id = process_file(cur, conn, file_name, input_folder)
                if process_id is not None:
                    process_ids.append(process_id)
            except Exception as e:
                print(f"Unexpected error while processing '{file_name}': {e}")
                continue
    finally:
        cur.close()
        conn.close()
        print("\n Validation completed.")

    return process_ids

# Function to trigger validation for a specific file when detected in the input folder
def trigger_validation_for_file(file_name, input_folder=INPUT_FOLDER, db_config=DB_CONFIG):
    conn = psycopg2.connect(**db_config)
    cur = conn.cursor()
    # Process the detected file and handle any exceptions that may occur during processing
    try:
        print(f"\n[TRIGGER] New file detected: {file_name}")
        process_id = process_file(cur, conn, file_name, input_folder)
    except Exception as e:
        print(f"Error processing file '{file_name}': {e}")
        process_id = None
    finally:
        cur.close()
        conn.close()

    return process_id

# Watcher function to monitor the input folder for new files and trigger validation when a new file is detected
def _watch_input_folder(input_folder, db_config):
    class ValidationEventHandler(FileSystemEventHandler):
        def on_created(self, event):
            if event.is_directory:
                return

            time.sleep(1)
            file_path = event.src_path
            file_name = os.path.basename(file_path)
            if not file_name.lower().endswith(".csv"):
                return

            trigger_validation_for_file(file_name, input_folder=input_folder, db_config=db_config)
    # Start the observer to watch for new files in the input folder
    observer = Observer()
    observer.schedule(ValidationEventHandler(), path=input_folder, recursive=False)
    observer.start()
    print("File watcher started in background. Waiting for new files...\n")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()
        print("\nFile watcher stopped.")
    observer.join()


# Entry point for the script to start the validation process, either in watch mode or one-time processing
def start_validation(input_folder=INPUT_FOLDER, db_config=DB_CONFIG, watch=False):
    print(f"Starting validation watcher for folder: {input_folder}")

    if not watch:
        return run_file_validation(input_folder=input_folder, db_config=db_config)
    # If watch mode is enabled, process existing files first and then start the watcher thread
    print("Processing existing files first...")
    run_file_validation(input_folder=input_folder, db_config=db_config)

    watcher_thread = threading.Thread(
        target=_watch_input_folder,
        args=(input_folder, db_config),
        daemon=True,
    )
    watcher_thread.start()

    return watcher_thread
