import os
import sys
import json
import time
import logging
from pathlib import Path

# -------------------------------
# Self-locate
# -------------------------------
# This watcher is meant to live INSIDE the pipeline folder itself, right
# next to main_pipeline.py, file_validation.py and validation_config.json.
# Everything below is resolved relative to THIS folder, so the whole
# pipeline folder can be moved, renamed, or copied anywhere (a different
# machine, a different drive, a client's laptop, whatever) and the watcher
# will still find its config and its sibling modules correctly, with zero
# path edits.
SCRIPT_DIR = Path(__file__).resolve().parent

if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

# main_pipeline.py (and file_validation.py, which it imports) live in this
# same folder, so this is now a plain sibling import rather than the old
# `insightlens_pipeline.main_pipeline` dotted/package import.
import main_pipeline as pipeline  # noqa: E402  (import must follow sys.path setup)

# -------------------------------
# Load validation_config.json (must sit next to this script)
# -------------------------------
CONFIG_PATH = SCRIPT_DIR / "validation_config.json"

if not CONFIG_PATH.exists():
    raise FileNotFoundError(
        f"validation_config.json not found at {CONFIG_PATH}. "
        "It must live in the same folder as watcher.py."
    )

with CONFIG_PATH.open("r", encoding="utf-8") as fh:
    cfg = json.load(fh)


def _resolve(base: Path, value):
    """Resolve a config value against SCRIPT_DIR unless it's already absolute."""
    if value is None:
        return None
    p = Path(value)
    return p if p.is_absolute() else (base / p)


def _get_path(cfg: dict, keys, label: str) -> Path:
    """Look up the first matching key (several aliases supported) and
    resolve it relative to SCRIPT_DIR."""
    for k in keys:
        if k in cfg and cfg[k]:
            return _resolve(SCRIPT_DIR, cfg[k])
    raise KeyError(
        f"Could not find a '{label}' folder in validation_config.json. "
        f"Looked for these keys: {keys}. "
        "Add one of these keys to the config, or tell me the actual key "
        "name so I can adjust the list."
    )


# NOTE: key names below are guesses based on common naming in this project
# (input / success / fail). If your validation_config.json uses different
# key names, just add them to the relevant list (or tell me what they are
# and I'll wire them in directly).
INPUT_FOLDER = _get_path(
    cfg,
    ["input_folder", "watcher_input", "input"],
    "input",
)
SUCCESS_FOLDER = _get_path(
    cfg,
    ["validation_success_folder"],
    "success",
)
FAIL_FOLDER = _get_path(
    cfg,
    ["validation_failed_folder"],
    "fail",
)
LOG_FOLDER = _resolve(SCRIPT_DIR, cfg.get("log_folder", "logs"))

for folder in (INPUT_FOLDER, SUCCESS_FOLDER, FAIL_FOLDER, LOG_FOLDER):
    folder.mkdir(parents=True, exist_ok=True)

# -------------------------------
# Logging
# -------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FOLDER / "pipeline.log"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger(__name__)

# Safety net only: file_validation.py is expected to move every file it
# touches out of INPUT_FOLDER into SUCCESS_FOLDER or FAIL_FOLDER as part of
# pipeline.main(). This set just prevents an infinite reprocessing loop if
# some file is ever left behind (e.g. a file it couldn't parse at all).
processed_files = set()

logger.info("=" * 60)
logger.info("InsightLens File Watcher Started")
logger.info(f"Script folder   : {SCRIPT_DIR}")
logger.info(f"Input folder    : {INPUT_FOLDER.resolve()}")
logger.info(f"Success folder  : {SUCCESS_FOLDER.resolve()}")
logger.info(f"Fail folder     : {FAIL_FOLDER.resolve()}")
logger.info("=" * 60)

# -------------------------------
# Watcher Loop
# -------------------------------
while True:

    try:
        csv_files = sorted(INPUT_FOLDER.glob("*.csv"))
        new_files = [f for f in csv_files if f.name not in processed_files]

        if new_files:
            names = ", ".join(f.name for f in new_files)
            logger.info(f"New file(s) detected: {names}")

            # main_pipeline.main() validates + processes the ENTIRE input
            # folder as one batch (duplicate/FK checks and other
            # business rules need to see the whole batch at once), and
            # file_validation.py already moves each file into
            # SUCCESS_FOLDER or FAIL_FOLDER internally as part of that
            # run. So there's no separate copy/stage/move step needed
            # here anymore — we just trigger the run.
            logger.info(f"Running InsightLens pipeline for {len(new_files)} new file(s)...")
            try:
                pipeline.main()
                logger.info("Pipeline run completed successfully.")
            except Exception:
                logger.exception("Pipeline run raised an error.")

            # Mark these as handled either way, so a file that somehow
            # didn't get moved out of INPUT_FOLDER isn't reprocessed
            # forever.
            for f in new_files:
                processed_files.add(f.name)

    except Exception:
        logger.exception("Unexpected error in watcher loop.")

    time.sleep(1)
    