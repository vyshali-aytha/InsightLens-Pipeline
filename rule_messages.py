"""
Human-readable translations for InsightLens business-rule violations
(BR-01 .. BR-22).

Purpose
-------
etl_error_log.record_data stores a structured JSON blob per rejected row,
e.g.:

    {
      "source_table": "FACT_INVENTORY",
      "primary_key": {"inventory_id": "I0001"},
      "row_data": {...},
      "violations": [
        {"rule_id": "BR-02", "column": "inventory_id", "value": "I0001",
         "message": "Duplicate value (first occurrence retained as canonical)"}
      ]
    }

Rule IDs (BR-01, BR-02, ...) and raw validator messages are internal
implementation detail and should never be shown to a business user reading
the error report. This module turns each violation into a single,
plain-English sentence, and turns row_data into a flat, comma-separated
view of the record with no JSON/keys visible.
"""

# ---------------------------------------------------------------------------
# Friendly labels for raw DB column names. Anything not listed here falls
# back to a Title Case version of the column name (e.g. "unit_price" ->
# "Unit Price"), so new columns never break this — they just look slightly
# less polished until added here.
# ---------------------------------------------------------------------------
COLUMN_LABELS = {
    "transaction_id": "Transaction ID",
    "customer_key": "Customer",
    "customer_id": "Customer ID",
    "customer_name": "Customer Name",
    "product_key": "Product",
    "product_id": "Product ID",
    "product_name": "Product Name",
    "store_key": "Store",
    "store_id": "Store ID",
    "store_name": "Store Name",
    "date_key": "Date",
    "full_date": "Date",
    "inventory_id": "Inventory ID",
    "return_id": "Return ID",
    "payment_id": "Payment ID",
    "city": "City",
    "state": "State",
    "email": "Email",
    "join_date": "Join Date",
    "created_at": "Created Date",
    "category": "Category",
    "unit_price": "Unit Price",
    "store_status": "Store Status",
    "day": "Day",
    "month": "Month",
    "quarter": "Quarter",
    "year": "Year",
    "file_id": "File ID",
    "error_id": "Error ID",
    "process_id": "Process ID",
    "stock_capacity": "Stock Capacity",
    "reorder_level": "Reorder Level",
    "available_stock": "Available Stock",
    "inventory_status": "Inventory Status",
    "effective_from": "Effective From Date",
    "effective_to": "Effective To Date",
    "mobile": "Mobile Number",
    "phone": "Phone Number",
}


def humanize_column(column):
    """Turn a raw DB column name into a business-friendly label."""
    if not column:
        return "This field"
    return COLUMN_LABELS.get(column, column.replace("_", " ").title())


def _fmt(value):
    """Render a violation value for display, handling None/blank cleanly."""
    if value is None or value == "":
        return "(blank)"
    return str(value)


# ---------------------------------------------------------------------------
# One formatter per rule. Each takes (friendly_column_label, raw_value) and
# returns the sentence shown to the business user. Keep these free of rule
# IDs, function names, or any other internal/technical wording.
# ---------------------------------------------------------------------------
RULE_MESSAGES = {
    "BR-01": lambda c, v: f"{c} is missing. This field is required and cannot be left blank.",
    "BR-02": lambda c, v: f"{c} '{_fmt(v)}' is a duplicate. The first record with this value was kept as the valid one, and this record was rejected.",
    "BR-03": lambda c, v: f"{c} value '{_fmt(v)}' is not a valid date.",
    "BR-04": lambda c, v: f"{c} value '{_fmt(v)}' is a future date, which is not allowed.",
    "BR-05": lambda c, v: f"{c} value '{_fmt(v)}' comes before a related date it is required to be on or after.",
    "BR-06": lambda c, v: f"{c} value '{_fmt(v)}' does not match any existing record it should be linked to.",
    "BR-07": lambda c, v: f"The store linked to this record ({c.lower()} '{_fmt(v)}') is currently inactive, so this record cannot be processed.",
    "BR-08": lambda c, v: f"{c} value '{_fmt(v)}' is not one of the allowed values for this field.",
    "BR-09": lambda c, v: f"{c} value '{_fmt(v)}' is negative. This field must be zero or greater.",
    "BR-10": lambda c, v: f"{c} value '{_fmt(v)}' must be greater than zero.",
    "BR-11": lambda c, v: f"{c} value '{_fmt(v)}' must be a whole number, without decimals.",
    "BR-12": lambda c, v: f"{c} value '{_fmt(v)}' is higher than the related value it is not allowed to exceed.",
    "BR-13": lambda c, v: f"{c} value '{_fmt(v)}' does not match the value expected based on other fields in this record.",
    "BR-14": lambda c, v: f"{c} value '{_fmt(v)}' does not match the corresponding value on the linked record.",
    "BR-15": lambda c, v: f"{c} value '{_fmt(v)}' is not a valid email address.",
    "BR-16": lambda c, v: f"{c} value '{_fmt(v)}' should contain digits only.",
    "BR-17": lambda c, v: f"{c} value '{_fmt(v)}' does not have the required number of characters.",
    "BR-18": lambda c, v: f"{c} value '{_fmt(v)}' is longer than the maximum allowed length.",
    "BR-19": lambda c, v: f"{c} value '{_fmt(v)}' contains characters that are not allowed (only letters, numbers, and spaces are permitted).",
    "BR-20": lambda c, v: f"{c} is missing, but it is required for this type of record.",
    "BR-21": lambda c, v: f"{c} value '{_fmt(v)}' was not found in the expected reference list.",
    "BR-22": lambda c, v: "This row has a different number of columns than expected, so it could not be read correctly.",

    # ------------------------------------------------------------------
    # Non-BR violations: these come from later pipeline stages (e.g. fact
    # table load), not the BR-01..22 validation stage, so they use their
    # own rule_id naming (e.g. "STAGE3-KEY-RESOLUTION") rather than "BR-xx".
    # ------------------------------------------------------------------
    "STAGE3-KEY-RESOLUTION": lambda c, v: f"{c} value '{_fmt(v)}' could not be matched to an existing record, so this row was not loaded.",
    "STAGE3-CDC-DUPLICATE": lambda c, v: f"{c} value '{_fmt(v)}' already exists in the warehouse, so this row was not loaded again.",
}


def humanize_violation(violation):
    """
    Convert one violation dict into a single business-friendly sentence,
    with no rule codes and no raw validator wording.
    """
    rule_id = (violation.get("rule_id") or "").strip().upper()
    column = violation.get("column")
    value = violation.get("value")
    label = humanize_column(column)

    formatter = RULE_MESSAGES.get(rule_id)
    if formatter:
        return formatter(label, value)

    # Defensive fallback for any rule not (yet) mapped above, so a new rule
    # ID never breaks the report or leaks a raw "[BR-xx]" code. It still
    # strips the code and just keeps the descriptive tail of the message.
    raw = violation.get("message") or "This record failed a validation check."
    return f"{label}: {raw}" if column else raw


def build_error_message(record_data):
    """
    Build the full, human-readable error message for one rejected row,
    covering every violation recorded against it (a row can fail more
    than one rule at once).
    """
    violations = (record_data or {}).get("violations") or []
    if not violations:
        return "This record failed validation."
    sentences = [humanize_violation(v) for v in violations]
    if len(sentences) == 1:
        return sentences[0]
    # Number them only when there's more than one violation, so the common
    # single-violation case still reads as a plain sentence.
    return "\n".join(f"{i}. {s}" for i, s in enumerate(sentences, start=1))


def build_row_summary(record_data):
    """
    Build the plain, comma-separated view of the rejected row's data
    (values only, in column order) — no JSON, no internal keys, e.g.:
    "I0001, PRD001, S001, 07-07-2026, 100, 10, 50, IN_STOCK"
    """
    row_data = (record_data or {}).get("row_data") or {}
    return ", ".join(_fmt(v) for v in row_data.values())
