-- Run once, before Stage 3 goes live.
-- Mirrors the source_transaction_id / source_payment_id pattern already
-- applied to fact_sales / dim_payment: fact_inventory.inventory_id is
-- BIGSERIAL (DB-generated), so the CSV's own inventory_id can't be used
-- directly as an idempotency / dedup key. This closes that gap the same way.

SET search_path TO insightlens;

ALTER TABLE fact_inventory
ADD COLUMN source_inventory_id VARCHAR(30) UNIQUE;
