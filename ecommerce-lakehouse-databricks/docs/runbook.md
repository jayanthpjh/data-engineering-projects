# Runbook — E-Commerce Lakehouse

Operational reference + the real incident log from building this. Check here
first when something breaks.

## Quick reference
| Symptom | Likely cause | First move |
|---|---|---|
| Stream reprocesses everything | checkpoint deleted/moved | restore checkpoint path in `conf/pipeline_config.yaml`; never delete `_checkpoints` |
| New clickstream field missing in bronze | schema evolution didn't trigger | check `cloudFiles.schemaLocation`; confirm `schemaEvolutionMode=addNewColumns`; the value is likely in `_rescued_data` |
| `silver.orders` double-counts | MERGE key wrong or dedup skipped | verify `row_number` dedup ran and merge key is `order_id` |
| Deleted order still present | `op='D'` not handled | confirm `whenMatchedDelete(condition="s.op='D'")` |
| CDC rerun changes counts | not idempotent | check the `_updated_ts` high-watermark filter |
| DQ gate fails on rescued rate | upstream schema drift | query `bronze.clickstream_events WHERE _rescued_data IS NOT NULL` |
| Airflow task can't reach Databricks | connection/token | verify `databricks_default` conn + PAT not expired |

## Incident log

### INC-1 — Stream re-ingested all files after a "cleanup"
**Symptom:** row counts doubled overnight.
**Cause:** the `_checkpoints` folder was deleted during storage tidy-up, so
Auto Loader lost its file-tracking state and reprocessed everything.
**Fix:** restore from Delta time travel / dedup bronze on `event_id`; treat
checkpoint paths as sacred (now gitignored + documented).
**Prevention:** `event_id` uniqueness DQ check; checkpoint paths centralized in
config.

### INC-2 — Orders delete didn't apply
**Symptom:** a cancelled order kept showing in `gold.daily_sales`.
**Cause:** first MERGE version only had matched-update / not-matched-insert; no
delete clause, so `op='D'` rows updated status to CANCELLED but the gold filter
was on a stale build.
**Fix:** added `whenMatchedDelete(condition="s.op='D'")`; rebuilt gold.
**Prevention:** DQ reconciliation of silver current-count vs. net changes.

### INC-3 — Duplicate order in silver after a busy day
**Symptom:** two rows for one `order_id`.
**Cause:** the change feed carried multiple changes for that order in one batch;
the early version merged all of them, and ordering was non-deterministic.
**Fix:** dedup-to-latest via `row_number()` over `_change_ts` before MERGE.
**Prevention:** unit test with a multi-change batch (o_5001 in the sample).

### INC-4 — Schema drift (the Phase 8 incident)
**Symptom:** analyst noticed a new `ab_variant` dimension "missing".
**Cause:** web team added `device` / `ab_variant`; also sent
`cart_value="not_a_number"`.
**Detection:** `clickstream_rescued_rate` climbed; nothing was dropped.
**Fix:** evolved columns auto-added; projected them into silver; bad value left
in `_rescued_data` for follow-up. Backfilled from bronze.
**Prevention:** rescued-rate alarm (Phase 7) + this runbook entry.
