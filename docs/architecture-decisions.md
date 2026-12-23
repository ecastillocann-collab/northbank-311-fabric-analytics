# Architecture Decisions & FinOps Trade-Offs

This note explains the platform and engineering choices behind Northbank 311. Every figure below comes from files in this repository: the [README](../README.md), the PySpark notebook [`fabric/Northbank311_Run.ipynb`](../fabric/Northbank311_Run.ipynb), the setup notes in [`fabric/pipeline.md`](../fabric/pipeline.md), the review queries in [`sql/Review.sql`](../sql/Review.sql), and the published aggregates in `data/`.

## 1. Why Microsoft Fabric F2 with a OneLake Lakehouse

**What was built.** A Fabric **F2** capacity in **Canada East**, a OneLake Lakehouse holding bronze files and Delta tables, a PySpark notebook that applies Delta Lake `MERGE`, a Fabric Data Factory pipeline that reruns the notebook in verification mode, and a Lakehouse SQL analytics endpoint (T-SQL) feeding a Power BI project (PBIP).

**Why F2.** The workload is a batch reconciliation of 1,000,000 service requests. The README records that the FULL run processed all 1,000,000 requests through ingestion, validation, merges, monthly aggregation, and checks: a full run measured at about 83 seconds on F2 capacity. The notebook also sets `spark.sql.shuffle.partitions` to 8, which suits a small batch. A capacity sized for large concurrent enterprise workloads, such as F64, would sit mostly idle for a job of this size and duration. F2 is the smallest Fabric capacity SKU, and it was enough to run the full pipeline, the verification pipeline, and the failure drill.

**Cost discipline on F2.**
- Fabric capacity is billed for provisioned capacity, not per query, so the main cost lever is keeping the capacity running only while it is needed. The setup notes say to stop the completed interactive session to release resources before running the pipeline, and they warn that cloud usage can incur costs.
- The project uses one dedicated workspace and a fresh Lakehouse. The notebook refuses to run if it finds existing objects without its project marker, which prevents accidental writes into someone else's tables.
- `FULL` rebuilds only this project's four tables (`nb311_silver`, `nb311_rejects`, `nb311_checks`, `nb311_gold`) and writes files under `Files/nb311_fast`. The notes say not to run concurrent copies.
- The repository does not record capacity metrics or a billing figure, so this note makes no claim about measured spend.

**Why not raw SQL Server.** A SQL Server database could store and aggregate the records. The Fabric design was chosen because the problem needs more than storage:
- Raw extracts are kept as files in bronze and checked against expected SHA-256 hashes before parsing.
- Validation, deduplication, and newest-revision selection run in PySpark across the extracts.
- Delta Lake provides conditional `MERGE` upserts with transaction log history on the same storage that the SQL endpoint and Power BI read.
- Orchestration (Data Factory), engineering (notebook), SQL review, and reporting (Power BI) live in one workspace instead of separate servers and tools.

The trade-off is that Fabric adds a capacity to manage, and the notebook depends on a Fabric Spark runtime. To keep results reproducible across runtimes, each generated extract is pinned to an expected SHA-256 hash, and `tools/generate.py` can regenerate the extracts locally with NumPy 2.3.5.

## 2. How Delta Lake merges reconcile the 4,000 late March closures without double-counting

**The problem.** Extract C contains 4,000 requests whose closures took effect in March 2026 but were reported later. Each is an update to a request that already exists in `nb311_silver`, with a higher revision number. A plain append would create a second row for each request and count it twice.

**The mechanism** (`merge_batch` in the notebook):

```python
(DeltaTable.forName(spark, "nb311_silver").alias("t")
 .merge(frame.alias("s"), "s.request_id=t.request_id")
 .whenMatchedUpdateAll(condition="s.revision>t.revision")
 .whenNotMatchedInsertAll().execute())
```

- The merge matches on `request_id`, so each request keeps exactly one row.
- A matched row is updated only when the incoming revision is newer. An older or equal revision cannot overwrite newer data.
- An unmatched row is inserted.

Before the merge, each batch is reduced to one row per `request_id`: exact duplicates are removed with `distinct()`, and the highest revision within the batch is kept with a window ordered by revision descending.

**Proof of idempotency.** After applying C, the notebook records a fingerprint of `nb311_silver`: row count, sum of revisions, count of closed requests, and a row checksum (`xxhash64`). It then merges C a second time and asserts that the fingerprint is unchanged and the row count is still 1,000,000. Replaying the correction batch changed nothing.

**Counting closures in the right month.** The monthly aggregation counts a closure in the month of its `closed` date, not the month the record arrived. The revised March balance reconciles: 19,155 open at the end of February + 46,630 March intake − 50,535 March closures = 15,250 open at March 31.

**Keeping the earlier view.** Releases A, B, and C are stored side by side in `nb311_gold` (4,800 rows). Release C revises the current request state in `nb311_silver`, but the published aggregates for B remain available, so the initial and corrected March figures can be compared directly. Any total is calculated after selecting one release.

| Citywide measure at March 31, 2026 | Release B | Release C | Change |
|---|---:|---:|---:|
| March intake | 46,630 | 46,630 | 0 |
| March closures | 46,535 | 50,535 | +4,000 |
| Open at month end | 19,250 | 15,250 | −4,000 |
| Open for 30+ days | 4,029 | 3,119 | −910 |
| Urgent and open for 30+ days | 175 | 145 | −30 |

## 3. Why quarantine invalid records in `nb311_rejects`

**The gate.** Before any merge, each source row is classified (`load_batch`):
- `key`: missing, non-numeric, or non-positive `request_id` or revision
- `invalid_date`: an opened date that cannot be parsed, or a closed value that cannot be parsed as a date
- `reversed_dates`: closed before opened
- `priority`: missing or not `P1` or `P2`

Invalid rows go to `nb311_rejects` with their reason and source batch. Valid rows continue.

**What was isolated.** 36 invalid records: 4 of each reason (`priority`, `invalid_date`, `reversed_dates`) in each of batches A, B, and C. The notebook asserts exactly that breakdown.

**Why quarantine beats silent drops.**
- **Auditability.** A dropped row disappears. A quarantined row keeps its original values, its reason, and its source batch, so a data steward can see what was rejected and why.
- **Expected counts.** Because the rejects are stored, the run can assert the expected count and breakdown instead of assuming the filter behaved.
- **Threshold control.** `gate(n, limit)` stops publication when rejects exceed a configured limit. FULL allows up to 12 rejects per batch. The optional `FAIL_C` mode sets the limit to 0 for batch C and stops before the merge, which drills a real pipeline failure. FULL also confirms that the zero-tolerance gate would have rejected C.
- **Separation of concerns.** Exact duplicates and outdated revisions are handled separately from malformed records, so normal correction traffic is not counted as bad data.

## 4. Verification layers

| Layer | What it checks |
|---|---|
| Source integrity | Each extract matches its expected SHA-256 hash before and after the bronze copy |
| Data-quality gate | 36 rejects isolated; per-batch threshold enforced |
| Candidate counts | Selected rows per batch equal A 450,000, B 563,361, C 4,000 |
| Backlog balance | Every month in every release satisfies opening backlog + intake − closures = closing backlog; final-month totals asserted for A, B, and C |
| Idempotency | Replaying C leaves count, revision sum, closure count, and row checksum unchanged |
| Published tables | 1,000,000 distinct IDs in silver, 36 rejects, release month counts A 12, B 24, C 24, Eastbank Roads leads revised aged backlog at 1,239 |
| Orchestrated verification | Data Factory notebook activity reruns the notebook in `VERIFY` mode against published tables |
| Local verification | `tests/verify.py` reruns the review SQL in SQLite: `PASS \| 24 months \| 40 teams \| 1,000,000 requests \| 15,250 open \| 3,119 aged` |
| SQL review | `sql/Review.sql` checks district balances, duplicate keys, and boundary rules: a request open exactly 30 days counts as aged, and a request closed on month end is not open |

## 5. Real-world operational transfer

**Why the data is synthetic.** Northbank is a fictional city, and all records are generated with a fixed NumPy seed. That choice was deliberate: it makes every result exactly reproducible, lets the generator inject known defects, and avoids publishing any real resident or case data. The cost is that the data was designed, not observed. The generator deliberately gives selected teams longer waits so the ranking has a clear signal, and the records count requests without measuring the labour each one takes. The decision note says this directly.

**What the synthetic data was built to mirror.** The extracts reproduce failure modes that public-sector casework systems deal with routinely:
- **Late-reported closures.** 4,000 closures effective in March arrive in a later batch, which is how field crews and downstream systems often report completed work.
- **Duplicate deliveries.** Each extract repeats some of its own rows (1,000 in A and B, 100 in C), and C includes 50 older-revision copies.
- **Malformed records.** Each batch includes impossible dates (`2025-02-30`), closures dated before opening (`2001-01-01`), and invalid priorities (`P9`).
- **Backlog aging and prioritization.** Open work is aged in calendar days, the 30-day aged threshold has explicit boundary rules, and urgent (P1) work is tracked separately from routine (P2) work.
- **Crew allocation.** The output is a staffing decision: one additional crew to Eastbank Roads for a 90-day pilot, with a weekly evaluation plan.

**How the pattern transfers.**
- **Live municipal 311 feeds.** Open 311 datasets, such as those published by Toronto and New York City, carry request IDs, opened and closed dates, service categories, and geography or district fields. The same medallion flow applies: land raw extracts in bronze with integrity checks, validate and quarantine bad rows, keep the newest revision per request with a conditional Delta `MERGE`, publish monthly backlog aggregates by release, and report in Power BI. A live feed would add source-specific mapping, such as status codes, category taxonomies, and update timestamps, but it would not change the reconciliation pattern.
- **Public-sector caseload operations.** Arbitration, adjudication, and other case-tracking settings face the same questions: how many cases are open, how old they are, which were closed but recorded late, and where added capacity would clear the largest aged backlog. The backlog balance check, aged-case rules, release versioning, and before-and-after correction comparison carry over directly.

## 6. Summary

| Decision | Choice | Reason |
|---|---|---|
| Platform | Microsoft Fabric F2, Canada East, OneLake Lakehouse | Full run measured at about 83 seconds on F2 capacity across 1,000,000 rows; smallest capacity SKU fits the workload |
| Processing | PySpark with Delta Lake `MERGE` | Conditional upserts on `request_id` by newer revision |
| Late corrections | Revision-aware merge plus release versioning | 4,000 late closures applied once, without duplicates, with B preserved for comparison |
| Bad records | `nb311_rejects` quarantine with thresholds | 36 invalid rows kept for audit; configurable stop and `FAIL_C` drill |
| Verification | Notebook assertions, Data Factory `VERIFY`, T-SQL review, local `tests/verify.py` | Results checked at every layer, and reproducible without a cloud account |
