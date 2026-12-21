# Reproducing the Fabric workflow

Use a dedicated test workspace with active Fabric capacity. Cloud usage can incur costs. The repository contains a portable notebook and setup notes. The workspace, capacity and pipeline must be configured in your own environment.

## Initial load

1. Create a fresh Lakehouse. Import Northbank311_Run.ipynb into the workspace and attach the Lakehouse as the notebook default.
2. Keep the PySpark language and the parameter cell with mode set to FULL. Run all cells once. FULL rebuilds this project's four tables and writes files under Files/nb311_fast. Do not run concurrent copies.
3. Confirm the final PASS line reports 1,000,000 IDs, 36 rejects and three releases. Stop the completed interactive session to release resources before running the pipeline.

If a runtime produces different file hashes, use Python with NumPy 2.3.5 in a fresh local copy. Run `python tools/generate.py` and place the generated data/A.csv, B.csv and C.csv in Files/nb311_fast/landing. These large synthetic files are excluded from version control.

## Verification pipeline

Create a pipeline and add a Notebook activity. Select your own workspace and imported notebook. Configure exactly one string base parameter named `mode` with value `VERIFY`. If the parameter was populated automatically, edit its value. Save, validate and run once. Confirm that the pipeline and its child notebook both succeed. Check the notebook output to confirm the mode.

| Mode | Effect |
|---|---|
| FULL | Builds releases A, B and C, tests the rejection threshold and replays C. |
| VERIFY | Checks the existing tables and rewrites the aggregate CSV export. |
| FAIL_C | Optional failure drill after FULL. A zero-reject threshold stops the batch before the merge. |

## Data contract

- **A** covers the first 12 months and 450,000 unique requests.
- **B** extends the history to 24 months and one million unique requests.
- **C** updates 4,000 existing requests and retains B for comparison.
- A request is open at month end when it has opened and has no closure on or before that date. Age is measured in calendar days. P1 means urgent and P2 means routine.

The four Delta tables are nb311_silver (current request revisions), nb311_rejects (invalid source rows), nb311_checks (batch controls) and nb311_gold (reporting aggregates).

Download Files/nb311_fast/nb311_gold.csv to a separate folder to compare a run with the bundled results. From the repository root, run `python tests/verify.py /path/to/export.csv`. Keep private exports outside this repository.
