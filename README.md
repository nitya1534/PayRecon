# PayRecon v2 | Selective recovery

**Can you tell a missing bank file from a missing settlement?** This local Python and SQL project simulates merchant orders, gateway captures and bank statements. It recovers verified data from a backup, records how decisions changed and routes unresolved discrepancies to a review queue. All inputs are synthetic. No external accounts, customer data or money movement are involved.

## Run your first demo

Use Python 3.11 or newer with SQLite. There are no packages to install. Extract the ZIP, open the folder containing `main.py` in VS Code and open a terminal there. On Windows, use `py` instead of `python` if needed.

```powershell
python --version
python main.py demo --out runs/demo
python main.py trace runs/demo TX-0000059
python main.py trace runs/demo TX-0000019
python -m unittest discover -s tests -v
```

Open `runs/demo/report.html` in your browser. Select **Recovery log** to see why each file failed, then **Exceptions** to filter unresolved cases. The HTML is an offline snapshot. The complete export is `runs/demo/exceptions.csv`. Reopen or refresh the report after each new run. For another fresh demo, omit `--out` to get a unique folder. No existing workspace is overwritten by the generator.

### The two payments to show in an interview

At noon, both transactions depend on a missing bank statement. An absent bank row means little until the statement arrives. The engine checks the archive file against the expected SHA-256 digest and loads it in a transaction. Then the two payments diverge.

| Transaction | Gross | Fee | Expected net | Evidence after recovery | Decision |
|---|---:|---:|---:|---|---|
| TX-0000059 | ₹10,233.00 | ₹204.66 | ₹10,028.34 | Bank reference B58 pays exactly the expected amount | Matched |
| TX-0000019 | ₹8,379.00 | ₹167.58 | ₹8,211.42 | Statement recovered, deadline passed, still no bank reference | Review as overdue |

Try `python main.py trace runs/demo TX-0000027` for a third case. Two identical gateway events count once. The payment is still within its deadline and matches when the delayed statement arrives.

## What actually ran

Default fixture, 10,000 distinct transaction IDs, seed 42. The clock is simulated in UTC. No need to wait six hours.

| Stage | Files loaded | Matched | Source gap | Waiting | Review |
|---|---:|---:|---:|---:|---:|
| 1. Inspect at noon | 20 | 8,610 | 980 | 90 | 320 |
| 2. Recover at noon | 2 | 9,570 | 0 | 90 | 340 |
| 3. Load the delayed statement at 18:00 | 1 | 9,620 | 0 | 40 | 340 |
| 4. Replay at 18:00 | 0 | 9,620 | 0 | 40 | 340 |

Of the 980 source gaps, 960 resolved to matches and 20 became overdue. The other 50 new matches came from the delayed statement. These outcomes reflect deliberately injected faults. A match rate measures how many IDs agreed in this fixture. It does not measure model accuracy or commercial impact.

## Architecture

```mermaid
flowchart TD
    O[Orders CSV] --> V[Verify file and validate schema]
    G[Gateway JSONL] --> V
    B[Bank CSV files] --> V
    V -->|Invalid or missing| A[Check archive once]
    A -->|Verified| D[SQLite source tables]
    A -->|Unverified bank file| U[Record a source gap]
    V -->|Valid| D
    D --> R[Deduplicate and reconcile in SQL]
    U --> R
    R --> H[Results and decision history]
    H --> Q[Exception CSV]
    H --> T[Offline report and trace command]
```

### How it works

1. **Generate.** `payrecon/fixtures.py` creates a reference archive and a delivery inbox. The manifest lists the expected kind, arrival time and digest of each file. One inbox file is missing and one is damaged. The late file is present on disk but becomes eligible only at its configured time.
2. **Ingest.** `payrecon/engine.py` checks the manifest, validates each file and inserts it under a SQLite savepoint. If a row fails validation, all earlier rows in that file roll back. Each missing or rejected inbox file gets one archive attempt per repair-enabled run. A failed backup leaves a source gap. Loss of the order or gateway feed aborts the entire run.
3. **Reconcile.** `sql/reconcile.sql` creates one row per ID from the union of all sources. It collapses exact gateway repeats, flags conflicting event IDs and aggregates bank rows before joining, avoiding row multiplication. Distinct captures and multiple bank references go to review even when amounts coincide.
4. **Record.** A single commit publishes the ingestion ledger, audit events, current results and history. History records the initial decision and subsequent status or amount changes. The replay hash covers every result column in sorted ID order. Run timestamps and audit rows are excluded.
5. **Inspect.** `payrecon/report.py` creates a searchable HTML view of up to 100 cases per reason plus the complete CSV. `payrecon/trace.py` reads the underlying evidence for any transaction. Try the queries in `sql/investigate.sql` against the generated `payrecon.db`.

### Data contract

| Source | Grain | Fields |
|---|---|---|
| orders.csv | One row per order | txn, gross, fee, refund, due, batch |
| gateway.jsonl | One capture snapshot per delivery | event, txn, gross, refund |
| bank_00.csv through bank_19.csv and late.csv | One row per settlement reference | reference, txn, net |

Money values in SQLite, traces and CSV are **integer paise**. The report displays rupees. The example assumes one successful capture and one settlement per order. Expected net equals gross less the order fee and recorded refund. The synthetic generator uses a fixed 2% fee and includes partial refunds. These assumptions are specific to this demo.

SQL assigns one primary reason per ID. It checks order and gateway issues first, then bank availability, deadline and amount. A missing late supplement conservatively blocks bank-dependent matches while its contents are unknown. Review the raw rows with `trace` to see any additional issues.

## Build it up yourself

Run these separately to observe the state after each stage. Use a fresh directory name.

```powershell
python main.py generate --out runs/lab
python main.py run runs/lab --as-of 2026-01-10T12:00:00Z --no-repair
python main.py run runs/lab --as-of 2026-01-10T12:00:00Z
python main.py run runs/lab --as-of 2026-01-10T18:00:00Z
python main.py run runs/lab --as-of 2026-01-10T18:00:00Z
python main.py run runs/lab --as-of 2026-01-11T12:00:00Z
```

Before the final command, predict what will happen to the 40 waiting payments. At the deadline they move to overdue review because this fixture supplies no further settlements. The engine refuses to move the clock backwards.

**Failure experiment.** In a new generated workspace, temporarily rename `archive/bank_18.csv` before the first run. Run with repair enabled. Check the blocked action and source gaps. Restore the file name and rerun at the same time. Only the unresolved batch should load. The automated test also checks that a damaged archive cannot manufacture a match.

**Scaling experiment.** Try `python main.py demo --rows 100000`, then `python main.py demo --rows 1000000` if you have a few GB of free disk space. Count unique IDs separately from source rows. Larger runs repeat the same scenario mix. The engine selects affected IDs and verifies the full output hash on every run.

## What is still out of scope

This is a local batch prototype. File integrity depends on a trusted manifest and an intact SQLite database. The manifest is pinned after the first successful commit. Accepted files are treated as immutable. A checksum alone cannot establish who supplied a file. Failed core runs roll back, so the terminal error is the evidence for those aborted attempts. The report and CSV are generated after commit and can be regenerated by replaying the run.

The demo has no live bank integration, scheduled service, Kafka, Spark or cloud deployment. It never issues refunds, reversals or financial corrections. Reconciliation can identify a discrepancy without determining the commercial reason behind it.

## Selective recovery lab

Run `python benchmark.py --rows 100000` to compare two fresh workspaces. Each step checks every result column via SHA-256. The baseline recomputes all IDs and the candidate uses the same decision rules with a smaller input. See `examples/comparison.csv` for one measured run. Timings include ingestion, reconciliation and full output verification, excluding fixture generation and report rendering. Hardware, cache state and run order affect timing.

The first run builds a gateway cache from an immutable feed. Read `sql/worklist.sql` next. It selects newly delivered IDs, orders expected in recovered files even if a settlement is absent, and waiting orders whose deadlines have passed. If the availability of an unpartitioned late file changes from or to missing after it becomes due, all decisions are rebuilt. Inspect `SELECT * FROM work_stats ORDER BY run` in SQLite.

On 100,000 synthetic IDs the recovery run evaluated 10,000 IDs. Of those, 9,800 previously had a source gap. The remaining 200 already had a higher-priority gateway issue. Only 500 IDs needed evaluation for late arrivals, zero for the identical replay and 400 when deadlines expired. The final validation still scans all results. A zero-ID replay therefore still takes time.

## Earlier baseline evidence

The original v1 execution summaries below are retained for comparison. The new selective version was benchmarked at 100,000 IDs.


The examples folder contains the default report and exception export. Three JSON summaries record the source row counts, result hashes, status changes and run totals from local executions with seed 42.

| Evidence | Distinct IDs | Matched after replay | Waiting | Review |
|---|---:|---:|---:|---:|
| sample.json | 10,000 | 9,620 | 40 | 340 |
| volume.json | 100,000 | 96,200 | 400 | 3,400 |
| million.json | 1,000,000 | 962,000 | 4,000 | 34,000 |

Each fourth run loaded zero files and returned the same result hash as its third run. The tests also compare recovery with a clean full load using a smaller 1,000-ID fixture. A GitHub Actions workflow is included for Windows and Linux. It runs once you publish the project to a repository with Actions enabled.
