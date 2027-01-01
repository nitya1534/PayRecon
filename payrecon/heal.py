"""Detect a failed Bronze load, retry it and reconcile again."""
import subprocess
import sys
import time
import uuid

from payrecon.db import connect

ATTEMPTS = 3


def script(module, args=None):
    """Run another pipeline module and report whether it succeeded."""
    cmd = [sys.executable, "-m", f"payrecon.{module}"]
    if args:
        cmd.extend(args)
    return subprocess.run(cmd).returncode == 0


def failed_sources(warehouse):
    """Sources whose most recent Bronze load failed."""
    rows = warehouse.execute(
        """SELECT split_part(pipeline_name, ':', 2) FROM (
             SELECT DISTINCT ON (pipeline_name) pipeline_name, status
             FROM audit.pipeline_runs
             WHERE pipeline_name LIKE 'bronze_ingestion:%'
             ORDER BY pipeline_name, started_at DESC) AS latest
           WHERE status = 'FAILED'""").fetchall()
    return [row[0] for row in rows]


def log(warehouse, run_id, source, attempt, outcome):
    warehouse.execute(
        """INSERT INTO audit.recovery_log
             (run_id, source_name, issue_code, action_taken,
              attempt_number, outcome)
           VALUES (%s, %s, 'LOAD_FAILED', 'RETRY_INGESTION', %s, %s)""",
        (run_id, source, attempt, outcome))


def finish(warehouse, run_id, status, message=None):
    warehouse.execute(
        """UPDATE audit.pipeline_runs SET status = %s, error_message = %s,
             finished_at = clock_timestamp() WHERE run_id = %s""",
        (status, message, run_id))


def main():
    with connect("warehouse") as warehouse:
        warehouse.autocommit = True
        sources = failed_sources(warehouse)
        if not sources:
            print("nothing to heal")
            return 0
        print("failed loads:", ", ".join(sources))

        run_id = uuid.uuid4()
        started = warehouse.execute(
            """INSERT INTO audit.pipeline_runs
                 (run_id, pipeline_name, batch_id)
               VALUES (%s, 'self_healing', %s) RETURNING started_at""",
            (run_id, uuid.uuid4())).fetchone()[0]

        for attempt in range(1, ATTEMPTS + 1):
            print(f"retry {attempt} of {ATTEMPTS}", flush=True)
            if script("ingest_bronze"):
                break
            outcome = "RETRY" if attempt < ATTEMPTS else "FAILED"
            for source in sources:
                log(warehouse, run_id, source, attempt, outcome)
            if attempt < ATTEMPTS:
                time.sleep(2 ** attempt)  # wait 2s, then 4s
        else:
            # Still broken: mark the affected payments as SOURCE_GAP.
            script("reconcile")
            finish(warehouse, run_id, "FAILED", "Retries exhausted")
            print("NOT healed: fix the source, then run this again")
            return 1

        for source in sources:
            log(warehouse, run_id, source, attempt, "RECOVERED")
        if not (script("bronze_to_silver") and script("reconcile")):
            finish(warehouse, run_id, "FAILED", "Downstream step failed")
            return 1
        if "raw_bank_settlements" in sources:
            recovered = warehouse.execute(
                """INSERT INTO audit.recovery_log
                     (run_id, transaction_id, source_name, issue_code,
                      action_taken, attempt_number, outcome, details)
                   SELECT %s, transaction_id, 'raw_bank_settlements',
                     'SOURCE_GAP', 'RECONCILED_AFTER_RELOAD', %s, 'RECOVERED',
                     jsonb_build_object('new_status', new_status)
                   FROM audit.reconciliation_history
                   WHERE old_status = 'SOURCE_GAP' AND changed_at >= %s""",
                (run_id, attempt, started)).rowcount
            print(f"healed: {recovered} transactions left SOURCE_GAP")
        else:
            print(f"healed: {', '.join(sources)} reloaded")
        finish(warehouse, run_id, "SUCCESS")
        return 0


if __name__ == "__main__":
    sys.exit(main())
