"""Run the whole pipeline with one command and summarise the run."""
import argparse
import sys
import uuid

from payrecon.db import connect
from payrecon.heal import finish, script


def run_steps(full=False):
    flags = ["--full"] if full else None
    if script("ingest_bronze", flags):
        return script("bronze_to_silver", flags) and script("reconcile", flags)
    return script("heal")  # retries, then runs the remaining steps


def summary(warehouse, since):
    rows = warehouse.execute(
        """SELECT split_part(pipeline_name, ':', 1) AS stage,
             count(*), count(*) FILTER (WHERE status = 'FAILED'),
             sum(rows_written), sum(rows_rejected),
             round(extract(epoch FROM max(finished_at) - min(started_at)), 1)
           FROM audit.pipeline_runs
           WHERE started_at >= %s AND pipeline_name <> 'pipeline'
           GROUP BY stage ORDER BY min(started_at)""", (since,)).fetchall()
    print(f"\n{'stage':<20}{'runs':>5}{'failed':>8}"
          f"{'written':>9}{'rejected':>10}{'seconds':>9}")
    for stage, runs, failed, written, rejected, seconds in rows:
        print(f"{stage:<20}{runs:>5}{failed:>8}"
              f"{written:>9}{rejected:>10}{seconds or 0:>9}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true",
                        help="ignore watermarks and rebuild Bronze, Silver, and Gold")
    args = parser.parse_args()
    with connect("warehouse") as warehouse:
        warehouse.autocommit = True
        # Only one pipeline run at a time.
        locked = warehouse.execute(
            "SELECT pg_try_advisory_lock(hashtext('payrecon_pipeline'))"
        ).fetchone()[0]
        if not locked:
            print("another pipeline run is in progress")
            return 1
        run_id = uuid.uuid4()
        started = warehouse.execute(
            """INSERT INTO audit.pipeline_runs
                 (run_id, pipeline_name, batch_id)
               VALUES (%s, 'pipeline', %s) RETURNING started_at""",
            (run_id, uuid.uuid4())).fetchone()[0]
        ok = run_steps(full=args.full)
        finish(warehouse, run_id, "SUCCESS" if ok else "FAILED",
               None if ok else "A pipeline step failed")
        summary(warehouse, started)
        print("\npipeline", "SUCCEEDED" if ok else "FAILED")
        return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
