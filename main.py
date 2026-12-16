"""PayRecon command line. Use python main.py demo to begin."""
import argparse
from datetime import datetime
from pathlib import Path
from payrecon.engine import run_pipeline
from payrecon.fixtures import START, LATER, make_sources
from payrecon.report import publish
from payrecon.trace import trace


def execute(root, now, repair):
    result = run_pipeline(root, now, repair)
    print(f"{result['mode']} | {result['evaluated']:,} IDs evaluated")
    summary = result["summary"]
    print(f"Run {result['run']} | {now} | {result['loaded']} files loaded | "
          f"{summary.get('MATCHED',0):,} matched | {summary.get('SOURCE_GAP',0):,} source gaps | "
          f"{summary.get('WAITING',0):,} waiting | "
          f"{sum(v for k,v in summary.items() if k not in ('MATCHED','SOURCE_GAP','WAITING')):,} review")
    if result["missing"]:
        print("Unverified files:", ", ".join(result["missing"]))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for mode in ("demo", "generate"):
        p = commands.add_parser(mode)
        p.add_argument("--rows", type=int, default=10000)
        p.add_argument("--seed", type=int, default=42)
        p.add_argument("--out", type=Path, help="New directory. Existing directories are never replaced.")
    p = commands.add_parser("run")
    p.add_argument("workspace", type=Path)
    p.add_argument("--as-of", required=True, help="Simulated UTC time, e.g. " + START)
    p.add_argument("--no-repair", action="store_true")
    p = commands.add_parser("trace")
    p.add_argument("workspace", type=Path)
    p.add_argument("transaction")
    args = parser.parse_args()
    if args.command == "trace":
        trace(args.workspace, args.transaction)
        return
    if args.command == "run":
        root = args.workspace
        execute(root, args.as_of, not args.no_repair)
    else:
        root = args.out or Path("runs") / datetime.now().strftime("%Y%m%d-%H%M%S-%f")
        make_sources(root, args.rows, args.seed)
        print("Synthetic inputs:", root.resolve())
        if args.command == "generate":
            return
        execute(root, START, False)
        execute(root, START, True)
        first = execute(root, LATER, True)
        replay = execute(root, LATER, True)
        if replay["loaded"] or first["result_hash"] != replay["result_hash"]:
            raise RuntimeError("Replay changed results or reloaded sources")
        print("Replay verified. Identical SHA-256:", replay["result_hash"])
    publish(root)
    print("Open:", (root / "report.html").resolve())
    print("All exceptions:", (root / "exceptions.csv").resolve())


if __name__ == "__main__":
    main()
