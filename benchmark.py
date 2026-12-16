"""Compare independent workspaces after each step. Includes ingestion and result hashing."""
import argparse
import csv
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from payrecon.engine import run_pipeline
from payrecon.fixtures import make_sources, START, LATER, NEXT_DAY

def compare(size):
    with TemporaryDirectory() as folder:
        roots = [Path(folder)/name for name in ("baseline", "candidate")]
        for root in roots:
            make_sources(root, size)
        for step, now, repair in [('inspect',START,False),('recover',START,True),
                                  ('late',LATER,True),('replay',LATER,True),('deadline',NEXT_DAY,True)]:
            results, times = [], []
            for index, root in enumerate(roots):
                start = perf_counter()
                results.append(run_pipeline(root, now, repair, full=index == 0))
                times.append(round(perf_counter()-start, 4))
            a,b = results
            if a['result_hash'] != b['result_hash']:
                raise RuntimeError('Result mismatch at ' + step)
            yield [step, a['evaluated'], b['evaluated'], *times, b['result_hash']]

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--rows', type=int, default=10000)
    parser.add_argument('--csv', type=Path)
    args = parser.parse_args()
    rows = [['step','full_ids','candidate_ids','full_seconds','candidate_seconds','shared_sha256']]
    for result in compare(args.rows):
        print(*result, flush=True)
        rows.append(result)
    if args.csv:
        with args.csv.open('x', newline='') as output:
            csv.writer(output).writerows(rows)
