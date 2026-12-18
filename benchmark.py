"""End-to-end local benchmark. No dashboard pacing and no injected failures."""
import argparse
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

import pipeline as queue


def trial(path, workers):
    queue.initialize(path)
    with queue.connection(path) as db:
        start = perf_counter()
        job = queue.enqueue(db, workers)
        queue.run(path, job)
        elapsed = perf_counter() - start
        status = db.execute("SELECT status FROM jobs WHERE id=?", (job,)).fetchone()
        rows = db.execute("SELECT count(*) FROM results WHERE job=?", (job,)).fetchone()[0]
        if status != ("completed",) or rows != len(queue.SYMBOLS) * queue.DAYS:
            raise RuntimeError("An incomplete or unverified run cannot be benchmarked")
        return elapsed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=int, default=3, help="trials per worker count")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    timings = {1: [], 2: [], 4: []}
    with TemporaryDirectory() as tmp:
        for trial_no in range(args.runs):
            # Rotate starting position so worker counts do not always run in the same order.
            order = list(timings)
            shift = trial_no % len(order)
            for workers in order[shift:] + order[:shift]:
                db_path = Path(tmp) / f"{trial_no}-{workers}.sqlite3"
                timings[workers].append(trial(db_path, workers))
    rows = len(queue.SYMBOLS) * queue.DAYS
    print(f"{rows:,} rows per run, {args.runs} runs per worker count")
    print("Includes spawn, computation, SQLite writes, verification and process shutdown.")
    print("workers    median ms    rows/sec    raw ms")
    for workers, samples in timings.items():
        seconds = median(samples)
        print(f"{workers:7} {seconds * 1000:12.1f} {rows / seconds:11,.0f}    "
              + ", ".join(f"{s * 1000:.1f}" for s in samples))
