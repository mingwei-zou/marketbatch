# MarketBatch

What happens when a worker writes its results and crashes before confirming the task? This local batch processor makes that failure visible. A replacement worker reclaims the task and verifies the saved output against an independent calculation.

**Python · FastAPI · SQLite WAL · Multiprocessing · JavaScript**

[See the recovery test](test_pipeline.py) · [Read the queue implementation](pipeline.py) · [Compare worker counts](benchmark.py)

![A completed batch with one recovered task and 6,048 rows verified against a serial calculation](docs/preview.svg)

## Run a failure in under a minute

Use Python 3.11 or newer. The application generates its own synthetic price history. No external data or API keys are needed.

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python app.py
```

On Windows, activate the environment with `.venv\Scripts\activate.bat` in Command Prompt. Open the [batch console](http://127.0.0.1:8000/) or the [interactive API](http://127.0.0.1:8000/docs).

1. Choose **2** workers, keep **Simulate a worker crash** enabled and select **Run batch**.
2. Watch the event log. The first worker to claim SYN01 exits after its results commit. Once the lease expires, the task becomes available again.
3. Look for **1 retry**, **24/24 symbols** and **6,048 rows**. Select a symbol to inspect the chart or download the verified CSV.
4. Disable the crash and rerun. Compare the results with the previous run.

## Why a replay is safe

| Stage | Guarantee |
| --- | --- |
| Claim | A short SQLite write transaction grants a time-limited lease to one worker. |
| Calculate | Each task covers one complete symbol series, preserving window boundaries. A running sum and two queues compute the 5-day and 20-day averages. |
| Write | A primary key on job, symbol and date makes duplicate inserts harmless. An attempt number prevents a previous worker from writing after reassignment. |
| Verify | A separate implementation recomputes averages from slices of the input. The service compares all saved values, including warm-up dates without enough history. |
| Acknowledge | Only the current attempt can finish a task. CSV export stays unavailable until the entire job passes verification. |

The workload contains **24 synthetic symbols × 252 weekdays**. The dates omit weekends and do not model exchange holidays. The API permits one active job at a time and resumes unfinished work from the same database after a restart. It uses one supervisor on one machine. SQLite permits a single writer, so parallel computation can still contend on writes.

## Reproduce the checks

```sh
python -m unittest -v
python benchmark.py --runs 5
```

Nine tests cover window boundaries, per-symbol correctness, competing claims, stale workers, retry limits, bad output, crash recovery, an abandoned task and simultaneous job submissions. Each test uses temporary data.

The benchmark rotates the order of 1, 2 and 4 workers. It includes process startup, calculation, writes, verification and shutdown. It excludes the dashboard’s 250 ms demonstration delay per task. On a local Linux run with Python 3.12, one worker finished this small workload fastest.

| Workers | Median wall time across five runs |
| ---: | ---: |
| 1 | 101.8 ms |
| 2 | 132.5 ms |
| 4 | 130.8 ms |

Timings vary by machine. Increase the data volume and measure process startup and write contention separately before choosing a worker count for a larger workload.

## API examples

```sh
curl -X POST http://127.0.0.1:8000/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{"workers":2,"fail_once":true}'
curl http://127.0.0.1:8000/api/jobs
```

Use the returned job ID in the endpoints below.

| Method and path | Response |
| --- | --- |
| `GET /api/jobs/{id}` | Status, event log, retry count and latest values |
| `GET /api/jobs/{id}/series/SYN01` | Daily values for one symbol |
| `GET /api/jobs/{id}/results.csv` | Verified data or HTTP 409 if the job is incomplete |

Set `MARKETBATCH_DB` to choose a database file or `PORT` to change the port. The server binds to loopback by default. Run a single API process so one supervisor owns the worker pool.
