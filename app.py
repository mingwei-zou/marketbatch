"""Local MarketBatch API. Run with a single HTTP server process."""
import csv
import io
import os
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from time import time
from typing import Literal

from fastapi import FastAPI, HTTPException, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict

import pipeline as queue

ROOT = Path(__file__).resolve().parent
DATABASE = Path(os.getenv("MARKETBATCH_DB", ROOT / "marketbatch.sqlite3"))
DEMO_DELAY = 0.25


def supervise(stop):
    # This also finds unfinished jobs when the API restarts.
    while not stop.is_set():
        with queue.connection(DATABASE) as db:
            pending = queue.active(db)
        if pending:
            queue.run(DATABASE, pending[0], delay=DEMO_DELAY, stop=stop)
        else:
            stop.wait(0.1)


@asynccontextmanager
async def lifespan(_):
    queue.initialize(DATABASE)
    stop = threading.Event()
    thread = threading.Thread(target=supervise, args=(stop,), daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()


app = FastAPI(title="MarketBatch", version="1.0", lifespan=lifespan)


class Batch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    workers: Literal[1, 2, 4] = 2
    fail_once: bool = False


def quote(symbol, day, cents, short, long):
    return dict(symbol=symbol, date=day, close=cents / 100, sma5=short, sma20=long)


def summary(db, job):
    info = db.execute("SELECT workers,fail_once,started,ended,status FROM jobs WHERE id=?",
                      (job,)).fetchone()
    if not info:
        raise HTTPException(404, "Unknown job")
    workers, fault, start, end, status = info
    total, done, retries = db.execute("""
        SELECT count(*),sum(done),sum(max(attempt-1,0)) FROM tasks WHERE job=?
    """, (job,)).fetchone()
    count = db.execute("SELECT count(*) FROM results WHERE job=?", (job,)).fetchone()[0]
    latest = db.execute("""
        SELECT r.symbol,r.day,r.cents,r.sma5,r.sma20 FROM results AS r
        JOIN (SELECT symbol,max(day) AS day FROM results WHERE job=? GROUP BY symbol) AS last
        USING(symbol,day) WHERE r.job=? ORDER BY r.symbol
    """, (job, job))
    events = db.execute("SELECT stamp,message FROM events WHERE job=? ORDER BY id", (job,))
    return dict(id=job, status=status, workers=workers, fail_once=bool(fault),
                total=total, completed=done, retries=retries, rows=count, days=queue.DAYS,
                elapsed_ms=round(((end or time()) - start) * 1000),
                verified=None if status == "running" else status == "completed",
                events=[dict(time=datetime.fromtimestamp(stamp, timezone.utc).strftime("%H:%M:%S"),
                             message=text) for stamp, text in events],
                results=[quote(*row) for row in latest])


@app.get("/api/sample")
def sample():
    symbol = queue.SYMBOLS[0]
    return [dict(symbol=symbol, date=day, close=cents / 100)
            for day, cents in queue.prices(symbol)]


@app.post("/api/jobs", status_code=202)
def create(batch: Batch):
    with queue.connection(DATABASE) as db:
        try:
            return {"id": queue.enqueue(db, batch.workers, batch.fail_once)}
        except queue.Busy as error:
            raise HTTPException(409, str(error)) from error


@app.get("/api/jobs")
def recent():
    with queue.connection(DATABASE) as db:
        db.execute("BEGIN")  # Read metrics and events from one consistent snapshot.
        ids = db.execute("SELECT id FROM jobs ORDER BY started DESC LIMIT 10")
        return [summary(db, job) for job, in ids]


@app.get("/api/jobs/{job}")
def detail(job: str):
    with queue.connection(DATABASE) as db:
        db.execute("BEGIN")
        return summary(db, job)


@app.get("/api/jobs/{job}/series/{symbol}")
def series(job: str, symbol: str):
    with queue.connection(DATABASE) as db:
        rows = db.execute("""SELECT symbol,day,cents,sma5,sma20 FROM results
                             WHERE job=? AND symbol=? ORDER BY day""", (job, symbol))
        values = [quote(*row) for row in rows]
        if not values:
            raise HTTPException(404, "No committed results for this symbol")
        return values


@app.get("/api/jobs/{job}/results.csv", response_class=Response)
def download(job: str):
    with queue.connection(DATABASE) as db:
        status = db.execute("SELECT status FROM jobs WHERE id=?", (job,)).fetchone()
        if not status:
            raise HTTPException(404, "Unknown job")
        if status[0] != "completed":
            raise HTTPException(409, "Only verified batches are exportable")
        data = io.StringIO()
        writer = csv.writer(data)
        writer.writerow(["symbol", "date", "close", "sma5", "sma20"])
        for row in db.execute("""SELECT symbol,day,cents,sma5,sma20 FROM results
                                 WHERE job=? ORDER BY symbol,day""", (job,)):
            writer.writerow(quote(*row).values())
    return Response(data.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="marketbatch-{job}.csv"'})


app.mount("/", StaticFiles(directory=ROOT / "web", html=True, check_dir=False), name="web")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=int(os.getenv("PORT", "8000")))
