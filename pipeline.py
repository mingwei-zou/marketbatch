"""A local, durable work queue. Each symbol is an independent ordered time series."""
from collections import deque
from contextlib import contextmanager
from datetime import date, timedelta
from multiprocessing import get_context
import os
from random import Random
import sqlite3
from time import sleep, time
from uuid import uuid4

SYMBOLS = tuple(f"SYN{i:02}" for i in range(1, 25))
DAYS = 252
MAX_ATTEMPTS = 3
CRASH_CODE = 86


def prices(symbol):
    """Generate a fixed synthetic snapshot in integer cents, on weekdays only."""
    random = Random(int(symbol[3:]))
    close = random.randint(4500, 22500)
    day = date(2025, 1, 1)
    quotes = []
    while len(quotes) < DAYS:
        if day.weekday() < 5:
            close = max(100, close + random.randint(-160, 173))
            quotes.append((day.isoformat(), close))
        day += timedelta(days=1)
    return quotes


def rolling(quotes):
    """Incremental trailing averages. Each window stores a sum of integer cents."""
    windows = {5: deque(), 20: deque()}
    sums = {5: 0, 20: 0}
    for day, cents in quotes:
        row = [day, cents]
        for n, values in windows.items():
            values.append(cents)
            sums[n] += cents
            if len(values) > n:
                sums[n] -= values.popleft()
            row.append(sums[n] / (100 * n) if len(values) == n else None)
        yield tuple(row)


def reference(quotes):
    """Independent serial baseline using direct slices, including warm-up days."""
    for end, (day, cents) in enumerate(quotes, 1):
        def mean(n):
            if end >= n:
                return sum(p for _, p in quotes[end - n:end]) / (100 * n)
        yield day, cents, mean(5), mean(20)


@contextmanager
def connection(path):
    db = sqlite3.connect(path, isolation_level=None, timeout=10)
    try:
        db.execute("PRAGMA foreign_keys=ON")
        yield db
    finally:
        db.close()


def initialize(path):
    with connection(path) as db:
        db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY, workers INTEGER NOT NULL, fail_once INTEGER NOT NULL,
                started REAL NOT NULL, ended REAL, status TEXT NOT NULL
            );
            CREATE UNIQUE INDEX IF NOT EXISTS one_active_job ON jobs(status)
                WHERE status='running';
            CREATE TABLE IF NOT EXISTS tasks (
                job TEXT REFERENCES jobs, symbol TEXT, attempt INTEGER DEFAULT 0,
                leased_until REAL DEFAULT 0, done INTEGER DEFAULT 0, PRIMARY KEY(job, symbol)
            );
            CREATE TABLE IF NOT EXISTS results (
                job TEXT, symbol TEXT, day TEXT, cents INTEGER, sma5 REAL, sma20 REAL,
                PRIMARY KEY(job, symbol, day),
                FOREIGN KEY(job, symbol) REFERENCES tasks(job, symbol)
            );
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY, job TEXT REFERENCES jobs, stamp REAL, message TEXT
            );
            CREATE INDEX IF NOT EXISTS job_events ON events(job,id);
        """)


@contextmanager
def write(db):
    """Reserve SQLite's sole writer before reading the state we plan to mutate."""
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
        db.commit()
    except BaseException:
        db.rollback()
        raise


def log(db, job, text):
    db.execute("INSERT INTO events(job,stamp,message) VALUES(?,?,?)", (job, time(), text))


class Busy(Exception):
    pass


def enqueue(db, workers=2, fail_once=False):
    if workers not in (1, 2, 4):
        raise ValueError("Choose 1, 2 or 4 workers")
    job = uuid4().hex[:12]
    with write(db):
        if active(db):
            raise Busy("Another batch is running")
        db.execute("INSERT INTO jobs VALUES(?,?,?,?,NULL,'running')",
                   (job, workers, fail_once, time()))
        db.executemany("INSERT INTO tasks(job,symbol) VALUES(?,?)",
                       ((job, symbol) for symbol in SYMBOLS))
        log(db, job, f"Queued {len(SYMBOLS)} symbols for {workers} worker(s)")
    return job


def active(db):
    return db.execute("SELECT id,workers,fail_once FROM jobs WHERE status='running'").fetchone()


def running(db, job):
    return bool(db.execute("SELECT 1 FROM jobs WHERE id=? AND status='running'", (job,)).fetchone())


def finish(db, job, status, message):
    db.execute("UPDATE jobs SET status=?,ended=? WHERE id=?", (status, time(), job))
    log(db, job, message)


def claim(db, job, worker, lease):
    with write(db):
        if not running(db, job):
            return None
        row = db.execute("""SELECT symbol,attempt FROM tasks
                            WHERE job=? AND done=0 AND leased_until<=?
                            ORDER BY symbol LIMIT 1""", (job, time())).fetchone()
        if not row:
            return None
        symbol, attempt = row
        if attempt >= MAX_ATTEMPTS:
            finish(db, job, "failed", f"{symbol} reached the retry limit")
            return None
        db.execute("""UPDATE tasks SET leased_until=?,attempt=attempt+1
                      WHERE job=? AND symbol=?""", (time() + lease, job, symbol))
        if attempt:
            log(db, job, f"Worker {worker} reclaimed {symbol} after lease expiry")
        return symbol, attempt + 1


def owns(db, job, symbol, attempt):
    # The attempt number is a fencing token. A reissued task rejects a stale writer.
    return running(db, job) and bool(db.execute("""
        SELECT 1 FROM tasks WHERE job=? AND symbol=? AND attempt=? AND done=0
    """, (job, symbol, attempt)).fetchone())


def persist(db, job, symbol, attempt, output, crash=False):
    with write(db):
        if not owns(db, job, symbol, attempt):
            return False
        db.executemany("""INSERT INTO results VALUES(?,?,?,?,?,?)
                          ON CONFLICT(job,symbol,day) DO NOTHING""",
                       ((job, symbol, *row) for row in output))
        if crash:
            log(db, job, f"Crash injected on {symbol} after commit, before ACK")
    return True


def acknowledge(db, job, symbol, attempt, worker):
    # Check the actual stored rows. A replay must not mask missing or corrupted output.
    stored = db.execute("""SELECT day,cents,sma5,sma20 FROM results
                           WHERE job=? AND symbol=? ORDER BY day""", (job, symbol)).fetchall()
    matches = stored == list(reference(prices(symbol)))
    with write(db):
        if not owns(db, job, symbol, attempt):
            return
        if not matches:
            finish(db, job, "failed", f"{symbol} differs from the serial reference")
            return
        db.execute("UPDATE tasks SET done=1 WHERE job=? AND symbol=?", (job, symbol))
        log(db, job, f"Worker {worker} verified {symbol} on attempt {attempt}")
        if not db.execute("SELECT 1 FROM tasks WHERE job=? AND done=0", (job,)).fetchone():
            finish(db, job, "completed", "All output rows match the serial reference")


def consume(path, job, worker, fail_once, delay, lease):
    with connection(path) as db:
        while running(db, job):
            task = claim(db, job, worker, lease)
            if not task:
                sleep(0.04)
                continue
            symbol, attempt = task
            output = list(rolling(prices(symbol)))
            if delay:
                sleep(delay)  # UI pacing only. The CLI benchmark passes zero.
            crash = fail_once and symbol == SYMBOLS[0] and attempt == 1
            if not persist(db, job, symbol, attempt, output, crash):
                continue
            if crash:
                os._exit(CRASH_CODE)  # Deliberately die with the message unacknowledged.
            acknowledge(db, job, symbol, attempt, worker)


def run(path, job, delay=0, lease=1.5, stop=None):
    """Supervise one batch and replace crashed processes without losing their leases."""
    ctx = get_context("spawn")
    children = {}
    replacements = 0
    with connection(path) as db:
        workers, fault = db.execute("SELECT workers,fail_once FROM jobs WHERE id=?", (job,)).fetchone()
        try:
            while running(db, job):
                if stop and stop.is_set():
                    return
                for slot in range(1, workers + 1):
                    child = children.get(slot)
                    if child and child.is_alive():
                        continue
                    if child and child.exitcode:
                        with write(db):
                            if not running(db, job):
                                return
                            # Bound failures before a task is even claimed, e.g. import errors.
                            replacements += 1
                            if replacements > MAX_ATTEMPTS * workers:
                                finish(db, job, "failed", "Worker restart budget exhausted")
                                return
                            log(db, job, f"Worker {slot} exited ({child.exitcode}) and was replaced")
                    child = ctx.Process(target=consume, daemon=True,
                                        args=(path, job, slot, fault, delay, lease))
                    child.start()
                    children[slot] = child
                sleep(0.02)
        finally:
            for child in children.values():
                if child.is_alive() and stop and stop.is_set():
                    child.terminate()
                child.join()
