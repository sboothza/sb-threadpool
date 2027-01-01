# sb-threadpool

A small thread pool that pulls jobs from a queue, runs them on worker threads, and commits, retries, or fails each job according to its completion status.

## Overview

Subclass `Job`, put work in `execute()`, and queue jobs for `ThreadPool`. Use `MemoryJobQueue` for an in-process queue, or `DbJobQueue` to persist jobs in SQLite, MySQL, or PostgreSQL through [**sb_db_common**](https://pypi.org/project/sb-db-common/).

- **Python:** 3.12+
- **Install:** `pip install sb-threadpool`

Workers stay alive for the life of the pool. Each worker takes the next available job, calls `work()`, then tells the queue whether the job succeeded, should be retried, or should not be retried.

## Install

From PyPI:

```bash
pip install sb-threadpool
```

For local development, install this source tree from the repo root:

```bash
pip install -e .
```

Runtime dependencies are `llist` and `sb-db-common`. `DbJobQueue` uses a matching database driver from `sb-db-common` (SQLite is in the standard library).

## Exposed API

```python
from sb_threadpool import (
    Job, JobCompletionStatus, JobQueue,
    MemoryJobQueue, DbJobQueue,
    ThreadPool, PoolWorker, PoolWorkerState,
    SimpleThreadpool, SimpleWorker,
)
```

| Type | Role |
|------|------|
| **`Job`** | Unit of work. Override `execute()` and set `self.result`. |
| **`JobCompletionStatus`** | `SUCCESS`, `FAIL_RETRY`, `FAIL_NO_RETRY`, `PENDING` |
| **`JobQueue`** | Queue interface used by the pool |
| **`MemoryJobQueue`** | In-memory queue |
| **`DbJobQueue`** | Persistent queue stored in a database table |
| **`ThreadPool`** | Worker pool. Starts threads on construction. |
| **`SimpleThreadpool`** | Polling helper: the caller drives `loop()` |

## Quick start

```python
import time
from sb_threadpool import Job, JobCompletionStatus, MemoryJobQueue, ThreadPool


class SleepJob(Job):
    def execute(self):
        try:
            time.sleep(self.state)
            self.result = JobCompletionStatus.SUCCESS
        except Exception:
            self.result = JobCompletionStatus.FAIL_NO_RETRY
            raise


with MemoryJobQueue() as queue:
    for i in range(8):
        queue.queue_job(SleepJob(f"job-{i}", 0.2))

    pool = ThreadPool(queue, name="sleep", num_threads=4)
    pool.shutdown_when_done()
```

`ThreadPool` starts its workers immediately. `shutdown_when_done()` waits until no worker is active and the queue is empty, then stops the workers.

## Jobs

Override `execute()` and set `self.result` before returning. The pool uses that status to decide what happens next:

| `self.result` | Queue action |
|---------------|--------------|
| `SUCCESS` | `commit_job` — remove the job |
| `FAIL_RETRY` | `rollback_job` — make the job available again |
| `FAIL_NO_RETRY` | `fail_job` — stop retrying |

`Job.work()` is the internal runner. It calls `on_started`, then `execute()`, then `on_complete` or `on_failed`. Let exceptions propagate from `execute()` so the failure callback can run, and still set `self.result`.

Useful attributes:

- `name` — job identifier
- `state` — optional object passed into the constructor; shared data lives here
- `result` — `JobCompletionStatus` (starts as `PENDING`)
- `on_started` / `on_complete` / `on_failed` — per-job callbacks

Constructor:

```python
Job(name, state, on_started=None, on_complete=None, on_failed=None)
```

Pool-level callbacks passed to `ThreadPool` replace the job callbacks while that job is running.

## Thread pool

```python
pool = ThreadPool(
    queue,
    name="worker-pool",
    num_threads=5,
    on_started=None,
    on_complete=None,
    on_failed=None,
    verbose=False,
)
```

Methods:

| Method | Purpose |
|--------|---------|
| `busy()` | `True` while any worker is active or the queue still has jobs |
| `waiting_jobs()` | `queue.count()` |
| `active_threads()` | workers currently starting or running a job |
| `current_threads()` | workers that are idle, starting, or running |
| `shutdown()` | stop workers after the current job (queued jobs stay in the queue) |
| `shutdown_when_done()` | wait until idle and the queue is empty, then shut down |
| `shutdown_when_done_this_job()` | clear the queue, wait for in-flight jobs, then shut down |

The pool is a context manager. Leaving the `with` block calls `shutdown()`.

```python
with ThreadPool(queue, name="sleep", num_threads=4, verbose=True) as pool:
    while pool.busy():
        time.sleep(0.5)
```

Set `verbose=True` to print worker pickup, run, and completion messages.

## Memory queue

`MemoryJobQueue` keeps jobs in a linked list protected by a lock.

```python
from sb_threadpool import MemoryJobQueue

with MemoryJobQueue() as queue:
    queue.queue_job(job)
    print(queue.count())
    queue.clear()
```

`count()` is the number of items still in the list, including jobs currently in progress. `commit_job` and `fail_job` remove a finished job. `rollback_job` marks it available again.

## Database queue

`DbJobQueue` stores jobs in a table (default name `job_queue`). Supported providers: **SQLite**, **MySQL**, **PostgreSQL**. Pass an `sb_db_common` session. Construct it as `DbJobQueue[JobClass](session)` or `DbJobQueue(session, job_class=JobClass)`. The queue creates the table if it is missing and resets `in_progress` on startup so interrupted jobs can run again.

The job class must:

- accept `(name, state=None)` so the queue can reconstruct it from a row
- expose an `item` value stored in the table
- implement `load(row)` to restore fields from `(id, item, ...)`

`queue_job` skips an `item` that is already in the table. Failed retries increment `retries`. After six retries the job is left in the table and is no longer selected.

```python
import time
from typing import Any
from sb_db_common import SessionFactory
from sb_threadpool import Job, JobCompletionStatus, DbJobQueue, ThreadPool


class UrlJob(Job):
    def __init__(self, url: str, state=None):
        super().__init__(name=url, state=state)
        self.item = url

    def load(self, row: Any):
        self.item = row[1]

    def execute(self):
        try:
            print(self.item)
            time.sleep(0.2)
            self.result = JobCompletionStatus.SUCCESS
        except ValueError:
            self.result = JobCompletionStatus.FAIL_NO_RETRY
            raise
        except Exception:
            self.result = JobCompletionStatus.FAIL_RETRY
            raise


session = SessionFactory.connect("sqlite://jobs.db")
queue = DbJobQueue[UrlJob](session, table_name="job_queue", state="shared")
queue.queue_job(UrlJob("https://example.com/a"))
queue.queue_job(UrlJob("https://example.com/b"))

pool = ThreadPool(queue, name="urls", num_threads=2)
while pool.busy() or queue.count() > 0:
    time.sleep(0.5)
pool.shutdown()
queue.close()
```

Connection strings follow **sb_db_common**:

```text
sqlite://jobs.db
sqlite://:memory:
mysql://user:pass@localhost/mydb
pgsql://user:pass@localhost/mydb
```

Pass `state=` on the queue so every reconstructed job receives the same shared object.

## Callbacks

```python
def on_started(job: Job):
    print(f"{job.name} started")

def on_complete(job: Job):
    print(f"{job.name} completed")

def on_failed(job: Job):
    print(f"{job.name} failed")

pool = ThreadPool(
    queue,
    name="jobs",
    num_threads=3,
    on_started=on_started,
    on_complete=on_complete,
    on_failed=on_failed,
)
```

Callbacks run on the worker thread. Guard shared counters with a lock.

## Simple pool

`SimpleThreadpool` does not start background workers. Call `loop()` from your own event loop. It starts a `SimpleWorker` thread per job, up to `num_threads`, and commits or rolls back when a worker finishes.

```python
from sb_threadpool import MemoryJobQueue, SimpleThreadpool

queue = MemoryJobQueue()
queue.queue_job(job)
pool = SimpleThreadpool(queue, name="simple", num_threads=2)

while queue.count() > 0 or pool.thread_count() > 0:
    pool.loop()

pool.shutdown()
```

A finished job with `SUCCESS` is committed. `FAIL_RETRY` is rolled back. `FAIL_NO_RETRY` is failed.

## Tests

From the repo root:

```bash
python -m unittest tests.pooltests tests.db_jobqueue_tests -v
```

- `tests/pooltests.py` — memory queue, callbacks, and shutdown behaviour
- `tests/db_jobqueue_tests.py` — `DbJobQueue` against `sqlite://:memory:`

The tests import `src.sb_threadpool`, so run them from the repository root.

## Building

```bash
python -m build
```

## Deploying

```bash
python -m twine upload --repository pypi dist/*
```

## License

MIT. See `LICENSE`.
