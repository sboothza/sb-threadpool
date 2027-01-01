import time
import unittest
from typing import Any
from sb_db_common import Session, SessionFactory

from src.sb_threadpool import Job, JobCompletionStatus, JobQueue, ThreadPool
from src.sb_threadpool.db_jobqueue import DbJobQueue

run_count = 0
iterations = 0


def clear_run_count():
    global run_count
    run_count = 0


def clear_iterations():
    global iterations
    iterations = 0


def inc_run_count():
    global run_count
    run_count += 1


def inc_iterations():
    global iterations
    iterations += 1


class TestUrlJob(Job):
    def __init__(self, url: str, state=None):
        super().__init__(name=url, state=state)
        self.item = url

    def load(self, row: Any):
        self.item = row[1]

    def execute(self):
        try:
            print(self.item)
            if self.state is not None:
                print(self.state)
            time.sleep(1)
            inc_iterations()
            if self.item == "error":
                raise Exception("Error")
            elif self.item == "fail":
                raise ValueError("Error")

            inc_run_count()
            self.result = JobCompletionStatus.SUCCESS
        except ValueError as vex:
            self.result = JobCompletionStatus.FAIL_NO_RETRY
            raise
        except Exception as ex:
            # print(ex)
            self.result = JobCompletionStatus.FAIL_RETRY
            raise


class Tests(unittest.TestCase):
    session: Session

    def setUp(self):
        self.session = SessionFactory.connect("sqlite://:memory:")
        # self.session = SessionFactory.connect("pgsql://testuser:test@milleniumfalcon/test")

    def tearDown(self):
        self.session.close()

    def test_queue_basic(self):
        state = "my state"
        q: JobQueue = DbJobQueue[TestUrlJob](self.session, state=state)
        q.clear()
        q.queue_job(TestUrlJob(url="url1"))
        q.queue_job(TestUrlJob(url="url2"))
        q.queue_job(TestUrlJob(url="url3"))

        clear_run_count()
        clear_iterations()

        with ThreadPool(q, num_threads=3, verbose=True) as threadpool:
            busy = True
            while busy:
                time.sleep(5)
                if not threadpool.busy() and q.count() == 0:
                    busy = False

        self.assertEqual(run_count, 3)
        self.assertEqual(iterations, 3)

    def test_queue_error(self):
        q: JobQueue = DbJobQueue[TestUrlJob](self.session)
        q.clear()
        q.queue_job(TestUrlJob(url="url1"))
        q.queue_job(TestUrlJob(url="url2"))
        q.queue_job(TestUrlJob(url="url3"))
        q.queue_job(TestUrlJob(url="error"))

        clear_run_count()
        clear_iterations()

        with ThreadPool(q, num_threads=2, verbose=True) as threadpool:
            busy = True
            while busy:
                time.sleep(4)
                if not threadpool.busy() and q.count() == 0:
                    busy = False

        self.assertEqual(run_count, 3)
        self.assertEqual(iterations, 3 + 6)

    def test_queue_fail(self):
        q: JobQueue = DbJobQueue[TestUrlJob](self.session)
        q.clear()
        q.queue_job(TestUrlJob(url="url1"))
        q.queue_job(TestUrlJob(url="url2"))
        q.queue_job(TestUrlJob(url="url3"))
        q.queue_job(TestUrlJob(url="fail"))

        clear_run_count()
        clear_iterations()

        with ThreadPool(q, num_threads=2, verbose=True) as threadpool:
            busy = True
            while busy:
                time.sleep(2)
                if not threadpool.busy() and q.count() == 0:
                    busy = False

        self.assertEqual(run_count, 3)
        self.assertEqual(iterations, 4)
