import threading
import time
import unittest

from src.sb_threadpool import Job, JobCompletionStatus, MemoryJobQueue, ThreadPool, PoolWorker


class TestState:
    name: str = ""
    delay: int = 0

    def __init__(self, name: str, delay: int):
        self.name = name
        self.delay = delay


class TestJob(Job):
    def execute(self):
        try:
            internal_state: TestState = self.state

            print(internal_state.name)
            if internal_state.delay < 0:
                raise Exception("test exception")
            print(f"sleeping for {internal_state.delay}")
            time.sleep(internal_state.delay)
            print("done sleep")
            self.result = JobCompletionStatus.SUCCESS
        except Exception as ex:
            print(ex)
            self.result = JobCompletionStatus.FAIL_NO_RETRY
            raise


test_job_counter = 0
lock = threading.Lock()


def update_counter(value: int):
    global test_job_counter
    lock.acquire()
    test_job_counter += value
    lock.release()


class TestJob2(Job):
    def execute(self):
        try:
            internal_state: TestState = self.state
            if internal_state.delay < 0:
                raise Exception("test exception")
            time.sleep(internal_state.delay)
            update_counter(1)
            self.result = JobCompletionStatus.SUCCESS
        except Exception as ex:
            self.result = JobCompletionStatus.FAIL_NO_RETRY
            raise


class PoolTests(unittest.TestCase):

    def test_init(self):
        with MemoryJobQueue() as queue:
            pool = ThreadPool(queue, "test", 5, verbose=True)
            time.sleep(1)
            pool.shutdown()
        self.assertTrue(True)


    def test_queue(self):
        with MemoryJobQueue() as queue:
            queue.queue_job(TestJob)

    def test_worker(self):
        with MemoryJobQueue() as queue:
            worker = PoolWorker(queue, "worker", True)
            time.sleep(1)
            print(worker.state)
            worker.kill()
            time.sleep(1)
            worker.join(1)

    def test_single_job(self):
        with MemoryJobQueue() as queue:
            pool = ThreadPool(queue, "test", 5, verbose=True)
            queue.queue_job(TestJob("test job", TestState("state 1", 1)))
            pool.shutdown_when_done()

    def test_multiple_jobs(self):
        with MemoryJobQueue() as queue:
            pool = ThreadPool(queue, "test", 5, verbose=True)
            queue.queue_job(TestJob("test job 1", TestState("state 1", 1)))
            queue.queue_job(TestJob("test job 2", TestState("state 2", 1)))
            queue.queue_job(TestJob("test job 3", TestState("state 3", 1)))
            queue.queue_job(TestJob("test job 4", TestState("state 4", 1)))
            pool.shutdown_when_done()

    def test_multiple_jobs_callbacks(self):
        start_count: int = 0
        complete_count: int = 0
        fail_count: int = 0
        lock = threading.Lock()

        def sc(job: Job):
            nonlocal start_count
            nonlocal lock
            try:
                lock.acquire()
                print(f"{job.name} started - callback")
                start_count += 1
            finally:
                lock.release()

        def cc(job):
            nonlocal complete_count
            nonlocal lock
            try:
                lock.acquire()
                print(f"{job.name} completed - callback")
                complete_count += 1
            finally:
                lock.release()

        def fc(job):
            nonlocal fail_count
            nonlocal lock
            try:
                lock.acquire()
                print(f"{job.name} failed - callback")
                fail_count += 1
            finally:
                lock.release()

        with MemoryJobQueue() as queue:
            pool = ThreadPool(queue, "test", 5, sc, cc, fc, False)
            queue.queue_job(TestJob("test job 1", TestState("state 1", 1)))
            queue.queue_job(TestJob("test job 2", TestState("state 2", 1)))
            queue.queue_job(TestJob("test job 3", TestState("state 3", 1)))
            queue.queue_job(TestJob("test job 4", TestState("state 4", 1)))
            queue.queue_job(TestJob("test job 5", TestState("state 5", -1)))
            time.sleep(10)
            self.assertEqual(pool.current_threads(), 5)
            pool.shutdown_when_done()
            time.sleep(2)
            self.assertEqual(pool.current_threads(), 0)

        print(f"sc:{start_count} cc:{complete_count} fc:{fail_count}")
        self.assertEqual(start_count, 5)
        self.assertEqual(complete_count, 4)
        self.assertEqual(fail_count, 1)

    def test_multiple_jobs_stop_in_middle(self):
        start_count: int = 0
        complete_count: int = 0
        fail_count: int = 0

        def sc(job: Job):
            nonlocal start_count
            print(f"{job.name} started - callback")
            start_count += 1

        def cc(job):
            nonlocal complete_count
            print(f"{job.name} completed - callback")
            complete_count += 1

        def fc(job):
            nonlocal fail_count
            print(f"{job.name} failed - callback")
            fail_count += 1

        with MemoryJobQueue() as queue:
            pool = ThreadPool(queue, "test", 1, sc, cc, fc, False)
            queue.queue_job(TestJob("test job 1", TestState("state 1", 1)))
            queue.queue_job(TestJob("test job 2", TestState("state 2", 1)))
            queue.queue_job(TestJob("test job 3", TestState("state 3", 1)))
            queue.queue_job(TestJob("test job 4", TestState("state 4", 1)))
            queue.queue_job(TestJob("test job 5", TestState("state 5", -1)))
            queue.queue_job(TestJob("test job 6", TestState("state 6", 1)))
            queue.queue_job(TestJob("test job 7", TestState("state 7", 1)))

            time.sleep(2)
            pool.shutdown_when_done_this_job()

        print(f"sc:{start_count} cc:{complete_count} fc:{fail_count}")
        self.assertGreater(start_count, 0)
        self.assertEqual(start_count, complete_count + fail_count)

    def test_check_failure_count(self):
        total_success = 0
        total_failure = 0

        complete_count = 0
        fail_count = 0

        def on_complete(job: Job):
            nonlocal complete_count
            lock.acquire()
            complete_count += 1
            lock.release()

        def on_fail(job):
            nonlocal fail_count
            lock.acquire()
            fail_count += 1
            lock.release()

        with MemoryJobQueue() as queue:
            pool = ThreadPool(queue, "test", 5, on_complete=on_complete, on_failed=on_fail)
            for i in range(50):
                value = 1
                if i % 5 == 0:
                    value = -1
                    total_failure += 1
                else:
                    total_success += 1

                queue.queue_job(TestJob2(f"test job {i}", TestState(f"state {i}", value)))

            time.sleep(10)
            pool.shutdown_when_done()

        self.assertEqual(total_success, complete_count)
        self.assertEqual(total_failure, fail_count)
