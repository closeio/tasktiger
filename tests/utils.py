import datetime
import logging
import time

import psutil
import redis
import structlog

from tasktiger import TaskTiger, Worker, fixed

from .config import DELAY, REDIS_HOST, TEST_DB

TEST_TIGER_CONFIG = {
    # We need this 0 here so we don't pick up scheduled tasks when
    # doing a single worker run.
    "ACTIVE_TASK_UPDATE_TIMEOUT": 2 * DELAY,
    "BATCH_QUEUES": {"batch": 3},
    "DEFAULT_RETRY_METHOD": fixed(DELAY, 2),
    "EXCLUDE_QUEUES": ["periodic_ignore"],
    "LOCK_RETRY": DELAY * 2.0,
    "QUEUE_SCHEDULED_TASKS_TIME": DELAY,
    "REQUEUE_EXPIRED_TASKS_INTERVAL": DELAY,
    "SELECT_TIMEOUT": 0,
    "SINGLE_WORKER_QUEUES": ["swq"],
}


class Patch:
    """
    Simple context manager to patch a function, e.g.:

    with Patch(module, 'func_name', mocked_func):
        module.func_name() # will use mocked_func
    module.func_name() # will use the original function

    """

    def __init__(self, orig_obj, func_name, new_func):
        self.orig_obj = orig_obj
        self.func_name = func_name
        self.new_func = new_func

    def __enter__(self):
        self.orig_func = getattr(self.orig_obj, self.func_name)
        setattr(self.orig_obj, self.func_name, self.new_func)

    def __exit__(self, *args):
        setattr(self.orig_obj, self.func_name, self.orig_func)


def setup_structlog():
    structlog.configure(
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
    )
    logging.basicConfig(format="%(message)s")


def get_redis():
    return redis.Redis(host=REDIS_HOST, db=TEST_DB, decode_responses=True)


def get_tiger():
    """
    Sets up logging and returns a new tasktiger instance.
    """
    setup_structlog()
    conn = get_redis()
    tiger = TaskTiger(connection=conn, config=TEST_TIGER_CONFIG)
    tiger.log.setLevel(logging.CRITICAL)
    return tiger


def external_worker(n=None, patch_config=None, worker_kwargs=None):
    """
    Runs a worker. To be used with multiprocessing.Pool.map.
    """
    tiger = get_tiger()

    if patch_config:
        tiger.config.update(patch_config)

    if worker_kwargs is None:
        worker_kwargs = {}

    Worker(tiger, **worker_kwargs).run(once=True, force_once=True)

    tiger.connection.close()


def wait_for_worker_child(worker, timeout=5):
    """Return the worker's job child once it exists, without assuming a startup time."""
    pid = worker.pid
    assert pid is not None, "Worker has not been started"
    deadline = time.monotonic() + timeout
    while True:
        try:
            children = psutil.Process(pid).children()
        except psutil.NoSuchProcess:
            children = []
        if children:
            assert len(children) == 1, f"Expected one job child, got {children!r}"
            return children[0]

        exitcode = worker.exitcode
        assert exitcode is None, (
            f"Worker exited with code {exitcode} before starting a job"
        )
        remaining = deadline - time.monotonic()
        assert remaining > 0, f"Worker {pid} did not start a job within {timeout}s"
        time.sleep(min(0.01, remaining))


def sleep_until_next_second():
    now = datetime.datetime.utcnow()
    time.sleep(1 - now.microsecond / 10.0**6)
