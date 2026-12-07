"""Task graph framework."""
import concurrent.futures
import logging
import logging.handlers
import os
import pathlib
import sys
import threading
import time
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version
import sys, traceback

import parsl
from parsl.concurrent import ParslPoolExecutor
from parsl.configs.local_threads import config
from parsl.executors import HighThroughputExecutor
from parsl.executors.high_throughput import interchange
from parsl.executors import ThreadPoolExecutor
from .parsl_app import create_parsl_app
from .log_config import FileLogging
from .utils import _get_file_stats, _normalize_path, get_task_hash
from .memoizer import TaskGraphMemoizer


_DFK = None
LOGGER = logging.getLogger(__name__)

# LOGGING_MANAGER = multiprocessing.Manager()
# LOGGING_QUEUE = LOGGING_MANAGER.Queue(-1)


try:
    __version__ = version('taskgraph')
except PackageNotFoundError:
    # package is not installed; no metadata available
    pass

_VALID_PATH_TYPES = (str, pathlib.PurePath)

try:
    import psutil
    HAS_PSUTIL = True
    if psutil.WINDOWS:
        # Windows' scheduler doesn't use POSIX niceness.
        PROCESS_LOW_PRIORITY = psutil.BELOW_NORMAL_PRIORITY_CLASS
    else:
        # On POSIX, use system niceness.
        # -20 is high priority, 0 is normal priority, 19 is low priority.
        # 10 here is an arbitrary selection that's probably nice enough.
        PROCESS_LOW_PRIORITY = 10
except ImportError:
    HAS_PSUTIL = False

_MAX_TIMEOUT = 5.0  # amount of time to wait for threads to terminate


# Because you'll want to define the logging configurations for listener and workers, the
# listener and worker process functions take a configurer parameter which is a callable
# for configuring logging for that process. These functions are also passed the queue,
# which they use for communication.
#
# In practice, you can configure the listener however you want, but note that in this
# simple example, the listener does not apply level or filter logic to received records.
# In practice, you would probably want to do this logic in the worker processes, to avoid
# sending events which would be filtered out between processes.
#
# The size of the rotated files is made small so you can see the results easily.
def listener_configurer():
    root = logging.getLogger()
    h = logging.handlers.RotatingFileHandler('mptest.log', 'a', 300, 10)
    f = logging.Formatter('%(asctime)s %(processName)-10s %(name)s %(levelname)-8s %(message)s')
    h.setFormatter(f)
    root.addHandler(h)


# This is the listener process top-level loop: wait for logging events
# (LogRecords)on the queue and handle them, quit when you get a None for a
# LogRecord.
def listener_process(queue, configurer):
    configurer()
    while True:
        try:
            record = queue.get()
            if record is None:  # We send this as a sentinel to tell the listener to quit.
                break
            logger = logging.getLogger(record.name)
            logger.handle(record)  # No level or filter logic applied - just do it!
        except Exception:
            import sys, traceback
            print('Whoops! Problem:', file=sys.stderr)
            traceback.print_exc(file=sys.stderr)


def _null_func():
    """Use when func=None on add_task."""
    return None


FUNC_SOURCE_MAP = {}


class TaskGraph(object):
    """Encapsulates the worker and tasks states for parallel processing."""

    def __init__(
            self, taskgraph_cache_dir_path, n_workers,
            reporting_interval=None):
        """Create a task graph.

        Creates an object for building task graphs, executing them,
        parallelizing independent work notes, and avoiding repeated calls.

        Args:
            taskgraph_cache_dir_path (string): path to a directory that
                either contains a taskgraph cache from a previous instance or
                will create a new one if none exists.
            n_workers (int): number of parallel *subprocess* workers to allow
                during task graph execution.  If set to 0, don't use
                subprocesses.  If set to <0, use only the main thread for any
                execution and scheduling. In the case of the latter,
                ``add_task`` will be a blocking call.
            reporting_interval (scalar): if not None, report status of task
                graph every ``reporting_interval`` seconds.

        """
        try:
            os.makedirs(taskgraph_cache_dir_path)
        except OSError:
            LOGGER.debug(
                "%s already exists, no need to make it",
                taskgraph_cache_dir_path)

        self._taskgraph_cache_dir_path = taskgraph_cache_dir_path

        # this variable is used to print accurate representation of how many
        # tasks have been completed in the logging output.
        self._added_task_count = 0

        # use this to keep track of all the tasks added to the graph by their
        # task hashes. Used to determine if an identical task has been added
        # to the taskgraph during `add_task`
        self._task_hash_map = dict()

        # used to remember if task_graph has been closed
        self._closed = False

        # keep track if the task graph has been forcibly terminated
        self._terminated = False

        # keeps track of the tasks currently being processed for logging.
        self._active_task_list = []

        # tasks that complete are added to this set
        self._completed_task_names = set()

        # set_file_logger(f'{self._taskgraph_cache_dir_path}/parsl.log')

        # self.listener = logging.handlers.QueueListener(
        #     LOGGING_QUEUE, logging.FileHandler(
        #         f'{self._taskgraph_cache_dir_path}/taskgraph.log'))
        # self.listener.start()
        global _DFK
        if _DFK:
            try:
                _DFK.cleanup()
            except Exception:
                pass
        config.run_dir = self._taskgraph_cache_dir_path
        config.app_cache = True
        config.memoizer = TaskGraphMemoizer(checkpoint_mode='task_exit')
        # config.initialize_logging = FileLogging()
        _DFK = parsl.load(config)

        _DFK.config.memoizer.add_checkpoint_dir(self._taskgraph_cache_dir_path)
        if n_workers > 0:
            self.executor_label = "htex"
            executor = HighThroughputExecutor(
                label=self.executor_label,
                cores_per_worker=1,
                max_workers_per_node=n_workers,
                working_dir=self._taskgraph_cache_dir_path,
                address='127.0.0.1',
                encrypted=False,
                interchange_launch_cmd=[
                    sys.executable,
                    interchange.__file__])
        elif n_workers == 0:
            self.executor_label = "threaded"
            executor = ThreadPoolExecutor(
                label=self.executor_label,
                max_threads=2)
        else:
            self.executor_label = "threaded"
            executor = ThreadPoolExecutor(
                label=self.executor_label,
                max_threads=1)

        _DFK.add_executors([executor])
        self.pool = ParslPoolExecutor(dfk=_DFK)

        # # no need to set up schedulers if n_workers is single threaded
        self._n_workers = n_workers
        # if n_workers < 0:
        #     return

        # start concurrent reporting of taskgraph if reporting interval is set
        self._reporting_interval = reporting_interval
        if reporting_interval is not None:
            if reporting_interval <= 0:
                raise ValueError('reporting_interval must be greater than 0')
            self._execution_monitor_wait_event = threading.Event()
            self._execution_monitor_thread = threading.Thread(
                target=self._execution_monitor,
                args=(self._execution_monitor_wait_event,),
                name='_execution_monitor')
            # make it a daemon so we don't have to figure out how to
            # close it when execution complete
            self._execution_monitor_thread.daemon = True
            self._execution_monitor_thread.start()

        # set up multiprocessing if n_workers > 0
        if n_workers > 0:
            if HAS_PSUTIL:
                parent = psutil.Process()
                parent.nice(PROCESS_LOW_PRIORITY)
                for child in parent.children():
                    try:
                        child.nice(PROCESS_LOW_PRIORITY)
                    except psutil.NoSuchProcess:
                        LOGGER.warning(
                            "NoSuchProcess exception encountered when trying "
                            "to nice %s. This might be a bug in `psutil` so "
                            "it should be okay to ignore.")

    def __del__(self):
        """Ensure all threads have been joined for cleanup."""
        self._terminate()
        # self.listener.stop()

    def add_task(
            self, func=_null_func, args=None, kwargs=None,
            task_name='UNNAMED TASK',
            target_path_list=None, ignore_path_list=None,
            hash_target_files=True, dependent_task_list=None,
            ignore_directories=True, priority=0,
            hash_algorithm='sizetimestamp', transient_run=False):
        """Add a task to the task graph.

        Args:
            func (callable): target function
            args (list): argument list for ``func``
            kwargs (dict): keyword arguments for ``func``
            target_path_list (list): if not None, a list of file paths that
                are expected to be output by ``func``.  If any of these paths
                don't exist, or their timestamp is earlier than an input
                arg or work token, func will be executed.

                If ``None``, any identical calls to ``add_task`` will be
                skipped for the TaskGraph object. A future TaskGraph object
                will re-run an exact call once for its lifetime. The reasoning
                is that it is likely the user wishes to run a target-less task
                once for the lifetime of a task-graph, but would otherwise not
                have a transient result that could be re-used in a future
                instantiation of a TaskGraph object.

            task_name (string): if not None, this value is used to identify
                the task in logging messages.
            ignore_path_list (list): list of file paths that could be in
                args/kwargs that should be ignored when considering timestamp
                hashes.
            hash_target_files (bool): If True, the hash value of the target
                files will be recorded to determine if a future run of this
                function is precalculated. If False, this function only notes
                the existence of the target files before determining if
                a function call is precalculated.
            dependent_task_list (list): list of ``Task``s that this task must
                ``join`` before executing.
            ignore_directories (boolean): if the existence/timestamp of any
                directories discovered in args or kwargs is used as part
                of the work token hash.
            priority (numeric): the priority of a task is considered when
                there is more than one task whose dependencies have been
                met and are ready for scheduling. Tasks are inserted into the
                work queue in order of decreasing priority value
                (priority 10 is higher than priority 1). This value can be
                positive, negative, and/or floating point.
            hash_algorithm (string): either a hash function id that
                exists in hashlib.algorithms_available, 'sizetimestamp',
                or 'exists'. Any paths to actual files in the arguments will
                be digested with this algorithm. If value is 'sizetimestamp'
                the digest will only use the normed path, size, and timestamp
                of any files found in the arguments. This value is used when
                determining whether a task is precalculated or its target
                files can be copied to an equivalent task. Note if
                ``hash_algorithm`` is 'sizetimestamp' the task will require the
                same base path files to determine equality. If it is a
                ``hashlib`` algorithm only file contents will be considered.
                If the value is 'exists' the only test for file equivalence
                will be if it exists on disk (True) or not (False).
            transient_run (bool): if True, this Task will be reexecuted
                even if it was successfully executed in a previous TaskGraph
                instance. If False, this Task will be skipped if it was
                executed successfully in a previous TaskGraph instance. One
                might wish to set `transient_run` to True on a Task that does
                some sort of initialization that's needed every time a
                TaskGraph is instantiated. Perhaps to acquire dynamic resources
                or authenticate permissions.

        Returns:
            Task which was just added to the graph or an existing Task that
            has the same signature and has already been added to the
            TaskGraph.

        Raises:
            ValueError if objects are passed to the dependent task list that
                are not Tasks.
            ValueError if ``add_task`` is invoked after the ``TaskGraph`` is
                closed.
            RuntimeError if ``add_task`` is invoked after ``TaskGraph`` has
                reached a terminate state.

        """
        try:
            if self._terminated:
                raise RuntimeError(
                    "add_task when Taskgraph is terminated.")
            if self._closed:
                raise ValueError(
                    "The task graph is closed and cannot accept more "
                    "tasks.")
            self._added_task_count += 1
            if args is None:
                args = []
            if kwargs is None:
                kwargs = {}
            if dependent_task_list is None:
                dependent_task_list = []
            if target_path_list is None:
                target_path_list = []
            if ignore_path_list is None:
                ignore_path_list = []

            # this is a pretty common error to accidentally not pass a
            # Task to the dependent task list.
            if any(not isinstance(task, Task)
                   for task in dependent_task_list):
                raise ValueError(
                    "Objects passed to dependent task list that are not "
                    "tasks: %s", dependent_task_list)

            target_path_list = [_normalize_path(path) for path in target_path_list]
            hash = get_task_hash(func, args, kwargs, target_path_list)
            print('hash:', hash, list(self._task_hash_map.keys()), (hash in self._task_hash_map))

            # it may be this task was already created in an earlier call,
            # use that object in its place
            if hash in self._task_hash_map:
                duplicate_task = self._task_hash_map[hash]
                new_task_target_set = set(sorted([
                    _normalize_path(path) for path in target_path_list]))
                duplicate_task_target_set = set(
                    duplicate_task._target_path_list)
                if new_task_target_set == duplicate_task_target_set:
                    LOGGER.warning(
                        "A duplicate task of %s was submitted",
                        self._task_hash_map[hash])
                    self._added_task_count -= 1
                    return duplicate_task
                disjoint_target_set = (
                    new_task_target_set.symmetric_difference(
                        duplicate_task_target_set))
                if len(disjoint_target_set) != (
                        len(new_task_target_set) +
                        len(duplicate_task_target_set)):
                    raise RuntimeError(
                        "A task was created that has the same arguments "
                        "as another task, but only partially different "
                        "expected target paths. This runs the risk of "
                        "unpredictably overwriting output so treating as "
                        "a runtime error. Existing task: %s" % (duplicate_task))

            task_name = '%s (%d)' % (task_name, len(self._task_hash_map))
            new_task = Task(
                task_name, func, args, kwargs, target_path_list,
                ignore_path_list, hash_target_files, ignore_directories,
                transient_run,
                priority, hash_algorithm,
                dependent_task_list,
                checkpoint_dir=self._taskgraph_cache_dir_path,
                executor_label=self.executor_label)

            self._task_hash_map[hash] = new_task
            print('keys:', list(self._task_hash_map.keys()))
            return new_task

        except Exception:
            # something went wrong, shut down the taskgraph
            LOGGER.exception(
                "Something went wrong when adding task %s, "
                "terminating taskgraph.", task_name)
            self._terminate()
            raise

    def _execution_monitor(self, monitor_wait_event):
        """Log state of taskgraph every ``self._reporting_interval`` seconds.

        Args:
            monitor_wait_event (threading.Event): used to sleep the monitor
                for``self._reporting_interval`` seconds, or to wake up to
                terminate for shutdown.

        Returns:
            None.

        """
        start_time = time.time()
        while True:
            if self._terminated:
                break
            active_task_count = len(self._active_task_list)
            active_task_message = '\n'.join(
                ['\t%s: executing for %.2fs' % (
                    task_name, time.time() - task_time)
                 for task_name, task_time in self._active_task_list])

            completed_tasks = len(self._completed_task_names)
            percent_complete = 0.0
            if self._added_task_count > 0:
                percent_complete = 100.0 * (
                    float(completed_tasks) / self._added_task_count)

            LOGGER.info(
                "\n\ttaskgraph execution status: tasks added: %d \n"
                "\ttasks complete: %d (%.1f%%) \n"
                "\ttasks executing (%d): graph is %s\n%s",
                self._added_task_count, completed_tasks, percent_complete,
                active_task_count,
                'closed' if self._closed else 'open',
                active_task_message)

            monitor_wait_event.wait(
                timeout=self._reporting_interval - (
                    (time.time() - start_time)) % self._reporting_interval)
        LOGGER.debug("_execution monitor shutting down")

    def join(self, timeout=None):
        """Join all threads in the graph.

        Args:
            timeout (float): if not none will attempt to join subtasks with
                this value. If a subtask times out, the whole function will
                timeout.

        Returns:
            True if successful join, False if timed out.

        """
        LOGGER.debug("joining taskgraph")
        try:
            LOGGER.debug("attempting to join threads")
            for task in self._task_hash_map.values():
                try:
                    task.join(timeout=timeout)
                except concurrent.futures._base.TimeoutError:
                    LOGGER.info(
                        "task %s timed out in graph join", task.task_name)
                    return False

            if self._closed:
                # Close down the taskgraph; ok if already terminated
                self._terminate()
            return True

        except Exception:
            # If there's an exception on a join it means that a task failed
            # to execute correctly. Print a helpful message then terminate the
            # taskgraph object.
            LOGGER.exception(
                "Exception raised when joining task %s. It's possible "
                "that this task did not cause the exception, rather another "
                "exception terminated the task_graph. Check the log to see "
                "if there are other exceptions.", task)
            self._terminate()
            raise

    def close(self):
        """Prevent future tasks from being added to the work queue."""
        LOGGER.debug("Closing taskgraph.")
        if self._closed:
            return
        self._closed = True
        # this wakes up all the executors and any that wouldn't otherwise
        # have work to do will see there are no tasks left and terminate
        LOGGER.debug("taskgraph closed")

    def _terminate(self):
        """Immediately terminate remaining task graph computation."""
        # print("terminate called; finalizing =", sys.is_finalizing(), flush=True)
        # traceback.print_stack()
        # LOGGER.debug(
        #     "Invoking terminate. already terminated? %s", self._terminated)
        if self._terminated:
            return
        self.pool.shutdown()
        try:
            # it's possible the global state is not well defined, so just in
            # case we'll wrap it all up in a try/except
            self._terminated = True

            # LOGGER.debug('taskgraph terminated')
        except Exception:
            LOGGER.exception(
                'ignoring an exception that occurred during _terminate')


class Task(object):
    """Encapsulates work/task state for multiprocessing."""

    def __init__(
            self, task_name, func, args, kwargs, target_path_list,
            ignore_path_list, hash_target_files, ignore_directories,
            transient_run, priority, hash_algorithm,
            dependent_task_list, checkpoint_dir, executor_label):
        """Make a Task.

        Args:
            task_name (int): unique task id from the task graph.
            func (function): a function that takes the argument list
               ``args``
            args (tuple): a list of arguments to pass to ``func``.  Can be
                None.
            kwargs (dict): keyword arguments to pass to ``func``.  Can be
                None.
            target_path_list (list): a list of filepaths that this task
                should generate.
            ignore_path_list (list): list of file paths that could be in
                args/kwargs that should be ignored when considering timestamp
                hashes.
            hash_target_files (bool): If True, the hash value of the target
                files will be recorded to determine if a future run of this
                function is precalculated. If False, this function only notes
                the existence of the target files before determining if
                a function call is precalculated.
            ignore_directories (bool): if the existence/timestamp of any
                directories discovered in args or kwargs is used as part
                of the work token hash.
            transient_run (bool): if True a call with an identical execution
                hash will be reexecuted on a subsequent instantiation of a
                future TaskGraph object. If a duplicate task is submitted
                to the same object it will not be re-run in any scenario.
                Otherwise if False, subsequent tasks with an identical
                execution hash will be skipped.
            priority (numeric): the priority of a task is considered when
                there is more than one task whose dependencies have been
                met and are ready for scheduling. Tasks are inserted into the
                work queue in order of decreasing priority. This value can be
                positive, negative, and/or floating point.
            hash_algorithm (string): either a hash function id that
                exists in hashlib.algorithms_available, 'sizetimestamp',
                or 'exists'. Any paths to actual files in the arguments will
                be digested with this algorithm. If value is 'sizetimestamp'
                the digest will only use the normed path, size, and timestamp
                of any files found in the arguments. If 'exists' will be
                considered the same file only if a file with the same filename
                exists on disk.
        """
        # sort the target path list because the order doesn't matter for
        # a result, but it would cause a task to be reexecuted if the only
        # difference was a different order.
        self._target_path_list = sorted([
            _normalize_path(path) for path in target_path_list])
        self.task_name = task_name
        ignore_path_list = [_normalize_path(path) for path in ignore_path_list]
        self._hash_algorithm = hash_algorithm
        if not hash_target_files:
            self._target_hash_algorithm = 'exists'
        else:
            self._target_hash_algorithm = self._hash_algorithm

        self._taskgraph_task_info = {
            'target_hash_algorithm': self._target_hash_algorithm,
            'func': func,
            'args': args,
            'kwargs': kwargs,
            'target_path_list': self._target_path_list,
            'ignore_path_list': ignore_path_list,
            'ignore_directories': ignore_directories,
            'checkpoint_dir': checkpoint_dir
        }

        # These are used to store and later access the result of the call.
        self._result = None

        print('executor label', executor_label)
        parsl_resource_specification = {}
        if executor_label == 'htex':
            parsl_resource_specification['priority'] = priority

        wrap_func = create_parsl_app(
            cache=not transient_run,
            executor_label=executor_label,
            ignore_for_cache=ignore_path_list,
            parsl_resource_specification=parsl_resource_specification)

        self.future = wrap_func(
            func, *args, **kwargs,
            _taskgraph_task_info=self._taskgraph_task_info,
            inputs=[task.future for task in dependent_task_list])

    def __repr__(self):
        """Create a string representation of a Task."""
        return f"Task object {id(self)} [{self.task_name}]"

    def _call(self, timeout=None):
        """Invoke this method to execute task.

        Precondition is that the Task dependencies are satisfied.

        Raises:
            RuntimeError if any target paths are not generated after the
                function call is complete.

        """
        self._result = self.future.result(timeout=timeout)

        # check that the target paths exist
        result_target_path_set = set(
            [x[0] for x in _get_file_stats(
                base_value=self._target_path_list,
                hash_algorithm=self._target_hash_algorithm,
                ignore_list=[],
                ignore_directories=False)])

        if set(self._target_path_list) != result_target_path_set:
            raise RuntimeError(
                "In Task: %s\nMissing expected target path results.\n"
                "Expected: %s\nObserved: %s\n" % (
                    self.task_name, self._target_path_list,
                    result_target_path_set))

        LOGGER.debug("successful run on task %s", self.task_name)

    def join(self, timeout=None):
        """Block until task is complete, raise exception if runtime failed."""
        LOGGER.debug(f'joining task {self.task_name}')
        self._call(timeout=timeout)
        return True

    def get(self, timeout=None):
        """Return the result of the ``func`` once it is ready.

        If ``timeout`` is None, this call blocks until the task is complete
        determined by a call to ``.join()``. Otherwise will wait up to
        ``timeout`` seconds before raising a``RuntimeError`` if exceeded.

        Args:
            timeout (float): if not None this parameter is a floating point
                number specifying a timeout for the operation in seconds.

        Returns:
            value of the result

        Raises:
            RuntimeError when ``timeout`` exceeded.

        """
        self.join(timeout)
        return self._result
