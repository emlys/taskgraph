import hashlib
import inspect
import logging
import logging.handlers
import os
import pathlib
import pickle
import pprint
import threading
import types
from concurrent.futures import Future
from functools import lru_cache
from typing import Any, Dict, List, Literal, Optional, Sequence

from parsl.dataflow.taskrecord import TaskRecord
from parsl.errors import ConfigurationError
from parsl.utils import Timer
from parsl.utils import get_all_checkpoints
from parsl.dataflow.memoization import BasicMemoizer, id_for_memo
from parsl.dataflow.memoization import CheckpointCommand
from parsl.dataflow.errors import BadCheckpoint
from .utils import _filter_non_files, _get_file_stats, \
    _normalize_path, get_task_hash_info, _scrub_task_args, get_file_hash

LOGGER = logging.getLogger(__name__)
_VALID_PATH_TYPES = (str, pathlib.PurePath)
FUNC_SOURCE_MAP = {}


def obj_for_memo(obj: object, output_ref: bool = False) -> bytes:

    if isinstance(obj, list):
        if type(obj) is not list:
            raise ValueError("id_for_memo_list cannot work on subclasses of list")
        normalized_list = []
        for e in obj:
            normalized_list.append(obj_for_memo(e, output_ref=output_ref))
        return normalized_list

    if isinstance(obj, tuple):
        if type(obj) is not tuple:
            raise ValueError("id_for_memo_tuple cannot work on subclasses of tuple")
        normalized_list = []
        for e in obj:
            normalized_list.append(obj_for_memo(e, output_ref=output_ref))
        return normalized_list

    if isinstance(obj, dict):
        if type(obj) is not dict:
            raise ValueError("id_for_memo_dict cannot work on subclasses of dict")
        return {
            obj_for_memo(k): obj_for_memo(obj[k], output_ref=output_ref)
            for k in sorted(obj.keys())}

    if isinstance(obj, types.FunctionType):
        return ["types.FunctionType", obj.__name__, obj.__module__]

    return obj


@id_for_memo.register(object)
def id_for_memo(obj: object, output_ref: bool = False) -> bytes:
    return pickle.dumps(obj_for_memo(obj))


# # overwrite parsl's default function serializer to include the source code
# #
# # the LRU cache decorator must be applied closer to the id_for_memo_function call
# # that the .register() call, so that the cache-decorated version is registered.
# @id_for_memo.register(types.FunctionType)
# @lru_cache()
# def id_for_memo_function(f: types.FunctionType, output_ref: bool = False) -> bytes:
#     """Checkpoint a function based on its name, module, and source code."""
#     try:
#         # memoize func source code because it's likely we'll import
#         # the same func many times and reflection is slow
#         if f not in FUNC_SOURCE_MAP:
#             FUNC_SOURCE_MAP[f] = inspect.getsource(f)
#         source_code = FUNC_SOURCE_MAP[f]
#     except (IOError, TypeError):
#         # many reasons for this, for example, frozen Python code won't
#         # have source code, so just leave blank
#         source_code = ''
#     return pickle.dumps(["types.FunctionType", f.__name__, f.__module__, source_code])


# @id_for_memo.register(str)
# @id_for_memo.register(pathlib.PurePath)
# def id_for_memo_path(p, output_ref: bool = False) -> bytes:
#     return _normalize_path(p)


class TaskGraphMemoizer(BasicMemoizer):
    """Memoizer is responsible for ensuring that identical work is not repeated.

    When a task is repeated, i.e., the same function is called with the same exact arguments, the
    result from a previous execution is reused. `wiki <https://en.wikipedia.org/wiki/Memoization>`_

    The memoizer implementation here does not collapse duplicate calls
    at call time, but works **only** when the result of a previous
    call is available at the time the duplicate call is made.

    For instance::

       No advantage from                 Memoization helps
       memoization here:                 here:

        TaskA                            TaskB
          |   TaskA                        |
          |     |   TaskA                done  (TaskB)
          |     |     |                                (TaskB)
        done    |     |
              done    |
                    done

    The memoizer creates a lookup table by hashing the function name
    and its inputs, and storing the results of the function.

    When a task is ready for launch, i.e., all of its arguments
    have resolved, we add its hash to the task datastructure.

    """

    hash_algorithm: str = 'sizetimestamp'

    def is_precalculated(
            self, task, target_hash_algorithm, func, args, kwargs,
            target_path_list, ignore_path_list, ignore_directories):
        """Return true if _call need not be invoked.

        If the task has been precalculated it will fetch the return result from
        the previous run.

        Returns:
            True if the Task's target paths exist in the same state as the
            last recorded run at the time this function is called. It is
            possible this value could change without running the Task if
            input parameter file stats change. False otherwise.

        """
        print('is precalculated?')

        print(task['func'], func)
        print(task['args'], args)
        print(target_path_list)

        try:
            # memoize func source code because it's likely we'll import
            # the same func many times and reflection is slow
            if task['func'] not in FUNC_SOURCE_MAP:
                FUNC_SOURCE_MAP[task['func']] = inspect.getsource(task['func'])
            source_code = FUNC_SOURCE_MAP[task['func']]
        except (IOError, TypeError):
            # many reasons for this, for example, frozen Python code won't
            # have source code, so just leave blank
            source_code = ''

        args_clean = []
        for index, arg in enumerate(task['args']):
            try:
                scrubbed_value = _scrub_task_args(arg, target_path_list)
                _ = pickle.dumps(scrubbed_value)
                args_clean.append(scrubbed_value)
            except TypeError:
                LOGGER.warning(
                    "could not pickle argument at index %d (%s). "
                    "Skipping argument which means it will not be considered "
                    "when calculating whether inputs have been changed "
                    "on a successive run.", index, arg)

        kwargs_clean = {}
        # iterate through sorted order so we get the same hash result with the
        # same set of kwargs irrespective of the item dict order.
        for key, arg in sorted(task['kwargs'].items()):
            if key == 'parsl_resource_specification':
                continue
            try:
                scrubbed_value = _scrub_task_args(arg, target_path_list)
                _ = pickle.dumps(scrubbed_value)
                kwargs_clean[key] = scrubbed_value
            except TypeError:
                LOGGER.warning(
                    "could not pickle kw argument %s (%s) scrubbed to %s. "
                    "Skipping argument which means it will not be considered "
                    "when calculating whether inputs have been changed "
                    "on a successive run.", key, arg, scrubbed_value)

        task_hash_info = {
            'func_name': getattr(task['func'], '__name__', ''),
            'args_clean': args_clean,
            'kwargs_clean': kwargs_clean,
            'source_code': source_code,
        }

        print('task hash info:', task_hash_info)

        file_stat_list = []
        for target_path in target_path_list:
            if not os.path.exists(_normalize_path(target_path)):
                LOGGER.debug(f'Could not create a hash because {target_path} does not exist.')
                return False
            file_stat_list.append(get_file_hash(
                target_path,
                hash_algorithm=target_hash_algorithm,
                ignore_list=target_path_list + ignore_path_list,
                ignore_directories=ignore_directories))

        for arg in args:
            if isinstance(arg, _VALID_PATH_TYPES):
                file_stat_list.append(get_file_hash(
                    arg,
                    hash_algorithm=target_hash_algorithm,
                    ignore_list=target_path_list + ignore_path_list,
                    ignore_directories=ignore_directories))

        for key, val in kwargs.items():
            if isinstance(val, _VALID_PATH_TYPES):
                file_stat_list.append(get_file_hash(
                    val,
                    hash_algorithm=target_hash_algorithm,
                    ignore_list=target_path_list + ignore_path_list,
                    ignore_directories=ignore_directories))

        other_arguments = _filter_non_files(
            [args_clean, kwargs_clean],
            target_path_list,
            ignore_path_list,
            ignore_directories)

        try:
            # # if kwargs contains an outputs parameter, that parameter is removed
            # # and normalised differently - with output_ref set to True.
            # # kwargs listed in ignore_for_cache will also be removed
            # ignore_list = task['ignore_for_cache']

            # LOGGER.debug("Ignoring these kwargs for checkpointing: %s", ignore_list)
            # for k in ignore_list:
            #     LOGGER.debug("Ignoring kwarg %s", k)
            #     del filtered_kw[k]

            # add the file stat list to the already existing reexecution info
            # dictionary that contains stats that should not change whether
            # files have been created/updated/or not.
            reexecution_info = {
                'func': task['func'],
                'args_clean': args_clean,
                'kwargs_clean': kwargs_clean,
                'source_code_hash': hashlib.sha1(
                    source_code.encode('utf-8')).hexdigest(),
                'file_stat_list': file_stat_list,
                'other_arguments': other_arguments
            }

            picklable_info = obj_for_memo(reexecution_info)
            import pprint
            print('picklable:')
            pprint.pprint(picklable_info)

            binary_reexecution_info = id_for_memo(picklable_info)

            hashsum = hashlib.md5(binary_reexecution_info).hexdigest()
            LOGGER.debug("Task {} has memoization hash {}".format(task['id'], hashsum))
            task['hashsum'] = hashsum

            print('lookup table:', self.memo_lookup_table)

            checkpoint_dir = task['kwargs']['_taskgraph_task_info']['checkpoint_dir']
            if checkpoint_dir in self.memo_lookup_table:
                print('yes', hashsum)
                if hashsum in self.memo_lookup_table[checkpoint_dir]:
                    return True
                else:
                    return False
            else:
                LOGGER.info('task checkpoint dir has not been loaded')
                return False
        except EOFError:
            LOGGER.exception("EOFError")
            return False

    def check_memo(self, task: TaskRecord) -> Optional[Future[Any]]:
        """Create a hash of the task and its inputs and check the lookup table for this hash.

        If present, the results are returned.

        Args:
            - task(task) : task from the dfk.tasks table

        Returns:
            - Result of the function if present in table, wrapped in a Future

        This call will also set task['hashsum'] to the unique hashsum for the func+inputs.
        """
        task_id = task['id']

        if not self.memoize or not task['memoize']:
            task['hashsum'] = None
            LOGGER.debug("Task {} will not be memoized".format(task_id))
            return None

        result = None
        if self.is_precalculated(
                task=task,
                target_hash_algorithm=task['kwargs']['_taskgraph_task_info']['target_hash_algorithm'],
                func=task['kwargs']['_taskgraph_task_info']['func'],
                args=task['kwargs']['_taskgraph_task_info']['args'],
                kwargs=task['kwargs']['_taskgraph_task_info']['kwargs'],
                target_path_list=task['kwargs']['_taskgraph_task_info']['target_path_list'],
                ignore_path_list=task['kwargs']['_taskgraph_task_info']['ignore_path_list'],
                ignore_directories=task['kwargs']['_taskgraph_task_info']['ignore_directories']):
            checkpoint_dir = task['kwargs']['_taskgraph_task_info']['checkpoint_dir']
            result = self.memo_lookup_table[checkpoint_dir][task['hashsum']]
            LOGGER.info("Task %s using result from cache", task_id)
        else:
            LOGGER.info("Task %s had no result in cache", task_id)

        assert isinstance(result, Future) or result is None
        return result

    def add_checkpoint_dir(self, checkpoint_dir):
        self.memo_lookup_table[checkpoint_dir] = self.load_checkpoints(
            get_all_checkpoints(checkpoint_dir))

    def start(self, *, run_dir: str, config_run_dir: str) -> None:

        self.run_dir = run_dir
        self.config_run_dir = config_run_dir

        if self.memoize:
            LOGGER.info("App caching enabled")
            self.memo_lookup_table = {}
        else:
            LOGGER.info("App caching disabled for all apps")

        if self.checkpoint_mode == "periodic":
            if self.checkpoint_period is None:
                raise ConfigurationError("Checkpoint period must be specified with periodic checkpoint mode")
            else:
                try:
                    h, m, s = map(int, self.checkpoint_period.split(':'))
                except Exception:
                    raise ConfigurationError("invalid checkpoint_period provided: {0} expected HH:MM:SS".format(self.checkpoint_period))
                checkpoint_period = (h * 3600) + (m * 60) + s
                self._checkpoint_timer = Timer(self.checkpoint_queue, interval=checkpoint_period, name="Checkpoint")

    def _load_checkpoints(self, checkpointDirs: Sequence[str]) -> Dict[str, Future[Any]]:
        """Load a checkpoint file into a lookup table.

        The data being loaded from the pickle file mostly contains input
        attributes of the task: func, args, kwargs, env...
        To simplify the check of whether the exact task has been completed
        in the checkpoint, we hash these input params and use it as the key
        for the memoized lookup table.

        Args:
            - checkpointDirs (list) : List of filepaths to checkpoints
              Eg. ['runinfo/001', 'runinfo/002']

        Returns:
            - memoized_lookup_table (dict)
        """
        print('load checkpoints')
        memo_lookup_table = {}

        for checkpoint_dir in checkpointDirs:
            LOGGER.info("Loading checkpoints from {}".format(checkpoint_dir))
            checkpoint_file = os.path.join(checkpoint_dir, 'tasks.pkl')
            print(checkpoint_file)
            try:
                with open(checkpoint_file, 'rb') as f:
                    while True:
                        try:
                            data = pickle.load(f)
                            # Copy and hash only the input attributes
                            memo_fu: Future = Future()
                            assert data['exception'] is None
                            memo_fu.set_result(data['result'])
                            memo_lookup_table[data['hash']] = memo_fu

                        except EOFError:
                            # Done with the checkpoint file
                            break
            except FileNotFoundError:
                reason = "Checkpoint file was not found: {}".format(
                    checkpoint_file)
                LOGGER.error(reason)
                raise BadCheckpoint(reason)
            except Exception as ex:
                reason = "Failed to load checkpoint: {}".format(
                    checkpoint_file)
                LOGGER.error(reason)
                raise BadCheckpoint(reason)

            LOGGER.info("Completed loading checkpoint: {0} with {1} tasks".format(checkpoint_file,
                                                                                  len(memo_lookup_table.keys())))
        print(memo_lookup_table)
        return memo_lookup_table

    def _update_memo(self, task: TaskRecord) -> None:
        """Updates the memoization lookup table with the result from a task.
        This doesn't move any values around but associates the memoization
        hashsum with the completed (by success or failure) AppFuture.

        Args:
             - task (TaskRecord) : A task record from dfk.tasks
        """
        task_id = task['id']
        self.is_precalculated(
            task=task,
            target_hash_algorithm=task['kwargs']['_taskgraph_task_info']['target_hash_algorithm'],
            func=task['kwargs']['_taskgraph_task_info']['func'],
            args=task['kwargs']['_taskgraph_task_info']['args'],
            kwargs=task['kwargs']['_taskgraph_task_info']['kwargs'],
            target_path_list=task['kwargs']['_taskgraph_task_info']['target_path_list'],
            ignore_path_list=task['kwargs']['_taskgraph_task_info']['ignore_path_list'],
            ignore_directories=task['kwargs']['_taskgraph_task_info']['ignore_directories'])

        if not self.memoize or not task['memoize'] or 'hashsum' not in task:
            return

        if not isinstance(task['hashsum'], str):
            LOGGER.error("Attempting to update app cache entry but hashsum is not a string key")
            return

        checkpoint_dir = task['kwargs']['_taskgraph_task_info']['checkpoint_dir']
        if task['hashsum'] in self.memo_lookup_table[checkpoint_dir]:
            LOGGER.info(f"Replacing app cache entry {task['hashsum']} with result from task {task_id}")
        else:
            LOGGER.debug(f"Storing app cache entry {task['hashsum']} with result from task {task_id}")
        self.memo_lookup_table[checkpoint_dir][task['hashsum']] = task['app_fu']

    def _checkpoint_these_tasks(self, checkpoint_queue: List[CheckpointCommand]) -> None:
        """Play a sequence of CheckpointCommands into a checkpoint file.

        The checkpoint lock must be held when invoking this method.
        """

        # This checks that the lock is held, at least, but does not check that
        # it is held by the current thread - threading.Lock does not have a
        # concept of locking thread for threading.Lock.
        assert self._checkpoint_lock.locked(), "checkpoint system should be locked"

        count = 0

        for cc in checkpoint_queue:
            if cc.exception is None:
                checkpoint_dir = pathlib.Path(cc.task_record['kwargs'][
                    '_taskgraph_task_info']['checkpoint_dir']
                ) / 'all_runs' / 'checkpoint'
                if not os.path.exists(checkpoint_dir):
                    os.makedirs(checkpoint_dir, exist_ok=True)
                checkpoint_filepath = checkpoint_dir / 'tasks.pkl'
                with open(checkpoint_filepath, 'ab') as f:
                    hashsum = cc.task_record['hashsum']
                    if not hashsum:
                        continue
                    t = {'hash': hashsum, 'exception': None, 'result': cc.result}

                    # We are using pickle here since pickle dumps to a file in 'ab'
                    # mode behave like a incremental log.
                    pickle.dump(t, f)
                    count += 1
                    LOGGER.debug("Task %s checkpointed", cc.task_record['id'])

        self.checkpointed_tasks += count

        if count == 0:
            if self.checkpointed_tasks == 0:
                LOGGER.warning("No tasks checkpointed so far in this run. Please ensure caching is enabled")
            else:
                LOGGER.debug("No tasks checkpointed in this pass.")
        else:
            LOGGER.info("Done checkpointing {} tasks".format(count))
