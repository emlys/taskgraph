import hashlib
import inspect
import logging
import os
import pickle
import pathlib
from parsl.dataflow.memoization import id_for_memo


LOGGER = logging.getLogger(__name__)
_VALID_PATH_TYPES = (str, pathlib.PurePath)
FUNC_SOURCE_MAP = {}


def get_task_hash_info(func, args, kwargs, target_path_list):
    """Return hash used to compare equality of task executions.

    Data used in the hash:

    - the __name__ of func, or '' if it has no __name__ attribute
    - the source code of func as returned by inspect.getsource, or
      '' if inspecting source isn't possible
    - 'cleaned' args and kwargs:

    """
    try:
        # memoize func source code because it's likely we'll import
        # the same func many times and reflection is slow
        if func not in FUNC_SOURCE_MAP:
            FUNC_SOURCE_MAP[func] = inspect.getsource(func)
        source_code = FUNC_SOURCE_MAP[func]
    except (IOError, TypeError):
        # many reasons for this, for example, frozen Python code won't
        # have source code, so just leave blank
        source_code = ''

    args_clean = []
    for index, arg in enumerate(args):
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
    for key, arg in sorted(kwargs.items()):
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

    return {
        'func_name': getattr(func, '__name__', ''),
        'args_clean': args_clean,
        'kwargs_clean': kwargs_clean,
        'source_code': source_code,
    }


def get_task_hash(func, args, kwargs, target_path_list):
    hash_info = get_task_hash_info(func, args, kwargs, target_path_list)
    argument_hash_string = ':'.join([
        repr(hash_info[key])
        for key in sorted(hash_info.keys())])
    return hashlib.sha1(
        argument_hash_string.encode('utf-8')).hexdigest()


def get_file_hash(base_value, hash_algorithm, ignore_list, ignore_directories):
    try:
        norm_path = _normalize_path(base_value)
        if os.path.exists(norm_path):
            if hash_algorithm == 'exists':
                return (norm_path, 'exists')
            else:
                return (norm_path, _hash_file(norm_path, hash_algorithm))
    except (OSError, ValueError):
        # I ran across a ValueError when one of the os.path functions
        # interpreted the value as a path that was too long.
        # OSErrors could happen if there's coincidentally a directory we
        # can't read or it's not a file or something else out of our
        # control
        LOGGER.exception(
            "base_value couldn't be analyzed somehow '%s'", base_value)


def _get_file_stats(
        base_value, hash_algorithm, ignore_list,
        ignore_directories):
    """Return fingerprints of any filepaths in ``base_value``.

    Args:
        base_value: any python value. Any file paths in ``base_value``
            should be processed with `_normalize_path`.
        hash_algorithm (string): either a hash function id that
            exists in hashlib.algorithms_available, 'exists', or
            'sizetimestamp'. Any paths to actual files in the arguments will be
            digested with this algorithm. If value is 'sizetimestamp' the
            digest will only use the normed path, size, and timestamp of any
            files found in the arguments. This value is used when
            determining whether a task is precalculated or its target
            files can be copied to an equivalent task. Note if
            ``hash_algorithm`` is 'sizetimestamp' the task will require the
            same base path files to determine equality. If it is a
            ``hashlib`` algorithm only file contents will be considered. If
            this value is 'exists' the value of the hash will be 'exists'.
        ignore_list (list): any paths found in this list are not included
            as part of the file stats. All paths in this list should be
            "os.path.norm"ed.
        ignore_directories (boolean): If True directories are not
            considered for filestats.


    Return:
        list of (path, digest) tuples for any filepaths found in
            base_value or nested in base value that are not otherwise
            ignored by the input parameters where digest is created by
            the hash algorithm specified in ``hash_algorithm``.

    """
    if isinstance(base_value, _VALID_PATH_TYPES):
        try:
            norm_path = _normalize_path(base_value)
            if norm_path not in ignore_list and (
                    not os.path.isdir(norm_path) or
                    not ignore_directories) and os.path.exists(norm_path):
                if hash_algorithm == 'exists':
                    yield (norm_path, 'exists')
                else:
                    yield (
                        norm_path, _hash_file(norm_path, hash_algorithm))
        except (OSError, ValueError):
            # I ran across a ValueError when one of the os.path functions
            # interpreted the value as a path that was too long.
            # OSErrors could happen if there's coincidentally a directory we
            # can't read or it's not a file or something else out of our
            # control
            LOGGER.exception(
                "base_value couldn't be analyzed somehow '%s'", base_value)
    elif isinstance(base_value, dict):
        for key in base_value.keys():
            value = base_value[key]
            for stat in _get_file_stats(
                    value, hash_algorithm, ignore_list, ignore_directories):
                yield stat
    elif isinstance(base_value, (list, set, tuple)):
        for value in base_value:
            for stat in _get_file_stats(
                    value, hash_algorithm, ignore_list, ignore_directories):
                yield stat


def _filter_non_files(
        base_value, keep_list, ignore_list, keep_directories):
    """Remove any values that are files not in ignore list or directories.

    Args:
        base_value: any python value. Any file paths in ``base_value``
            should be "os.path.norm"ed before this function is called.
            contains filepaths in any nested structure.
        keep_list (list): any paths found in this list are not filtered.
            All paths in this list should be "os.path.norm"ed.
        ignore_list (list): any paths found in this list are filtered.
        keep_directories (boolean): If True directories are not filtered
            out.

    Return:
        original ``base_value`` with any nested file paths for files that
        exist in the os.exists set to ``None``.

    """
    if isinstance(base_value, _VALID_PATH_TYPES):
        try:
            norm_path = _normalize_path(base_value)
            if norm_path not in ignore_list and (
                    norm_path in keep_list or ((
                        os.path.isdir(norm_path) and keep_directories) or (
                        not os.path.isfile(norm_path) and
                        not os.path.isdir(norm_path)))):
                return norm_path
            return None
        except (OSError, ValueError):
            # I ran across a ValueError when one of the os.path functions
            # interpreted the value as a path that was too long.
            # OSErrors could happen if there's coincidentally a directory we
            # can't read or it's not a file or something else out of our
            # control
            LOGGER.exception(
                "base_value couldn't be analyzed somehow '%s'", base_value)
    elif isinstance(base_value, dict):
        return {
            key: _filter_non_files(
                value, keep_list, ignore_list, keep_directories)
            for key, value in base_value.items()
        }
    elif isinstance(base_value, (list, set, tuple)):
        return type(base_value)([
            _filter_non_files(
                value, keep_list, ignore_list, keep_directories)
            for value in base_value])
    else:
        return base_value


def _scrub_task_args(base_value, target_path_list):
    """Attempt to convert ``base_value`` to canonical values.

    Any paths in ``base_value`` are normalized, any paths that are also in
    the``target_path_list`` are replaced with a placeholder so that if
    all other arguments are the same in ``base_value`` except target path
    name the function will hash to the same.

    This function can be called before the Task dependencies are satisfied
    since it doesn't inspect any file stats on disk.

    Attempts to standardize task arguments according to these rules:
    - if value is callable, return a string containing the __name__ and
      source code as returned by inspect.getsource
    - if value is a dict, return a copy of the dict where each value is
      replaced with the result of calling _scrub_task_args on the original
      value
    - if value is a list, set, or tuple, return a copy of where each value is
      replaced with the result of calling _scrub_task_args on the original
      value
    - if value is a string or pathlib.PurePath, attempt to convert into
      a normalized, normcase, absolute filepath string. if this normalized
      string exists in `target_path_list`, return 'in_target_path_list'
    - otherwise, return the value unchanged

    Args:
        base_value: any python value
        target_path_list (list): a list of strings that if found in
            ``base_value`` should be replaced with 'in_target_path' so

    Returns:
        base_value with any functions replaced as strings and paths in
            ``target_path_list`` with a 'target_path_list[n]' placeholder.

    """
    if callable(base_value):
        try:
            # memoize func source code because it's likely we'll import
            # the same func many times and reflection is slow
            if base_value not in FUNC_SOURCE_MAP:
                FUNC_SOURCE_MAP[base_value] = (
                    inspect.getsource(base_value)).replace(
                        ' ', '').replace('\t', '')
            source_code = FUNC_SOURCE_MAP[base_value]
        except (IOError, TypeError):
            # many reasons for this, for example, frozen Python code won't
            # have source code, so just leave blank
            source_code = ''
        return '%s:%s' % (base_value.__name__, source_code)
    elif isinstance(base_value, dict):
        result_dict = {}
        for key in base_value.keys():
            result_dict[key] = _scrub_task_args(
                base_value[key], target_path_list)
        return result_dict
    elif isinstance(base_value, (list, set, tuple)):
        result_list = []
        for value in base_value:
            result_list.append(_scrub_task_args(value, target_path_list))
        return type(base_value)(result_list)
    elif isinstance(base_value, _VALID_PATH_TYPES):
        normalized_path = _normalize_path(base_value)
        return normalized_path
        # if normalized_path in target_path_list:
        #     return 'in_target_path_list'
        # else:
        #     return normalized_path
    else:
        return base_value


def _hash_file(file_path, hash_algorithm, buf_size=2**20):
    """Return a hex digest of ``file_path``.

    Args:
        file_path (string): path to file to hash.
        hash_algorithm (string): a hash function id that exists in
            hashlib.algorithms_available or 'sizetimestamp'. If function id
            is in hashlib.algorithms_available, the file contents are hashed
            with that function and the fingerprint is returned. If value is
            'sizetimestamp' the size and timestamp of the file are returned
            in a string of the form
            '[sizeinbytes]:[lastmodifiedtime]'.
        buf_size (int): number of bytes to read from ``file_path`` at a time
            for digesting.

    Returns:
        a hash hex digest computed with hash algorithm ``hash_algorithm``
        of the binary contents of the file located at ``file_path``.

    """
    if hash_algorithm == 'sizetimestamp':
        norm_path = _normalize_path(file_path)
        # Using nanosecond resolution for mtime (instead of the
        # usual float result of os.path.getmtime()) allows us to
        # precisely compare modification time because we're
        # comparing ints: st_mtime_ns always returns an int.
        #
        # Timestamp resolution: the python docs note that "many
        # filesystems do not provide nanosecond precision".
        # This is true (e.g. FAT, FAT32 timestamps are only
        # accurate to within 2 seconds), but the data read from the
        # filesystem will be consistent. This lets us know
        # whether the timestamp changed.  This also means that, on
        # FAT filesystems, if a file is changed within 2s of its
        # creation time, we might not be able to detect it.  This
        # is a weakness of FAT, not taskgraph.
        return '%d::%i::%s' % (
            os.path.getsize(norm_path), os.stat(norm_path).st_mtime_ns,
            norm_path)
    hash_func = hashlib.new(hash_algorithm)
    with open(file_path, 'rb') as f:
        binary_data = f.read(buf_size)
        while binary_data:
            hash_func.update(binary_data)
            binary_data = f.read(buf_size)
    return hash_func.hexdigest()


def _normalize_path(path):
    """Convert ``path`` into normalized, normcase, absolute filepath."""
    if not isinstance(path, _VALID_PATH_TYPES):
        raise ValueError("path must be a string or pathlib.PurePath")
    norm_path = os.path.normpath(path)
    try:
        abs_path = os.path.abspath(norm_path)
    except TypeError:
        # this occurs when encountering VERY long strings that might be
        # interpreted as paths
        LOGGER.warning(
            "failed to abspath %s so returning normalized path instead")
        abs_path = norm_path
    return os.path.normcase(abs_path)
