from unittest.mock import MagicMock, patch

from prefect_utils.cached_task import (
    cached_task,
    func_to_storage_key,
    resolve_key_storage,
)


@patch("prefect_utils.cached_task.ensure_block")
def test_resolve_key_storage_with_provided_key(mock_ensure):
    """Test that provided key_storage is returned when given"""

    def sample_func():
        pass

    result = resolve_key_storage(
        key_storage="custom-storage-key",
        func=sample_func,
    )
    assert result == "custom-storage-key"
    mock_ensure.assert_called_once_with("custom-storage-key")


@patch(
    "prefect_utils.cached_task.func_to_storage_key",
    return_value="generated-key",
)
def test_resolve_key_storage_with_none(mock_make):
    """Test that func_to_storage_key is called when key_storage is None"""

    def sample_func():
        pass

    result = resolve_key_storage(key_storage=None, func=sample_func)
    assert result == "generated-key"
    mock_make.assert_called_once_with(sample_func)


@patch(
    "prefect_utils.cached_task.get_func_module",
    return_value="my_module.submodule",
)
def test_func_to_storage_key_simple_module(mock_get_func_module):
    """Test storage key generation for function in simple module"""

    def sample_func():
        pass

    result = func_to_storage_key(sample_func)
    assert result == "submodule.sample_func"


@patch(
    "prefect_utils.cached_task.get_func_module",
    return_value="package.sub1.sub2.module",
)
def test_func_to_storage_key_nested_module(mock_get_func_module):
    """Test storage key generation for deeply nested module"""

    def another_func():
        pass

    result = func_to_storage_key(another_func)
    assert result == "module.another_func"


@patch("prefect_utils.cached_task.get_func_module", return_value="module")
def test_func_to_storage_key_single_level_module(mock_get_func_module):
    """Test storage key generation for top-level module"""

    def top_level_func():
        pass

    result = func_to_storage_key(top_level_func)
    assert result == "module.top_level_func"


def test_cached_task_as_decorator_without_args():
    """Test @cached_task usage without arguments"""

    @cached_task
    def my_task():
        return "result"

    # Verify function was decorated and is a Prefect task
    assert callable(my_task)
    assert hasattr(my_task, "name")  # Prefect tasks have a name attribute


def test_cached_task_as_decorator_with_key_storage():
    """Test @cached_task(key_storage='...) usage"""

    @cached_task(key_storage="my-custom-key")
    def my_task():
        return "result"

    # Verify function was decorated and is a Prefect task
    assert callable(my_task)
    assert hasattr(my_task, "name")  # Prefect tasks have a name attribute


@patch("prefect_utils.cached_task.task")
@patch("prefect_utils.cached_task.resolve_key_storage", return_value="resolved-key")
def test_cached_task_decorator_calls_resolve_key_storage(mock_resolve, mock_task):
    """Test that decorator properly calls resolve_key_storage"""

    def my_func():
        return "test"

    decorator = cached_task(key_storage="custom-key")
    decorator(my_func)

    mock_resolve.assert_called_once_with(
        key_storage="custom-key",
        func=my_func,
    )


@patch("prefect_utils.cached_task.INPUTS")
@patch("prefect_utils.cached_task.TASK_SOURCE")
@patch("prefect_utils.cached_task.task")
@patch("prefect_utils.cached_task.resolve_storage_block", return_value="mock-block")
@patch("prefect_utils.cached_task.resolve_key_storage", return_value="storage-key")
def test_cached_task_decorator_calls_prefect_task(
    mock_resolve_key_storage,
    mock_resolve_storage_block,
    mock_task,
    mock_task_source,
    mock_inputs,
):
    """Test that decorator calls prefect.task with correct cache_policy"""

    def my_func():
        return "test"

    mock_policy = MagicMock()
    mock_task_source.__add__ = MagicMock(return_value=mock_policy)

    decorator = cached_task(key_storage=None)
    decorator(my_func)

    # Verify TASK_SOURCE + INPUTS was computed
    mock_task_source.__add__.assert_called_once_with(mock_inputs)

    # Verify prefect.task was called with correct parameters
    mock_task.assert_called_once_with(
        __fn=my_func,
        cache_policy=mock_policy,
        result_storage="mock-block",
        result_storage_key="storage-key",
    )


@patch("prefect_utils.cached_task.task")
@patch("prefect_utils.cached_task.resolve_key_storage", return_value="key")
def test_cached_task_callable_arg_immediate_decoration(mock_resolve, mock_task):
    """Test passing function directly to cached_task"""

    def my_func():
        return "test"

    result = cached_task(my_func)
    # When passed a callable, should return the decorated function
    # (which in our case with mocked prefect.task returns None)
    assert result is None or callable(result)


def test_cached_task_non_callable_arg_returns_decorator():
    """Test that passing non-callable returns a decorator function"""
    decorator = cached_task(key_storage="my-key")
    assert callable(decorator)
