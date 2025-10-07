import os
from functools import lru_cache
from typing import Callable

from prefect import task
from prefect.blocks.core import Block
from prefect.cache_policies import INPUTS, TASK_SOURCE, Inputs
from prefect.filesystems import WritableFileSystem
from prefect_utils.util import get_func_module, ensure_block


def cached_task(
    func_arg=None,
    *,
    key_storage: str | None = None,
    exclude_kwargs: tuple[str] | None = None,
    **kwargs,
) -> Callable:
    """A wrapper around prefect.task that sets cache settings"""

    # Try and resolve storage block early
    _ = resolve_storage_block()

    def inner(func):
        key_storage_path = resolve_key_storage(key_storage=key_storage, func=func)
        block = resolve_storage_block()
        inputs = resolve_inputs(exclude_kwargs=exclude_kwargs)

        cache_policy = TASK_SOURCE + inputs
        return task(
            __fn=func,
            cache_policy=cache_policy,
            result_storage=block,
            result_storage_key=key_storage_path,
            **kwargs,
        )

    if callable(func_arg):
        return inner(func_arg)
    else:
        return inner


def resolve_inputs(exclude_kwargs: tuple[str] | None) -> Inputs:
    inputs = INPUTS
    if exclude_kwargs is not None:
        for kw in exclude_kwargs:
            inputs -= kw
    return inputs


@lru_cache(1)
def resolve_storage_block():
    block_slug = os.environ["PREFECT_UTIL_CACHE_STORAGE_BLOCK"]
    block = Block.load(block_slug)
    assert isinstance(block, WritableFileSystem)
    return block_slug


def resolve_key_storage(key_storage: str | None, func: Callable) -> str:
    if key_storage is None:
        return func_to_storage_key(func)
    else:
        ensure_block(key_storage)
        return key_storage


def func_to_storage_key(func: Callable) -> str:
    mod = get_func_module(func).split(".")[-1]
    name = func.__name__
    return f"{mod}.{name}"


@cached_task()
def mytask(a: int):
    return a + 1


if __name__ == "__main__":
    mytask.with_options(refresh_cache=True)(1)
