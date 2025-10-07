import inspect
import logging
import os
import site
import warnings
from collections.abc import Callable


def path_to_module(path: str):
    """
    Convert a path to a module path.

    >>> path_to_module("package/util.py")
    "package.util"

    """
    return path.replace("/", ".").replace(".py", "")


def site_packages_path() -> str:
    return site.getsitepackages()[0]


def is_site_packages(file: str) -> bool:
    site_path = site_packages_path()
    return file.startswith(site_path)


def fix_module_name(fn: Callable) -> str:
    module = fn.__module__
    if module and (module == "__main__" or module.startswith("__prefect_loader_")):
        file = inspect.getfile(fn)
        if is_site_packages(file):
            relative_path = file.replace(site_packages_path(), "").lstrip("/")
            module = path_to_module(relative_path)
        else:
            # Fallback: use just the filename without path/extension as module
            module = os.path.basename(file).replace(".py", "")

    return module


def get_func_module(func: Callable) -> str:
    mod = fix_module_name(func)
    if mod in ("__main__", "__prefect_loader__"):
        file = inspect.getfile(func)
        if is_site_packages(file):
            relative_path = file.replace(site_packages_path(), "").lstrip("/")
            mod = path_to_module(relative_path)
        else:
            warnings.warn(
                "Could not find module name for task - task caching may not work properly",
            )
    logging.debug(f"get_func_module: using module: {mod}")
    return mod


def ensure_block(name: str):
    pass
