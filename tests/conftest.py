import os
from unittest.mock import MagicMock

import pytest
from prefect.blocks.core import Block
from prefect.filesystems import WritableFileSystem

# Set environment variable before any imports happen
os.environ["PREFECT_UTIL_CACHE_STORAGE_BLOCK"] = "mock-block"

# Mock Block.load at module level to prevent actual Prefect block loading
_original_load = None


def _mock_load(_):
    """Mock implementation of Block.load that returns a WritableFileSystem"""

    # Create a mock that is recognized as a WritableFileSystem
    mock_block = MagicMock(spec=WritableFileSystem)
    return mock_block


# Patch Block.load before test collection

_original_load = Block.load
Block.load = _mock_load


@pytest.fixture(scope="session", autouse=True)
def cleanup():
    """Clean up mocks after tests"""
    yield
    # Restore original if needed
    if _original_load:
        Block.load = _original_load
