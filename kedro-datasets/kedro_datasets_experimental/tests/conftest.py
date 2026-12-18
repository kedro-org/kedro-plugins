"""
This file contains the fixtures that are reusable by any tests within
this directory. You don't need to import the fixtures as pytest will
discover them automatically. More info here:
https://docs.pytest.org/en/latest/fixture.html
"""

import sys
from pathlib import Path

import pytest
from kedro.io.core import generate_timestamp
from pytest import fixture

# The dependencies of these datasets can't be installed on Python 3.15 yet
_315_IGNORE = {"chromadb", "darts", "feast", "opik"}
_315_WINDOWS_IGNORE = {"faiss"}


def pytest_ignore_collect(collection_path: Path, config: pytest.Config) -> bool | None:
    if sys.version_info >= (3, 15):
        ignored = _315_IGNORE | (
            _315_WINDOWS_IGNORE if sys.platform == "win32" else set()
        )
        if collection_path.parent.name in ignored:
            return True
    return None


@fixture(params=[None])
def load_version(request):
    return request.param


@fixture(params=[None])
def save_version(request):
    return request.param or generate_timestamp()


@fixture(params=[None])
def load_args(request):
    return request.param


@fixture(params=[None])
def save_args(request):
    return request.param


@fixture(params=[None])
def fs_args(request):
    return request.param
