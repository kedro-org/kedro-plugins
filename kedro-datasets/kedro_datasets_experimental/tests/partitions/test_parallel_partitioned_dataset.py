from __future__ import annotations

import logging
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from kedro.io.core import AbstractDataset, DatasetError

from kedro_datasets_experimental.partitions import (
    ParallelPartitionedDataset,
    parallel_partitioned_dataset,
)


def _make_recording_dataset(
    *,
    barrier: threading.Barrier | None = None,
    fail_on: set[str] | None = None,
) -> tuple[type[AbstractDataset[str, str]], list[str]]:
    """Create an isolated dataset class per test to avoid cross-test state leaks."""
    saved_paths: list[str] = []
    lock = threading.Lock()
    fail_targets = set(fail_on or ())

    class _RecordingDataset(AbstractDataset[str, str]):
        def __init__(self, filepath: str) -> None:
            self._filepath = Path(filepath)

        def load(self) -> str:
            return self._filepath.read_text(encoding="utf-8")

        def save(self, data: str) -> None:
            if barrier is not None:
                barrier.wait(timeout=10.0)
            if self._filepath.stem in fail_targets:
                raise RuntimeError(f"write failed for {self._filepath.stem}")
            self._filepath.parent.mkdir(parents=True, exist_ok=True)
            self._filepath.write_text(data, encoding="utf-8")
            with lock:
                saved_paths.append(str(self._filepath))

        def _describe(self) -> dict[str, Any]:
            return {"filepath": str(self._filepath)}

    return _RecordingDataset, saved_paths


class TestParallelPartitionedDataset:
    def test_save_and_load_eager_in_parallel(self, tmp_path: Path):
        barrier = threading.Barrier(3)
        dataset_cls, saved_paths = _make_recording_dataset(barrier=barrier)
        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset=dataset_cls,
            filename_suffix=".txt",
            save_lazily=False,
            max_workers=3,
        )
        data = {"p1": "v1", "p2": "v2", "p3": "v3"}

        dataset.save(data)
        loaded = dataset.load()

        assert {k: fn() for k, fn in loaded.items()} == data
        assert len(saved_paths) == 3
        assert dataset.exists()

    def test_save_and_load_lazily_in_parallel(self, tmp_path: Path):
        barrier = threading.Barrier(3)
        dataset_cls, saved_paths = _make_recording_dataset(barrier=barrier)

        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset=dataset_cls,
            filename_suffix=".txt",
            save_lazily=True,
            max_workers=3,
        )

        def _make_loader(val: str):
            return lambda: val

        data = {
            "p1": _make_loader("one"),
            "p2": _make_loader("two"),
            "p3": _make_loader("three"),
        }

        dataset.save(data)
        loaded = dataset.load()

        assert {k: fn() for k, fn in loaded.items()} == {
            "p1": "one",
            "p2": "two",
            "p3": "three",
        }
        assert len(saved_paths) == 3

    @pytest.mark.parametrize("max_workers", [None, 1])
    def test_valid_max_workers_none_and_one(
        self, tmp_path: Path, max_workers: int | None
    ):
        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset="text.TextDataset",
            filename_suffix=".txt",
            max_workers=max_workers,
        )
        data = {"a": "1", "b": "2", "c": "3"}

        dataset.save(data)
        assert {k: fn() for k, fn in dataset.load().items()} == data

    def test_nested_partition_paths(self, tmp_path: Path):
        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset="text.TextDataset",
            filename_suffix=".txt",
            max_workers=2,
        )
        data = {
            "2026/01/part_a": "jan-a",
            "2026/01/part_b": "jan-b",
            "2026/02/part_c": "feb-c",
        }

        dataset.save(data)
        loaded = dataset.load()

        assert {k: fn() for k, fn in loaded.items()} == data

    def test_save_lazily_false_does_not_call_callable(self, tmp_path: Path):
        called = False

        def _not_called() -> str:
            nonlocal called
            called = True
            return "should not run"

        class _CallableCheckDataset(AbstractDataset[Any, Any]):
            def __init__(self, filepath: str) -> None:
                self._filepath = Path(filepath)

            def load(self) -> str:
                return self._filepath.read_text(encoding="utf-8")

            def save(self, data: Any) -> None:
                assert callable(data)
                self._filepath.parent.mkdir(parents=True, exist_ok=True)
                self._filepath.write_text("received-callable", encoding="utf-8")

            def _describe(self) -> dict[str, Any]:
                return {"filepath": str(self._filepath)}

        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset=_CallableCheckDataset,
            save_lazily=False,
            max_workers=1,
        )
        dataset.save({"p1": _not_called})

        assert not called
        assert dataset.load()["p1"]() == "received-callable"

    @pytest.mark.parametrize("bad_workers", [0, -1, -10, True, False, 1.5, "2"])
    def test_invalid_max_workers_raises(self, tmp_path: Path, bad_workers: Any):
        with pytest.raises(
            DatasetError, match="'max_workers' must be a positive integer or None"
        ):
            ParallelPartitionedDataset(
                path=tmp_path,
                dataset="text.TextDataset",
                max_workers=bad_workers,
            )

    @pytest.mark.parametrize("bad_flag", ["false", "true", 0, 1, None])
    def test_invalid_ignore_save_errors_raises(self, tmp_path: Path, bad_flag: Any):
        with pytest.raises(
            DatasetError, match="'ignore_save_errors' must be a boolean"
        ):
            ParallelPartitionedDataset(
                path=tmp_path,
                dataset="text.TextDataset",
                ignore_save_errors=bad_flag,
            )

    def test_save_error_propagates_and_cancels_queued_futures(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        # With max_workers=1, if the single worker pulls "b_blocker" before the
        # main thread calls shutdown(cancel_futures=True), "b_blocker" holds the
        # worker until "c_queued" is cancelled, guaranteeing "c_queued" never runs.
        c_done = threading.Event()
        submitted_futures: list[Future[Any]] = []

        class _TrackingExecutor(ThreadPoolExecutor):
            def submit(self, fn: Any, /, *args: Any, **kwargs: Any) -> Future[Any]:
                future = super().submit(fn, *args, **kwargs)
                submitted_futures.append(future)
                if len(submitted_futures) == 3:
                    future.add_done_callback(lambda _: c_done.set())
                return future

        monkeypatch.setattr(
            parallel_partitioned_dataset, "ThreadPoolExecutor", _TrackingExecutor
        )

        def _b_blocker() -> str:
            c_done.wait(timeout=5.0)
            return "y"

        c_called = False

        def _c_queued() -> str:
            nonlocal c_called
            c_called = True
            return "z"

        dataset_cls, saved_paths = _make_recording_dataset(fail_on={"a_fail"})
        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset=dataset_cls,
            filename_suffix=".txt",
            max_workers=1,
        )

        with pytest.raises(DatasetError, match="write failed for a_fail"):
            dataset.save(
                {"a_fail": "x", "b_blocker": _b_blocker, "c_queued": _c_queued}
            )

        assert submitted_futures[2].cancelled()
        assert not c_called
        assert all(not p.endswith("c_queued.txt") for p in saved_paths)

    def test_save_error_invalidates_cache(self, tmp_path: Path):
        dataset_cls, _ = _make_recording_dataset(fail_on={"z_bad"})
        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset=dataset_cls,
            filename_suffix=".txt",
            max_workers=1,
        )

        with pytest.raises(DatasetError, match="write failed for z_bad"):
            dataset.save({"a_good": "ok", "z_bad": "fail"})

        loaded = dataset.load()
        assert list(loaded.keys()) == ["a_good"]
        assert loaded["a_good"]() == "ok"

    def test_lazy_callable_error_propagates_without_instantiating_dataset(
        self, tmp_path: Path
    ):
        instantiated_paths: list[str] = []

        class _NoInitDataset(AbstractDataset[str, str]):
            def __init__(self, filepath: str) -> None:
                if filepath:
                    instantiated_paths.append(filepath)
                self._filepath = Path(filepath)

            def load(self) -> str:
                return ""

            def save(self, data: str) -> None:
                raise AssertionError("save should not be called")

            def _describe(self) -> dict[str, Any]:
                return {"filepath": str(self._filepath)}

        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset=_NoInitDataset,
            filename_suffix=".txt",
            max_workers=2,
        )

        def _failing_callable() -> str:
            raise ValueError("callable boom")

        with pytest.raises(DatasetError, match="callable boom"):
            dataset.save({"bad_callable": _failing_callable})

        assert instantiated_paths == []
        assert not dataset.exists()

    def test_ignore_save_errors_logs_and_continues(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ):
        dataset_cls, saved_paths = _make_recording_dataset(fail_on={"bad_write"})
        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset=dataset_cls,
            filename_suffix=".txt",
            max_workers=2,
            ignore_save_errors=True,
        )

        def _failing_callable() -> str:
            raise ValueError("callable boom")

        data = {
            "good_1": lambda: "alpha",
            "bad_callable": _failing_callable,
            "bad_write": lambda: "beta",
            "good_2": lambda: "gamma",
        }

        with caplog.at_level(logging.ERROR):
            dataset.save(data)

        assert dataset._cached_partitions is None
        loaded = dataset.load()
        assert {k: fn() for k, fn in loaded.items()} == {
            "good_1": "alpha",
            "good_2": "gamma",
        }
        assert all("bad_callable" not in p for p in saved_paths)

        error_records = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert len(error_records) == 2
        assert "bad_callable" in caplog.text
        assert "callable boom" in caplog.text
        assert "bad_write" in caplog.text
        assert "write failed for bad_write" in caplog.text

    def test_overwrite_with_ignore_save_errors(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ):
        dataset_cls, _ = _make_recording_dataset(fail_on={"bad"})
        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset=dataset_cls,
            filename_suffix=".txt",
            overwrite=True,
            max_workers=2,
            ignore_save_errors=True,
        )
        dataset.save({"old": "v1"})
        assert list(dataset.load().keys()) == ["old"]

        with caplog.at_level(logging.ERROR):
            dataset.save({"new": "v2", "bad": "fail"})

        loaded = dataset.load()
        assert {k: fn() for k, fn in loaded.items()} == {"new": "v2"}
        assert "bad" in caplog.text

    def test_save_empty_dict_overwrite_true_and_false(self, tmp_path: Path):
        keep_dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset="text.TextDataset",
            filename_suffix=".txt",
            overwrite=False,
            max_workers=2,
        )
        keep_dataset.save({"old": "v1"})
        keep_dataset.save({})
        assert {k: fn() for k, fn in keep_dataset.load().items()} == {"old": "v1"}

        overwrite_dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset="text.TextDataset",
            filename_suffix=".txt",
            overwrite=True,
            max_workers=2,
        )
        overwrite_dataset.save({})
        assert not overwrite_dataset.exists()

    @pytest.mark.parametrize("ignore_save_errors", [False, True])
    def test_invalid_partition_path_fails_before_overwrite(
        self, tmp_path: Path, ignore_save_errors: bool
    ):
        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset="text.TextDataset",
            filename_suffix=".txt",
            overwrite=True,
            max_workers=2,
            ignore_save_errors=ignore_save_errors,
        )
        dataset.save({"existing": "keep-me"})

        with pytest.raises(DatasetError):
            dataset.save({"../escape": "bad"})

        assert dataset.load()["existing"]() == "keep-me"

    def test_describe_and_repr(self, tmp_path: Path):
        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset="text.TextDataset",
            max_workers=4,
            ignore_save_errors=True,
        )
        description = dataset._describe()

        assert description["path"] == str(tmp_path)
        assert description["dataset_type"] == "TextDataset"
        assert description["max_workers"] == 4
        assert description["ignore_save_errors"] is True
        assert "ParallelPartitionedDataset" in repr(dataset)

    def test_release_invalidates_cache(self, tmp_path: Path):
        dataset = ParallelPartitionedDataset(
            path=tmp_path,
            dataset="text.TextDataset",
            filename_suffix=".txt",
        )
        dataset.save({"p1": "hello"})
        assert dataset.exists()
        dataset.release()
        assert dataset._cached_partitions is None
