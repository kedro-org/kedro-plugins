"""``ParallelPartitionedDataset`` extends ``PartitionedDataset`` to save
partitions concurrently using a thread pool and optionally log per-partition
save errors instead of aborting the entire save operation.
"""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor, as_completed
from copy import deepcopy
from typing import Any

from kedro.io.core import AbstractDataset, DatasetError

from kedro_datasets.partitions import PartitionedDataset


class ParallelPartitionedDataset(PartitionedDataset):
    """``ParallelPartitionedDataset`` extends ``PartitionedDataset`` to save
    partitions concurrently using ``concurrent.futures.ThreadPoolExecutor``.

    It also supports logging per-partition save errors when
    ``ignore_save_errors=True`` so that a failure in one partition (including
    a failing lazy callable) does not prevent remaining partitions from being
    saved.

    The underlying dataset implementation, its configuration, and any lazy
    partition callables must be thread-safe. As in ``PartitionedDataset``,
    setting ``overwrite=True`` removes existing partitions before saving begins.

    ### Example usage for the YAML API:

    ```yaml
    station_data:
      type: kedro_datasets_experimental.partitions.ParallelPartitionedDataset
      path: data/03_primary/station_data
      dataset:
        type: text.TextDataset
      filename_suffix: ".txt"
      max_workers: 4
      ignore_save_errors: true
    ```

    ### Example usage for the Python API:

    ```python
    from kedro_datasets_experimental.partitions import ParallelPartitionedDataset

    dataset = ParallelPartitionedDataset(
        path="data/03_primary/station_data",
        dataset="text.TextDataset",
        filename_suffix=".txt",
        max_workers=4,
        ignore_save_errors=True,
    )
    dataset.save({"part_1": lambda: "hello", "part_2": lambda: "world"})
    loaded = dataset.load()
    assert {k: fn() for k, fn in loaded.items()} == {
        "part_1": "hello",
        "part_2": "world",
    }
    ```
    """

    def __init__(  # noqa: PLR0913
        self,
        *,
        path: str | os.PathLike,
        dataset: str | type[AbstractDataset] | dict[str, Any],
        filepath_arg: str = "filepath",
        filename_suffix: str = "",
        credentials: dict[str, Any] | None = None,
        load_args: dict[str, Any] | None = None,
        fs_args: dict[str, Any] | None = None,
        overwrite: bool = False,
        save_lazily: bool = True,
        metadata: dict[str, Any] | None = None,
        max_workers: int | None = None,
        ignore_save_errors: bool = False,
    ) -> None:
        """Creates a new instance of ``ParallelPartitionedDataset``.

        Args:
            path: Path to the folder containing partitioned data. Accepts strings
                and ``os.PathLike`` objects.
            dataset: Underlying dataset definition used to instantiate the
                dataset for each file located inside ``path``.
            filepath_arg: Underlying dataset initializer argument that receives
                the path to each partition file. Defaults to ``"filepath"``.
            filename_suffix: If specified, only partitions that end with this
                string are processed.
            credentials: Protocol-specific options passed to ``fsspec.filesystem``
                and the underlying dataset initializer.
            load_args: Keyword arguments passed into the filesystem ``find()``
                method.
            fs_args: Extra arguments passed into the underlying filesystem class
                constructor.
            overwrite: If True, any existing partitions are removed before saving.
            save_lazily: If True, callable partition values are evaluated right
                before writing each partition.
            metadata: Arbitrary metadata ignored by Kedro and available to users
                or external plugins.
            max_workers: Maximum number of worker threads used by
                ``ThreadPoolExecutor`` when saving partitions. Defaults to
                ``None``, which lets ``ThreadPoolExecutor`` pick a default based
                on the number of CPUs.
            ignore_save_errors: If True, exceptions raised while evaluating a
                lazy partition callable or saving an individual partition are
                logged instead of aborting the remaining partitions. Defaults to
                ``False``.

        Raises:
            DatasetError: If ``max_workers`` is not ``None`` or a positive
                integer, if ``ignore_save_errors`` is not a boolean, or if the
                underlying dataset configuration is invalid.
        """
        if max_workers is not None and (
            isinstance(max_workers, bool)
            or not isinstance(max_workers, int)
            or max_workers < 1
        ):
            raise DatasetError(
                "'max_workers' must be a positive integer or None, "
                f"got {max_workers!r}."
            )
        if not isinstance(ignore_save_errors, bool):
            raise DatasetError(
                "'ignore_save_errors' must be a boolean, "
                f"got {ignore_save_errors!r}."
            )

        super().__init__(
            path=path,
            dataset=dataset,
            filepath_arg=filepath_arg,
            filename_suffix=filename_suffix,
            credentials=credentials,
            load_args=load_args,
            fs_args=fs_args,
            overwrite=overwrite,
            save_lazily=save_lazily,
            metadata=metadata,
        )
        self._max_workers = max_workers
        self._ignore_save_errors = ignore_save_errors

    def _save_partition(
        self, partition_id: str, partition_path: str, partition_data: Any
    ) -> None:
        try:
            if callable(partition_data) and self._save_lazily:
                partition_data = partition_data()
            kwargs = deepcopy(self._dataset_config)
            kwargs[self._filepath_arg] = partition_path
            dataset = self._dataset_type(**kwargs)  # type: ignore[operator]
            dataset.save(partition_data)
        except Exception:
            if not self._ignore_save_errors:
                raise
            self._logger.exception(
                "Failed to save partition '%s' in '%s'.",
                partition_id,
                self._path,
            )

    def save(self, data: dict[str, Any]) -> None:
        partition_entries = [
            (
                partition_id,
                self._join_protocol(self._partition_to_path(partition_id)),
                partition_data,
            )
            for partition_id, partition_data in sorted(data.items())
        ]

        try:
            if self._overwrite and self._filesystem.exists(self._normalized_path):
                self._filesystem.rm(self._normalized_path, recursive=True)

            if partition_entries:
                with ThreadPoolExecutor(max_workers=self._max_workers) as executor:
                    futures = [
                        executor.submit(
                            self._save_partition,
                            partition_id,
                            partition_path,
                            partition_data,
                        )
                        for (
                            partition_id,
                            partition_path,
                            partition_data,
                        ) in partition_entries
                    ]
                    try:
                        for future in as_completed(futures):
                            future.result()
                    except BaseException:
                        executor.shutdown(wait=True, cancel_futures=True)
                        raise
        finally:
            self._invalidate_caches()

    def _describe(self) -> dict[str, Any]:
        description = super()._describe()
        description["max_workers"] = self._max_workers
        description["ignore_save_errors"] = self._ignore_save_errors
        return description
