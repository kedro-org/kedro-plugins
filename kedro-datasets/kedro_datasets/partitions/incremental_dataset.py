"""``IncrementalDataset`` inherits from ``PartitionedDataset``, which loads
and saves partitioned file-like data using the underlying dataset
definition. ``IncrementalDataset`` also stores the information about the last
processed partition in so-called `checkpoint` that is persisted to the location
of the data partitions by default, so that subsequent pipeline run loads only
new partitions past the checkpoint.It also uses `fsspec` for filesystem level operations.
"""

from __future__ import annotations

import operator
import os
import posixpath
from collections.abc import Callable
from copy import deepcopy
from typing import Any

from kedro.io.catalog_config_resolver import CREDENTIALS_KEY
from kedro.io.core import (
    VERSION_KEY,
    VERSIONED_FLAG_KEY,
    AbstractDataset,
    DatasetError,
    parse_dataset_definition,
)
from kedro.utils import load_obj

from .partitioned_dataset import (
    KEY_PROPAGATION_WARNING,
    PartitionedDataset,
    _grandparent,
)


class IncrementalDataset(PartitionedDataset):
    """``IncrementalDataset`` inherits from ``PartitionedDataset``, which loads
    and saves partitioned file-like data using the underlying dataset
    definition. For filesystem level operations it uses `fsspec`:
    https://github.com/intake/filesystem_spec. ``IncrementalDataset`` also stores
    the information about the last processed partition in so-called `checkpoint`
    that is persisted to the location of the data partitions by default, so that
    subsequent pipeline run returns lazy loaders for only new partitions past the
    checkpoint rather than loading the data itself.

    Examples:
        Using the [Python API](https://docs.kedro.org/en/stable/catalog-data/advanced_data_catalog_usage/):

        >>> import pandas as pd
        >>> from kedro_datasets.partitions import IncrementalDataset
        >>> dataset = IncrementalDataset(path="data/partitions", dataset="pandas.CSVDataset")
        >>> dataset.save({"p01/data.csv": pd.DataFrame({"a": [1]})})
        >>> list(dataset.load())  # no checkpoint yet, so every partition is new
        ['p01/data.csv']
        >>> dataset.confirm()  # writes "p01/data.csv" to the checkpoint file
        >>> dataset.release()  # clears the cached partition listing
        >>> dataset.load()
        {}

    """

    DEFAULT_CHECKPOINT_TYPE = "kedro_datasets.text.TextDataset"
    DEFAULT_CHECKPOINT_FILENAME = "CHECKPOINT"

    def __init__(  # noqa: PLR0913
        self,
        *,
        path: str | os.PathLike,
        dataset: str | type[AbstractDataset] | dict[str, Any],
        checkpoint: str | dict[str, Any] | None = None,
        filepath_arg: str = "filepath",
        filename_suffix: str = "",
        credentials: dict[str, Any] | None = None,
        load_args: dict[str, Any] | None = None,
        fs_args: dict[str, Any] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Creates a new instance of ``IncrementalDataset``.

        Args:
            path: Path to the folder containing partitioned data. Accepts strings
                and ``os.PathLike`` objects.
                If path starts with the protocol (e.g., ``s3://``) then the
                corresponding ``fsspec`` concrete filesystem implementation will
                be used. If protocol is not specified,
                ``fsspec.implementations.local.LocalFileSystem`` will be used.
                **Note:** Some concrete implementations are bundled with ``fsspec``,
                while others (like ``s3`` or ``gcs``) must be installed separately
                prior to usage of the ``PartitionedDataset``.
            dataset: Underlying dataset definition. This is used to instantiate
                the dataset for each file located inside the ``path``.
                Accepted formats are:
                a) object of a class that inherits from ``AbstractDataset``
                b) a string representing a fully qualified class name to such class
                c) a dictionary with ``type`` key pointing to a string from b),
                other keys are passed to the Dataset initializer.
                Credentials for the dataset can be explicitly specified in
                this configuration.
            checkpoint: Optional checkpoint configuration. Accepts a dictionary
                with the corresponding dataset definition including ``filepath``
                (unlike ``dataset`` argument). Checkpoint configuration is
                described here:
                https://docs.kedro.org/en/stable/data/partitioned_and_incremental_datasets.html#checkpoint-configuration
                Credentials for the checkpoint can be explicitly specified
                in this configuration.
            filepath_arg: Underlying dataset initializer argument that will
                contain a path to each corresponding partition file.
                If unspecified, defaults to "filepath".
            filename_suffix: If specified, only partitions that end with this
                string will be processed.
            credentials: Protocol-specific options that will be passed to
                ``fsspec.filesystem``
                https://filesystem-spec.readthedocs.io/en/latest/api.html#fsspec.filesystem,
                the dataset initializer and the checkpoint. If
                the dataset or the checkpoint configuration contains explicit
                credentials spec, then such spec will take precedence.
                All possible credentials management scenarios are documented here:
                https://docs.kedro.org/en/stable/data/partitioned_and_incremental_datasets.html#partitioned-dataset-credentials
            load_args: Keyword arguments to be passed into ``find()`` method of
                the filesystem implementation.
            fs_args: Extra arguments to pass into underlying filesystem class constructor
                (e.g. `{"project": "my-project"}` for ``GCSFileSystem``).
            metadata: Any arbitrary metadata.
                This is ignored by Kedro, but may be consumed by users or external plugins.

        Raises:
            DatasetError: If versioning is enabled for the checkpoint dataset.
        """

        super().__init__(
            path=path,
            dataset=dataset,
            filepath_arg=filepath_arg,
            filename_suffix=filename_suffix,
            credentials=credentials,
            load_args=load_args,
            fs_args=fs_args,
        )

        self._checkpoint_config = self._parse_checkpoint_config(checkpoint)
        self._force_checkpoint = self._checkpoint_config.pop("force_checkpoint", None)
        self.metadata = metadata

        comparison_func = self._checkpoint_config.pop("comparison_func", operator.gt)
        if isinstance(comparison_func, str):
            comparison_func = load_obj(comparison_func)
        self._comparison_func = comparison_func

    def _parse_checkpoint_config(
        self, checkpoint_config: str | dict[str, Any] | None
    ) -> dict[str, Any]:
        checkpoint_config = deepcopy(checkpoint_config)
        if isinstance(checkpoint_config, str):
            checkpoint_config = {"force_checkpoint": checkpoint_config}
        checkpoint_config = checkpoint_config or {}

        for key in {VERSION_KEY, VERSIONED_FLAG_KEY} & checkpoint_config.keys():
            raise DatasetError(
                f"'{self.__class__.__name__}' does not support versioning of the "
                f"checkpoint. Please remove '{key}' key from the checkpoint definition."
            )

        default_checkpoint_path = self._sep.join(
            [self._normalized_path.rstrip(self._sep), self.DEFAULT_CHECKPOINT_FILENAME]
        )
        default_config = {
            "type": self.DEFAULT_CHECKPOINT_TYPE,
            self._filepath_arg: default_checkpoint_path,
        }
        if self._credentials:
            default_config[CREDENTIALS_KEY] = deepcopy(self._credentials)

        if CREDENTIALS_KEY in default_config.keys() & checkpoint_config.keys():
            self._logger.warning(
                KEY_PROPAGATION_WARNING,
                {"keys": CREDENTIALS_KEY, "target": "checkpoint"},
            )

        merged = {**default_config, **checkpoint_config}

        if self._filepath_arg in checkpoint_config:
            user_filepath = str(checkpoint_config[self._filepath_arg])
            if self._protocol == "file":
                # Local filesystem: use os.path directly so Windows drive
                # letters are handled correctly across all fsspec versions.
                base = os.path.normcase(os.path.normpath(self._normalized_path))
                if os.path.isabs(user_filepath):
                    resolved = os.path.normcase(os.path.normpath(user_filepath))
                else:
                    resolved = os.path.normcase(
                        os.path.normpath(os.path.join(base, user_filepath))
                    )
                if not (resolved == base or resolved.startswith(base + os.sep)):
                    raise DatasetError(
                        f"Checkpoint filepath '{user_filepath}' resolves to "
                        f"'{resolved}' which is outside the dataset "
                        f"directory '{base}'."
                    )
            else:
                # Cloud filesystem (S3, GCS, Azure, …): strip protocol from
                # both paths, then do a direct normpath prefix check — the same
                # pattern as the local branch — so same-bucket traversal (../)
                # and cross-bucket paths are both caught without path joining.
                dir_path = self._filesystem._strip_protocol(
                    self._normalized_path
                ).rstrip(self._sep)
                fp_stripped = self._filesystem._strip_protocol(user_filepath).replace(
                    "\\", "/"
                )
                normalized_dir = posixpath.normpath(dir_path)
                normalized_fp = posixpath.normpath(fp_stripped)
                if not (
                    normalized_fp == normalized_dir
                    or normalized_fp.startswith(normalized_dir + "/")
                ):
                    raise DatasetError(
                        f"Checkpoint filepath '{user_filepath}' resolves to "
                        f"'{normalized_fp}' which is outside the dataset "
                        f"directory '{normalized_dir}'."
                    )

        return merged

    def _list_partitions(self) -> list[str]:
        if self._cached_partitions is not None:
            return self._cached_partitions

        checkpoint = self._read_checkpoint()
        checkpoint_path = self._filesystem._strip_protocol(
            self._checkpoint_config[self._filepath_arg]
        )
        dataset_is_versioned = VERSION_KEY in self._dataset_config

        def _is_valid_partition(partition) -> bool:
            if not partition.endswith(self._filename_suffix):
                return False
            if partition == checkpoint_path:
                return False
            if checkpoint is None:
                # nothing was processed yet
                return True
            # The checkpoint stores partition IDs, which for a versioned dataset
            # come from the partition directory, not the versioned file inside it.
            partition_id = self._path_to_partition(
                _grandparent(partition) if dataset_is_versioned else partition
            )
            return self._comparison_func(partition_id, checkpoint)

        self._cached_partitions = sorted(
            _grandparent(path) if dataset_is_versioned else path
            for path in self._filesystem.find(self._normalized_path, **self._load_args)
            if _is_valid_partition(path)
        )
        return self._cached_partitions

    @property
    def _checkpoint(self) -> AbstractDataset:
        type_, kwargs = parse_dataset_definition(self._checkpoint_config)
        return type_(**kwargs)  # type: ignore

    def _read_checkpoint(self) -> str | None:
        if self._force_checkpoint is not None:
            return self._force_checkpoint
        try:
            return self._checkpoint.load()
        except DatasetError:
            return None

    def load(self) -> dict[str, Callable[[], Any]]:
        """Return a lazy loader for each partition not yet confirmed.

        Partitions are selected by applying ``comparison_func`` to each partition ID
        and the checkpoint. By default, only partitions after the checkpoint are
        returned. If no checkpoint can be read, every partition is returned. A forced
        ``checkpoint`` value takes precedence over the stored one. The dataset for
        each partition is constructed here, but its data is only read when the
        returned callable is invoked. Calling a loader does not update the
        checkpoint; use ``confirm()`` for that.

        The partition listing is cached until ``release()``.

        Returns:
            Dictionary mapping each partition ID (path relative to ``path``, without
            ``filename_suffix``) to a zero-argument callable that returns that
            partition's data. Empty if there are no new partitions.

        Raises:
            DatasetError: If versioning is enabled and a partition path is not a
                well-formed ``filename/timestamp/filename`` path.
        """
        partitions: dict[str, Callable[[], Any]] = {}

        for partition in self._list_partitions():
            partition_id = self._path_to_partition(partition)
            kwargs = deepcopy(self._dataset_config)
            # join the protocol back since PySpark may rely on it
            kwargs[self._filepath_arg] = self._join_protocol(partition)
            dataset = self._dataset_type(**kwargs)  # type: ignore
            partitions[partition_id] = dataset.load

        return partitions

    def confirm(self) -> None:
        """Confirm the dataset by updating the checkpoint value to the latest
        processed partition ID"""
        partition_ids = [self._path_to_partition(p) for p in self._list_partitions()]
        if partition_ids:
            self._checkpoint.save(partition_ids[-1])  # checkpoint to last partition
