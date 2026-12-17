from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import boto3
import fsspec
import pandas as pd
import pytest
import s3fs
from kedro.io.catalog_config_resolver import CREDENTIALS_KEY
from kedro.io.core import AbstractDataset, DatasetError
from moto import mock_aws
from pandas.testing import assert_frame_equal

from kedro_datasets.partitions import IncrementalDataset
from kedro_datasets.pickle import PickleDataset
from kedro_datasets.text import TextDataset

DATASET = "kedro_datasets.pandas.csv_dataset.CSVDataset"


@pytest.fixture
def partitioned_data_pandas():
    return {
        f"p{counter:02d}/data.csv": pd.DataFrame(
            {"part": counter, "col": list(range(counter + 1))}
        )
        for counter in range(5)
    }


@pytest.fixture
def local_csvs(tmp_path, partitioned_data_pandas):
    local_dir = Path(tmp_path / "csvs")
    local_dir.mkdir()

    for k, data in partitioned_data_pandas.items():
        path = local_dir / k
        path.parent.mkdir(parents=True)
        data.to_csv(str(path), index=False)
    return local_dir


class DummyDataset(AbstractDataset):  # pragma: no cover
    def __init__(self, filepath):
        pass

    def _describe(self) -> dict[str, Any]:
        return {"dummy": True}

    def load(self) -> Any:
        pass

    def save(self, data: Any) -> None:
        pass


def dummy_gt_func(value1: str, value2: str):
    return value1 > value2


def dummy_lt_func(value1: str, value2: str):
    return value1 < value2


class TestIncrementalDatasetLocal:
    def test_load_returns_callables(self, local_csvs, mocker):
        """Test that IncrementalDataset.load returns callable lazy loaders."""
        pds = IncrementalDataset(path=str(local_csvs), dataset=DATASET)
        read_csv_spy = mocker.spy(pd, "read_csv")

        loaded = pds.load()
        assert loaded
        assert read_csv_spy.call_count == 0
        assert all(callable(f) for f in loaded.values())

        first_loader = next(iter(loaded.values()))
        df = first_loader()
        assert isinstance(df, pd.DataFrame)
        assert read_csv_spy.call_count == 1

    def test_load_args_and_credentials_reach_callable(self, local_csvs, mocker):
        """Test that configured load_args and credentials are used when loading."""
        read_csv_mock = mocker.patch(
            "pandas.read_csv", return_value=pd.DataFrame({"a": [1]})
        )
        fs_spy = mocker.spy(fsspec, "filesystem")

        dataset_config = {
            "type": DATASET,
            "load_args": {"sep": ";"},
            "credentials": {"token": "dummy_token"},
        }
        pds = IncrementalDataset(path=str(local_csvs), dataset=dataset_config)
        loaded = pds.load()
        assert loaded

        assert any(
            call.kwargs.get("token") == "dummy_token" for call in fs_spy.call_args_list
        )

        first_loader = next(iter(loaded.values()))
        first_loader()

        assert read_csv_mock.called
        assert read_csv_mock.call_args.kwargs.get("sep") == ";"

    def test_pathlike_path(self, local_csvs):
        dataset = IncrementalDataset(path=local_csvs, dataset=DATASET)

        assert dataset._path == os.fspath(local_csvs)
        assert len(dataset.load()) == 5

    def test_load_and_confirm(self, local_csvs, partitioned_data_pandas):
        """Test the standard flow for loading, confirming and reloading
        an IncrementalDataset"""
        pds = IncrementalDataset(path=str(local_csvs), dataset=DATASET)
        loaded = pds.load()
        assert loaded.keys() == partitioned_data_pandas.keys()

        # Compare loaded partition data before confirm()
        for partition_id, load_func in loaded.items():
            assert_frame_equal(load_func(), partitioned_data_pandas[partition_id])

        checkpoint_path = local_csvs / pds.DEFAULT_CHECKPOINT_FILENAME
        assert not checkpoint_path.exists()
        pds.confirm()
        assert checkpoint_path.is_file()
        assert checkpoint_path.read_text() == pds._read_checkpoint() == "p04/data.csv"

        # A loader invoked after confirm() loads the correct partition
        for partition_id, load_func in loaded.items():
            assert_frame_equal(load_func(), partitioned_data_pandas[partition_id])

        reloaded = pds.load()
        assert reloaded.keys() == loaded.keys()

        pds.release()
        reloaded_after_release = pds.load()
        assert not reloaded_after_release

        # Loaders still work after release()
        for partition_id, load_func in loaded.items():
            assert_frame_equal(load_func(), partitioned_data_pandas[partition_id])

    def test_save(self, local_csvs):
        """Test saving a new partition into an IncrementalDataset"""
        df = pd.DataFrame({"dummy": [1, 2, 3]})
        new_partition_key = "p05/data.csv"
        new_partition_path = local_csvs / new_partition_key
        pds = IncrementalDataset(path=str(local_csvs), dataset=DATASET)

        assert not new_partition_path.exists()
        assert new_partition_key not in pds.load()

        pds.save({new_partition_key: df})
        assert new_partition_path.exists()
        loaded = pds.load()
        assert_frame_equal(loaded[new_partition_key](), df)

    @pytest.mark.parametrize(
        "filename_suffix,expected_partitions",
        [
            (
                "",
                {
                    "p00/data.csv",
                    "p01/data.csv",
                    "p02/data.csv",
                    "p03/data.csv",
                    "p04/data.csv",
                },
            ),
            (".csv", {"p00/data", "p01/data", "p02/data", "p03/data", "p04/data"}),
            (".fake", set()),
        ],
    )
    def test_filename_suffix(self, filename_suffix, expected_partitions, local_csvs):
        """Test how specifying filename_suffix affects the available
        partitions and their names"""
        pds = IncrementalDataset(
            path=str(local_csvs), dataset=DATASET, filename_suffix=filename_suffix
        )
        loaded = pds.load()
        assert loaded.keys() == expected_partitions

    @pytest.mark.parametrize(
        "forced_checkpoint,expected_partitions",
        [
            (
                "",
                {
                    "p00/data.csv",
                    "p01/data.csv",
                    "p02/data.csv",
                    "p03/data.csv",
                    "p04/data.csv",
                },
            ),
            (
                "p00/data.csv",
                {"p01/data.csv", "p02/data.csv", "p03/data.csv", "p04/data.csv"},
            ),
            ("p03/data.csv", {"p04/data.csv"}),
        ],
    )
    def test_force_checkpoint_no_checkpoint_file(
        self, forced_checkpoint, expected_partitions, local_csvs
    ):
        """Test how forcing checkpoint value affects the available partitions
        if the checkpoint file does not exist"""
        pds = IncrementalDataset(
            path=str(local_csvs), dataset=DATASET, checkpoint=forced_checkpoint
        )
        loaded = pds.load()
        assert loaded.keys() == expected_partitions

        confirm_path = local_csvs / pds.DEFAULT_CHECKPOINT_FILENAME
        assert not confirm_path.exists()
        pds.confirm()
        assert confirm_path.is_file()
        assert confirm_path.read_text() == max(expected_partitions)

    @pytest.mark.parametrize(
        "forced_checkpoint,expected_partitions",
        [
            (
                "",
                {
                    "p00/data.csv",
                    "p01/data.csv",
                    "p02/data.csv",
                    "p03/data.csv",
                    "p04/data.csv",
                },
            ),
            (
                "p00/data.csv",
                {"p01/data.csv", "p02/data.csv", "p03/data.csv", "p04/data.csv"},
            ),
            ("p03/data.csv", {"p04/data.csv"}),
        ],
    )
    def test_force_checkpoint_checkpoint_file_exists(
        self, forced_checkpoint, expected_partitions, local_csvs
    ):
        """Test how forcing checkpoint value affects the available partitions
        if the checkpoint file exists"""
        IncrementalDataset(path=str(local_csvs), dataset=DATASET).confirm()
        checkpoint = local_csvs / IncrementalDataset.DEFAULT_CHECKPOINT_FILENAME
        assert checkpoint.read_text() == "p04/data.csv"

        pds = IncrementalDataset(
            path=str(local_csvs), dataset=DATASET, checkpoint=forced_checkpoint
        )
        assert pds._checkpoint.exists()
        loaded = pds.load()
        assert loaded.keys() == expected_partitions

    @pytest.mark.parametrize(
        "forced_checkpoint", ["p04/data.csv", "p10/data.csv", "p100/data.csv"]
    )
    def test_force_checkpoint_no_partitions(self, forced_checkpoint, local_csvs):
        """Test that forcing the checkpoint to certain values results in no
        partitions being returned"""
        pds = IncrementalDataset(
            path=str(local_csvs), dataset=DATASET, checkpoint=forced_checkpoint
        )
        loaded = pds.load()
        assert not loaded

        confirm_path = local_csvs / pds.DEFAULT_CHECKPOINT_FILENAME
        assert not confirm_path.exists()
        pds.confirm()
        # confirming with no partitions available must have no effect
        assert not confirm_path.exists()

    def test_checkpoint_path(self, local_csvs, partitioned_data_pandas):
        """Test configuring a different checkpoint path"""
        checkpoint_path = local_csvs / "checkpoint_folder" / "checkpoint_file"
        assert not checkpoint_path.exists()

        IncrementalDataset(
            path=str(local_csvs),
            dataset=DATASET,
            checkpoint={"filepath": str(checkpoint_path)},
        ).confirm()
        assert checkpoint_path.is_file()
        assert checkpoint_path.read_text() == max(partitioned_data_pandas)

    @pytest.mark.parametrize(
        "checkpoint_config,expected_checkpoint_class",
        [
            (None, TextDataset),
            ({"type": "kedro_datasets.pickle.PickleDataset"}, PickleDataset),
            (
                {"type": "tests.partitions.test_incremental_dataset.DummyDataset"},
                DummyDataset,
            ),
        ],
    )
    def test_checkpoint_type(
        self, tmp_path, checkpoint_config, expected_checkpoint_class
    ):
        """Test configuring a different checkpoint dataset type"""
        pds = IncrementalDataset(
            path=str(tmp_path), dataset=DATASET, checkpoint=checkpoint_config
        )
        assert isinstance(pds._checkpoint, expected_checkpoint_class)

    @pytest.mark.parametrize(
        "checkpoint_config,error_pattern",
        [
            (
                {"versioned": True},
                "'IncrementalDataset' does not support versioning "
                "of the checkpoint. Please remove 'versioned' key from the "
                "checkpoint definition.",
            ),
            (
                {"version": None},
                "'IncrementalDataset' does not support versioning "
                "of the checkpoint. Please remove 'version' key from the "
                "checkpoint definition.",
            ),
        ],
    )
    def test_checkpoint_versioning_not_allowed(
        self, tmp_path, checkpoint_config, error_pattern
    ):
        """Test that invalid checkpoint configurations raise expected errors"""
        with pytest.raises(DatasetError, match=re.escape(error_pattern)):
            IncrementalDataset(
                path=str(tmp_path), dataset=DATASET, checkpoint=checkpoint_config
            )

    @pytest.mark.parametrize("dataset_config", [{"type": DATASET, "versioned": True}])
    @pytest.mark.parametrize(
        "suffix,expected_num_parts", [("", 5), (".csv", 5), ("bad", 0)]
    )
    def test_versioned_dataset_save_and_load(
        self,
        mocker,
        tmp_path,
        partitioned_data_pandas,
        dataset_config,
        suffix,
        expected_num_parts,
    ):
        """Test that saved and reloaded data matches the original one for
        the versioned dataset."""
        save_version = "2020-01-01T00.00.00.000Z"
        mock_ts = mocker.patch(
            "kedro.io.core.generate_timestamp", return_value=save_version
        )
        IncrementalDataset(path=str(tmp_path), dataset=dataset_config).save(
            partitioned_data_pandas
        )
        mock_ts.assert_called_once()

        dataset = IncrementalDataset(
            path=str(tmp_path), dataset=dataset_config, filename_suffix=suffix
        )
        loaded_partitions = dataset.load()

        assert len(loaded_partitions) == expected_num_parts

        actual_save_versions = set()
        for part in loaded_partitions:
            partition_dir = tmp_path / (part + suffix)
            actual_save_versions |= {each.name for each in partition_dir.iterdir()}
            assert partition_dir.is_dir()
            assert_frame_equal(
                loaded_partitions[part](), partitioned_data_pandas[part + suffix]
            )

        if expected_num_parts:
            # all partitions were saved using the same version string
            assert actual_save_versions == {save_version}

    def test_versioned_dataset_load_after_confirm(
        self, tmp_path, partitioned_data_pandas
    ):
        """Test that a versioned dataset does not return confirmed partitions again."""
        dataset_config = {"type": DATASET, "versioned": True}
        IncrementalDataset(path=str(tmp_path), dataset=dataset_config).save(
            partitioned_data_pandas
        )

        dataset = IncrementalDataset(path=str(tmp_path), dataset=dataset_config)
        assert dataset.load().keys() == partitioned_data_pandas.keys()
        dataset.confirm()

        reloaded = IncrementalDataset(path=str(tmp_path), dataset=dataset_config)
        assert reloaded.load() == {}

    def test_malformed_versioned_path(self, tmp_path):
        local_dir = tmp_path / "files"
        local_dir.mkdir()

        path = local_dir / "path/to/folder/new/partition/version/partition/file"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("content")

        dataset = IncrementalDataset(
            path=str(local_dir / "path/to/folder"),
            dataset={"type": "pandas.CSVDataset", "versioned": True},
        )

        pattern = re.escape(
            f"`{path.as_posix()}` is not a well-formed versioned path ending with "
            f"`filename/timestamp/filename` (got `version/partition/file`)."
        )
        with pytest.raises(DatasetError, match=pattern):
            dataset.load()

    @pytest.mark.parametrize(
        "pds_config,fs_creds,dataset_creds,checkpoint_creds",
        [
            (
                {"dataset": DATASET, "credentials": {"cred": "common"}},
                {"cred": "common"},
                {"cred": "common"},
                {"cred": "common"},
            ),
            (
                {
                    "dataset": {"type": DATASET, "credentials": {"ds": "only"}},
                    "credentials": {"cred": "common"},
                },
                {"cred": "common"},
                {"ds": "only"},
                {"cred": "common"},
            ),
            (
                {
                    "dataset": DATASET,
                    "credentials": {"cred": "common"},
                    "checkpoint": {"credentials": {"cp": "only"}},
                },
                {"cred": "common"},
                {"cred": "common"},
                {"cp": "only"},
            ),
            (
                {
                    "dataset": {"type": DATASET, "credentials": {"ds": "only"}},
                    "checkpoint": {"credentials": {"cp": "only"}},
                },
                {},
                {"ds": "only"},
                {"cp": "only"},
            ),
            (
                {
                    "dataset": {"type": DATASET, "credentials": None},
                    "credentials": {"cred": "common"},
                    "checkpoint": {"credentials": None},
                },
                {"cred": "common"},
                None,
                None,
            ),
        ],
    )
    def test_credentials(self, pds_config, fs_creds, dataset_creds, checkpoint_creds):
        """Test correctness of credentials propagation into the dataset and
        checkpoint constructors"""
        pds = IncrementalDataset(path=str(Path.cwd()), **pds_config)
        assert pds._credentials == fs_creds
        assert pds._dataset_config[CREDENTIALS_KEY] == dataset_creds
        assert pds._checkpoint_config[CREDENTIALS_KEY] == checkpoint_creds

    @pytest.mark.parametrize(
        "comparison_func,expected_partitions",
        [
            (
                "tests.partitions.test_incremental_dataset.dummy_gt_func",
                {"p03/data.csv", "p04/data.csv"},
            ),
            (dummy_gt_func, {"p03/data.csv", "p04/data.csv"}),
            (
                "tests.partitions.test_incremental_dataset.dummy_lt_func",
                {"p00/data.csv", "p01/data.csv"},
            ),
            (dummy_lt_func, {"p00/data.csv", "p01/data.csv"}),
        ],
    )
    def test_comparison_func(self, comparison_func, expected_partitions, local_csvs):
        """Test that specifying a custom function for comparing the checkpoint value
        to a partition id results in expected partitions being returned on load"""
        checkpoint_config = {
            "force_checkpoint": "p02/data.csv",
            "comparison_func": comparison_func,
        }
        pds = IncrementalDataset(
            path=str(local_csvs), dataset=DATASET, checkpoint=checkpoint_config
        )
        assert pds.load().keys() == expected_partitions


BUCKET_NAME = "fake_bucket_name"


@pytest.fixture
def mocked_s3_bucket():
    """Create a bucket for testing using moto."""
    with mock_aws():
        conn = boto3.client(
            "s3",
            aws_access_key_id="fake_access_key",
            aws_secret_access_key="fake_secret_key",
        )
        conn.create_bucket(Bucket=BUCKET_NAME)
        yield conn


@pytest.fixture
def mocked_csvs_in_s3(mocked_s3_bucket, partitioned_data_pandas):
    prefix = "csvs"
    for key, data in partitioned_data_pandas.items():
        mocked_s3_bucket.put_object(
            Bucket=BUCKET_NAME,
            Key=f"{prefix}/{key}",
            Body=data.to_csv(index=False),
        )
    return f"s3://{BUCKET_NAME}/{prefix}"


class TestIncrementalDatasetS3:
    os.environ["AWS_ACCESS_KEY_ID"] = "FAKE_ACCESS_KEY"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "FAKE_SECRET_KEY"

    def test_load_and_confirm(self, mocked_csvs_in_s3, partitioned_data_pandas):
        """Test the standard flow for loading, confirming and reloading
        a IncrementalDataset in S3"""
        pds = IncrementalDataset(path=mocked_csvs_in_s3, dataset=DATASET)
        assert pds._checkpoint._protocol == "s3"
        loaded = pds.load()
        assert loaded.keys() == partitioned_data_pandas.keys()
        for partition_id, load_func in loaded.items():
            assert_frame_equal(load_func(), partitioned_data_pandas[partition_id])

        assert not pds._checkpoint.exists()
        assert pds._read_checkpoint() is None
        pds.confirm()
        assert pds._checkpoint.exists()
        assert pds._read_checkpoint() == max(partitioned_data_pandas)

    def test_load_does_not_fetch_s3_objects(self, mocked_csvs_in_s3, mocker):
        """Test that IncrementalDataset.load() in S3 does not open partition S3 files at load time."""
        open_calls = []
        orig_open = s3fs.S3FileSystem.open

        def spy_open(fs, *args, **kwargs):
            open_calls.append(args)
            return orig_open(fs, *args, **kwargs)

        mocker.patch.object(s3fs.S3FileSystem, "open", spy_open)
        pds = IncrementalDataset(path=mocked_csvs_in_s3, dataset=DATASET)

        loaded = pds.load()
        assert loaded
        # Partition data files must not be opened during load()
        assert not any(args and str(args[0]).endswith(".csv") for args in open_calls)

        # S3 partition object is only opened when a loader is invoked
        first_loader = next(iter(loaded.values()))
        assert callable(first_loader)
        df = first_loader()
        assert isinstance(df, pd.DataFrame)
        assert any(args and str(args[0]).endswith(".csv") for args in open_calls)

    def test_load_and_confirm_s3a(
        self, mocked_csvs_in_s3, partitioned_data_pandas, mocker
    ):
        s3a_path = f"s3a://{mocked_csvs_in_s3.split('://', 1)[1]}"
        pds = IncrementalDataset(path=s3a_path, dataset=DATASET)
        assert pds._protocol == "s3a"
        assert pds._checkpoint._protocol == "s3"

        mocked_ds = mocker.patch.object(pds, "_dataset_type")
        mocked_ds.__name__ = "mocked"
        loaded = pds.load()

        assert loaded.keys() == partitioned_data_pandas.keys()
        assert not pds._checkpoint.exists()
        assert pds._read_checkpoint() is None
        pds.confirm()
        assert pds._checkpoint.exists()
        assert pds._read_checkpoint() == max(partitioned_data_pandas)

    @pytest.mark.parametrize(
        "forced_checkpoint,expected_partitions",
        [
            (
                "",
                {
                    "p00/data.csv",
                    "p01/data.csv",
                    "p02/data.csv",
                    "p03/data.csv",
                    "p04/data.csv",
                },
            ),
            (
                "p00/data.csv",
                {"p01/data.csv", "p02/data.csv", "p03/data.csv", "p04/data.csv"},
            ),
            ("p03/data.csv", {"p04/data.csv"}),
        ],
    )
    def test_force_checkpoint_no_checkpoint_file(
        self, forced_checkpoint, expected_partitions, mocked_csvs_in_s3
    ):
        """Test how forcing checkpoint value affects the available partitions
        in S3 if the checkpoint file does not exist"""
        pds = IncrementalDataset(
            path=mocked_csvs_in_s3, dataset=DATASET, checkpoint=forced_checkpoint
        )
        loaded = pds.load()
        assert loaded.keys() == expected_partitions

        assert not pds._checkpoint.exists()
        pds.confirm()
        assert pds._checkpoint.exists()
        assert pds._checkpoint.load() == max(expected_partitions)

    @pytest.mark.parametrize(
        "forced_checkpoint,expected_partitions",
        [
            (
                "",
                {
                    "p00/data.csv",
                    "p01/data.csv",
                    "p02/data.csv",
                    "p03/data.csv",
                    "p04/data.csv",
                },
            ),
            (
                "p00/data.csv",
                {"p01/data.csv", "p02/data.csv", "p03/data.csv", "p04/data.csv"},
            ),
            ("p03/data.csv", {"p04/data.csv"}),
        ],
    )
    def test_force_checkpoint_checkpoint_file_exists(
        self, forced_checkpoint, expected_partitions, mocked_csvs_in_s3
    ):
        """Test how forcing checkpoint value affects the available partitions
        in S3 if the checkpoint file exists"""
        # create checkpoint and assert that it exists
        IncrementalDataset(path=mocked_csvs_in_s3, dataset=DATASET).confirm()
        checkpoint_path = (
            f"{mocked_csvs_in_s3}/{IncrementalDataset.DEFAULT_CHECKPOINT_FILENAME}"
        )
        checkpoint_value = TextDataset(filepath=checkpoint_path).load()
        assert checkpoint_value == "p04/data.csv"

        pds = IncrementalDataset(
            path=mocked_csvs_in_s3, dataset=DATASET, checkpoint=forced_checkpoint
        )
        assert pds._checkpoint.exists()
        loaded = pds.load()
        assert loaded.keys() == expected_partitions

    @pytest.mark.parametrize(
        "forced_checkpoint", ["p04/data.csv", "p10/data.csv", "p100/data.csv"]
    )
    def test_force_checkpoint_no_partitions(self, forced_checkpoint, mocked_csvs_in_s3):
        """Test that forcing the checkpoint to certain values results in no
        partitions returned from S3"""
        pds = IncrementalDataset(
            path=mocked_csvs_in_s3, dataset=DATASET, checkpoint=forced_checkpoint
        )
        loaded = pds.load()
        assert not loaded

        assert not pds._checkpoint.exists()
        pds.confirm()
        # confirming with no partitions available must have no effect
        assert not pds._checkpoint.exists()


class TestIncrementalDatasetCheckpointValidation:
    """Tests for path traversal protection in checkpoint filepath validation."""

    def test_absolute_path_traversal_blocked(self, tmp_path):
        """Absolute checkpoint filepath outside the dataset directory is rejected."""
        outside = str(tmp_path.parent / "bad_checkpoint")
        with pytest.raises(DatasetError, match="outside the dataset directory"):
            IncrementalDataset(
                path=str(tmp_path),
                dataset=DATASET,
                checkpoint={"filepath": outside},
            )

    def test_relative_traversal_blocked(self, tmp_path):
        """Relative checkpoint filepath that escapes the dataset directory via .. is rejected."""
        with pytest.raises(DatasetError, match="outside the dataset directory"):
            IncrementalDataset(
                path=str(tmp_path),
                dataset=DATASET,
                checkpoint={"filepath": "../bad_checkpoint"},
            )

    def test_filepath_within_base_allowed(self, tmp_path, partitioned_data_pandas):
        """A checkpoint filepath inside the dataset directory is accepted."""
        checkpoint_path = str(tmp_path / "my_checkpoint")
        pds = IncrementalDataset(
            path=str(tmp_path),
            dataset=DATASET,
            checkpoint={"filepath": checkpoint_path},
        )
        pds.save(partitioned_data_pandas)
        pds.confirm()
        assert Path(checkpoint_path).is_file()

    def test_s3_traversal_blocked(self, mocked_csvs_in_s3):
        """S3 checkpoint filepaths with .. traversal are rejected."""
        traversal_path = f"s3://{BUCKET_NAME}/csvs/../../../bad_checkpoint"
        with pytest.raises(DatasetError, match="outside the dataset directory"):
            IncrementalDataset(
                path=mocked_csvs_in_s3,
                dataset=DATASET,
                checkpoint={"filepath": traversal_path},
            )

    def test_s3_same_bucket_traversal_blocked(self, mocked_csvs_in_s3):
        """Same-bucket .. traversal that stays within the bucket is rejected."""
        traversal_path = f"s3://{BUCKET_NAME}/csvs/../outside"
        with pytest.raises(DatasetError, match="outside the dataset directory"):
            IncrementalDataset(
                path=mocked_csvs_in_s3,
                dataset=DATASET,
                checkpoint={"filepath": traversal_path},
            )

    def test_s3_cross_bucket_blocked(self, mocked_csvs_in_s3):
        """A checkpoint filepath pointing to a different S3 bucket is rejected."""
        cross_bucket_path = "s3://other-bucket/evil"
        with pytest.raises(DatasetError, match="outside the dataset directory"):
            IncrementalDataset(
                path=mocked_csvs_in_s3,
                dataset=DATASET,
                checkpoint={"filepath": cross_bucket_path},
            )
