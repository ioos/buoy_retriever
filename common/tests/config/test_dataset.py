from datetime import datetime
from pathlib import Path

import dagster as dg
import pytest

from common.config import ConfigState, DatasetBase, DatasetConfigBase


class DatasetTestConfig(DatasetConfigBase):
    """Test Dataset Config"""

    test_field: str


class DatasetTest(DatasetBase):
    """Test Dataset"""

    config: DatasetTestConfig


def test_dataset_config():
    """Test DatasetConfigBase"""
    config = DatasetTestConfig(test_field="test")
    assert config.test_field == "test"
    assert config.model_dump() == {"test_field": "test"}


def test_dataset_config_schema():
    """Test DatasetConfigBase JSON Schema"""
    assert DatasetTestConfig.model_json_schema() == {
        "title": "DatasetTestConfig",
        "type": "object",
        "properties": {
            "test_field": {"title": "Test Field", "type": "string"},
        },
        "required": ["test_field"],
        "description": "Test Dataset Config",
    }


def test_dataset():
    dataset = DatasetTest(
        slug="test-dataset",
        config=DatasetTestConfig(test_field="test"),
        created="2026-11-09T00:00:00.000Z",
        edited="2026-11-09T00:00:00.000Z",
    )
    assert dataset.slug == "test-dataset"
    assert dataset.safe_slug == "test_dataset"
    assert dataset.config.test_field == "test"
    assert dataset.model_dump() == {
        "slug": "test-dataset",
        "config": {"test_field": "test"},
        "config_state": ConfigState.DRAFT,
        "created": datetime.fromisoformat("2026-11-09T00:00:00.000Z"),
        "edited": datetime.fromisoformat("2026-11-09T00:00:00.000Z"),
    }


class LoadableTestDataset(DatasetBase):
    """A dataset class that can be loaded from a fixture"""

    config: DatasetConfigBase


def test_dataset_from_fixture():
    path = (
        Path(__file__).parent.parent.parent.parent
        / "docker-data/test-data/s3_timeseries/fixtures/empire_met.json"
    )
    created_dt_str = "2026-01-05T21:15:24.530Z"
    dataset = LoadableTestDataset.from_fixture(path, created_dt_str)
    assert dataset.slug == "empire_met"
    assert dataset.config_state == ConfigState.DRAFT


def test_dataset_from_fixture_approximate_timestamp():
    path = (
        Path(__file__).parent.parent.parent.parent
        / "docker-data/test-data/s3_timeseries/fixtures/empire_met.json"
    )
    created_dt_str = "2026-01-05T21:15:24.000Z"  # slightly different timestamp
    dataset = LoadableTestDataset.from_fixture(path, created_dt_str)
    assert dataset.slug == "empire_met"
    assert dataset.config_state == ConfigState.DRAFT


def test_base_key_prefix_not_implemented():
    dataset = DatasetTest(
        slug="test-dataset",
        config=DatasetTestConfig(test_field="test"),
        created="2026-11-09T00:00:00.000Z",
        edited="2026-11-09T00:00:00.000Z",
    )
    with pytest.raises(NotImplementedError):
        dataset.key_prefix  # noqa: B018
    with pytest.raises(NotImplementedError):
        dataset.config_asset_key()


def test_dataset_from_fixture_without_dataset(tmp_path):
    path = tmp_path / "empty.json"
    path.write_text('[{"model": "datasets.datasetconfig", "fields": {}}]')
    with pytest.raises(ValueError, match="No dataset found in fixture"):
        LoadableTestDataset.from_fixture(path, "2026-01-05T21:15:24.530Z")


class KeyedDataset(DatasetBase):
    config: DatasetTestConfig

    @property
    def key_prefix(self) -> list[str]:
        return ["Keyed", self.safe_slug]


def test_config_asset_key():
    dataset = KeyedDataset(
        slug="my-ds",
        config=DatasetTestConfig(test_field="t"),
        created="2026-11-09T00:00:00.000Z",
        edited="2026-11-09T00:00:00.000Z",
    )
    assert dataset.config_asset_key() == dg.AssetKey(
        ["Keyed", "my_ds", "dataset_config"],
    )


def test_config_external_asset_observes_edited_version():
    dataset = KeyedDataset(
        slug="my-ds",
        config=DatasetTestConfig(test_field="t"),
        created="2026-11-09T00:00:00.000Z",
        edited="2026-11-10T12:30:00.000Z",
    )
    asset = dataset.config_external_asset(group_name="grp")
    key = dataset.config_asset_key()

    defs = dg.Definitions(
        assets=[asset],
        jobs=[dg.define_asset_job("observe_config", selection=[key])],
    )
    result = defs.resolve_job_def("observe_config").execute_in_process()

    assert result.success
    observations = result.get_asset_observation_events()
    assert len(observations) == 1
    observation = observations[0].event_specific_data.asset_observation
    assert observation.asset_key == key
    assert observation.tags["dagster/data_version"] == dataset.edited.isoformat()


def test_dataset_from_fixture_invalid_timestamp():
    path = (
        Path(__file__).parent.parent.parent.parent
        / "docker-data/test-data/s3_timeseries/fixtures/empire_met.json"
    )
    created_dt_str = "2026-01-01T01:00:00.000Z"
    with pytest.raises(ValueError) as e:
        LoadableTestDataset.from_fixture(path, created_dt_str)
    assert (
        str(e.value)
        == f"No dataset config found in fixture {path} with created datetime {created_dt_str}"
    )
