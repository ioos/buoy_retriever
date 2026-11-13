from unittest.mock import Mock

import pytest
from s3_timeseries import PIPELINE_SLUG, S3TimeseriesDataset
from subscriber import S3TimeseriesSubscriber


@pytest.fixture
def dataset(test_data_dir):
    config_path = test_data_dir / "fixtures/empire_met.json"
    return S3TimeseriesDataset.from_fixture(config_path, "2026-01-09T01:31:15.453Z")


def test_subscriber_defaults():
    sub = S3TimeseriesSubscriber()
    assert sub.dataset_type is S3TimeseriesDataset
    assert sub.pipeline_slug == PIPELINE_SLUG


def test_new_config_reloads_and_reports(dataset):
    sub = S3TimeseriesSubscriber()
    sub._dagster_api_client = Mock()

    sub.new_config(dataset)

    client = sub._dagster_api_client
    client.reload_repo.assert_called_once()
    client.report_observation.assert_called_once_with(
        tuple(dataset.config_asset_key().parts),
        dataset.edited.isoformat(),
        {
            "last_modified": dataset.edited.isoformat(),
            "config": dataset.model_dump_json(),
        },
    )
