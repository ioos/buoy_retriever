from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest

from buoy_retriever.config import ConfigState
from hohonu import PIPELINE_SLUG, HohonuDataset
from subscriber import HohonuSubscriber

TEST_DATA_DIR = Path("/mnt/test-data/hohonu/")


@pytest.fixture
def dataset():
    config_path = TEST_DATA_DIR / "fixtures/boothbay_dmr.json"
    return HohonuDataset.from_fixture(config_path, "2026-01-10T14:03:55.644Z")


@pytest.fixture
def subscriber():
    sub = HohonuSubscriber()
    sub._dagster_api_client = Mock()
    return sub


def with_state(dataset: HohonuDataset, state: ConfigState, **config_updates):
    config = dataset.config.model_copy(update=config_updates)
    return dataset.model_copy(update={"config_state": state, "config": config})


def test_subscriber_defaults():
    sub = HohonuSubscriber()
    assert sub.dataset_type is HohonuDataset
    assert sub.pipeline_slug == PIPELINE_SLUG


def test_daily_df_asset_key(dataset):
    assert dataset.daily_df_asset_key() == ["Hohonu", dataset.safe_slug, "daily_df"]


def test_new_config_testing_backfills_last_month(subscriber, dataset):
    # A start date a few months back so the last monthly window is well defined
    start = (datetime.now(UTC) - timedelta(days=100)).date()
    ds = with_state(dataset, ConfigState.TESTING, start_date=start)

    subscriber.new_config(ds)

    client = subscriber._dagster_api_client
    client.reload_repo.assert_called_once()
    client.report_observation.assert_called_once()
    client.materialize_assets_for_partitions.assert_called_once()

    asset_keys, partitions = client.materialize_assets_for_partitions.call_args.args
    assert asset_keys == [ds.daily_df_asset_key()]

    monthly = ds.monthly_partitions()
    window = monthly.time_window_for_partition_key(monthly.get_last_partition_key())
    today = datetime.now(UTC).date()

    assert partitions
    for p in partitions:
        day = date.fromisoformat(p)
        assert window.start.date() <= day < window.end.date()
        assert day <= today
    assert partitions == sorted(partitions)


def test_new_config_published_does_not_materialize(subscriber, dataset):
    ds = with_state(dataset, ConfigState.PUBLISHED)

    subscriber.new_config(ds)

    client = subscriber._dagster_api_client
    client.reload_repo.assert_called_once()
    client.report_observation.assert_called_once()
    client.materialize_assets_for_partitions.assert_not_called()


def test_new_config_draft_does_not_materialize(subscriber, dataset):
    ds = with_state(dataset, ConfigState.DRAFT)

    subscriber.new_config(ds)

    subscriber._dagster_api_client.materialize_assets_for_partitions.assert_not_called()


def test_updated_config_reloads_when_start_date_changes(subscriber, dataset):
    old = with_state(dataset, ConfigState.PUBLISHED)
    new = with_state(
        dataset,
        ConfigState.PUBLISHED,
        start_date=old.config.start_date + timedelta(days=30),
    )

    subscriber.updated_config(new, old)

    client = subscriber._dagster_api_client
    client.reload_repo.assert_called_once()
    client.report_observation.assert_called_once()


def test_updated_config_without_start_date_change_only_reports(subscriber, dataset):
    old = with_state(dataset, ConfigState.PUBLISHED)
    new = with_state(dataset, ConfigState.PUBLISHED, station="renamed")

    subscriber.updated_config(new, old)

    client = subscriber._dagster_api_client
    client.reload_repo.assert_not_called()
    client.report_observation.assert_called_once()
