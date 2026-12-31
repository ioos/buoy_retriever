from datetime import date
from typing import Annotated

import httpx
import pytest
from pydantic import Field

from buoy_retriever import config


class HohonuConfig(
    config.DatasetConfigBase,
    # config.AttributeConfigMixin,
):
    """Configuration for Hohonu Dataset"""

    station: Annotated[str, Field(description="Station name/timeseries_id")]
    hohonu_id: Annotated[str, Field(description="Hohonu station ID")]
    start_date: date

    latitude: Annotated[
        float,
        Field(description="Fixed latitude of the station"),
    ]
    longitude: Annotated[
        float,
        Field(description="Fixed longitude of the station"),
    ]


class HohonuDataset(config.DatasetBase):
    """Hohonu Dataset"""

    config: Annotated[
        HohonuConfig,
        Field(description="The configuration for the dataset."),
    ]

    def daily_partition_path(self):
        """Path to daily partitions"""
        return (
            self.safe_slug
            + "/daily/{partition_key_dt:%Y}/{partition_key_dt:%m}/{partition_key_dt:%Y-%m-%d}.csv"
        )

    def monthly_partition_path(self):
        """Path to monthly partitions"""
        return self.safe_slug + "/" + self.slug + "_{partition_key_dt:%Y-%m}.nc"


def test_api_client_key_requires_key(monkeypatch):
    from buoy_retriever import backend_api

    monkeypatch.setattr(backend_api, "BACKEND_API_KEY", "")
    with pytest.raises(ValueError, match="BACKEND_API_KEY must be set"):
        backend_api.api_client_key()


def test_register_pipeline_skipped_in_runs(monkeypatch):
    """Runs (DAGSTER_RUN_JOB_NAME set) must not re-register the pipeline"""
    from buoy_retriever.backend_api import BackendAPIClient

    def fail(*args, **kwargs):
        raise AssertionError("httpx.post should not be called")

    monkeypatch.setenv("DAGSTER_RUN_JOB_NAME", "some_job")
    monkeypatch.setattr(httpx, "post", fail)

    pipeline = config.PipelineConfig(
        slug="hohonu",
        name="Hohonu",
        description="Fetch tide data from Hohonu's API",
        dataset_config=HohonuConfig,
    )
    assert BackendAPIClient().register_pipeline(pipeline) is None


def test_datasets_for_pipeline_skips_invalid(monkeypatch):
    from buoy_retriever.backend_api import BackendAPIClient

    valid = {
        "slug": "good",
        "config": {
            "station": "s",
            "hohonu_id": "h",
            "start_date": "2026-01-01",
            "latitude": 1.0,
            "longitude": 2.0,
        },
        "config_state": "Published",
        "created": "2026-01-01T00:00:00Z",
        "edited": "2026-01-02T00:00:00Z",
    }
    invalid = {**valid, "slug": "bad", "config": {"station": "s"}}

    def fake_get(url, **kwargs):
        assert url.endswith("configs/by-pipeline/hohonu/")
        assert kwargs["headers"] == {"X-API-KEY": "key"}
        return httpx.Response(
            200,
            json=[invalid, valid],
            request=httpx.Request("GET", url),
        )

    monkeypatch.setattr(httpx, "get", fake_get)

    datasets = BackendAPIClient(api_key="key").datasets_for_pipeline(
        "hohonu",
        HohonuDataset,
    )

    assert [d.slug for d in datasets] == ["good"]


@pytest.mark.vcr()
def test_can_register_pipeline():
    """Test we can register a pipeline with the backend API"""
    from buoy_retriever.backend_api import BackendAPIClient

    pipeline = config.PipelineConfig(
        slug="hohonu",
        name="Hohonu",
        description="Fetch tide data from Hohonu's API",
        dataset_config=HohonuConfig,
    )

    api_client = BackendAPIClient(api_endpoint="http://localhost:8080/backend/api/")
    result = api_client.register_pipeline(pipeline)

    assert result["slug"] == "hohonu"


@pytest.mark.vcr()
def test_can_get_datasets():
    """Test we can get datasets for a pipeline from the backend API"""
    from buoy_retriever.backend_api import BackendAPIClient

    api_client = BackendAPIClient(api_endpoint="http://localhost:3000/backend/api/")
    datasets = api_client.datasets_for_pipeline(
        "hohonu",
        HohonuDataset,
    )

    assert len(datasets) > 0
    for ds in datasets:
        assert isinstance(ds, HohonuDataset)
