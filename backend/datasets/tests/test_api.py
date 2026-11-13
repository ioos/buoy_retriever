"""Tests for the datasets API, in particular get_configs_by_pipeline."""

from datetime import datetime, timezone

import pytest
from django.contrib.auth import get_user_model
from django.test import Client

from datasets.models import Dataset, DatasetConfig
from pipelines.models import Pipeline, PipelineApiKey

DATASET_TIME = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
CONFIG_CREATED = datetime(2024, 2, 2, 8, 30, 0, tzinfo=timezone.utc)
CONFIG_EDITED = datetime(2024, 3, 3, 9, 45, 0, tzinfo=timezone.utc)

URL = "/backend/api/configs/by-pipeline/{slug}/"


def _make_pipeline(slug):
    return Pipeline.objects.create(
        slug=slug,
        name=slug,
        config_schema={},
        description="A test pipeline",
    )


def _make_dataset(pipeline, slug, state=Dataset.State.ACTIVE):
    dataset = Dataset.objects.create(slug=slug, pipeline=pipeline, state=state)
    Dataset.objects.filter(pk=dataset.pk).update(
        created=DATASET_TIME,
        edited=DATASET_TIME,
    )
    return dataset


def _make_config(dataset, state, config=None):
    cfg = DatasetConfig.objects.create(
        dataset=dataset,
        state=state,
        config=config or {},
    )
    DatasetConfig.objects.filter(pk=cfg.pk).update(
        created=CONFIG_CREATED,
        edited=CONFIG_EDITED,
    )
    return cfg


@pytest.fixture
def pipeline(db):
    return _make_pipeline("test-pipeline")


@pytest.fixture
def api_key(db):
    user = get_user_model().objects.create_user(username="keyholder", password="x")
    return PipelineApiKey.objects.create(user=user, name="test key")


@pytest.fixture
def client():
    return Client()


def _get(client, key_value, slug="test-pipeline"):
    return client.get(URL.format(slug=slug), HTTP_X_API_KEY=key_value)


@pytest.mark.django_db
def test_returns_published_and_testing_configs(client, api_key, pipeline):
    published = _make_dataset(pipeline, "pub-dataset")
    _make_config(published, DatasetConfig.State.PUBLISHED, {"a": 1})
    testing = _make_dataset(pipeline, "test-dataset")
    _make_config(testing, DatasetConfig.State.TESTING, {"b": 2})

    response = _get(client, api_key.key_value)

    assert response.status_code == 200
    by_slug = {item["slug"]: item for item in response.json()}
    assert set(by_slug) == {"pub-dataset", "test-dataset_testing"}

    assert by_slug["pub-dataset"]["config"] == {"a": 1}
    assert by_slug["pub-dataset"]["config_state"] == "Published"
    assert by_slug["test-dataset_testing"]["config"] == {"b": 2}
    assert by_slug["test-dataset_testing"]["config_state"] == "Testing"


@pytest.mark.django_db
def test_timestamps_come_from_config_not_dataset(client, api_key, pipeline):
    dataset = _make_dataset(pipeline, "pub-dataset")
    _make_config(dataset, DatasetConfig.State.PUBLISHED)

    response = _get(client, api_key.key_value)

    assert response.status_code == 200
    (item,) = response.json()
    assert datetime.fromisoformat(item["created"]) == CONFIG_CREATED
    assert datetime.fromisoformat(item["edited"]) == CONFIG_EDITED
    assert datetime.fromisoformat(item["created"]) != DATASET_TIME
    assert datetime.fromisoformat(item["edited"]) != DATASET_TIME


@pytest.mark.django_db
def test_testing_suffix_only_on_testing_configs(client, api_key, pipeline):
    """A dataset with both a published and testing config yields both entries."""
    dataset = _make_dataset(pipeline, "both")
    _make_config(dataset, DatasetConfig.State.PUBLISHED)
    _make_config(dataset, DatasetConfig.State.TESTING)

    response = _get(client, api_key.key_value)

    assert response.status_code == 200
    states = {item["slug"]: item["config_state"] for item in response.json()}
    assert states == {"both": "Published", "both_testing": "Testing"}


@pytest.mark.django_db
def test_excludes_draft_configs(client, api_key, pipeline):
    dataset = _make_dataset(pipeline, "drafty")
    _make_config(dataset, DatasetConfig.State.DRAFT)

    response = _get(client, api_key.key_value)

    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.django_db
def test_excludes_non_active_datasets(client, api_key, pipeline):
    dataset = _make_dataset(pipeline, "disabled", state=Dataset.State.DISABLED)
    _make_config(dataset, DatasetConfig.State.PUBLISHED)
    _make_config(dataset, DatasetConfig.State.TESTING)

    response = _get(client, api_key.key_value)

    assert response.status_code == 200
    assert response.json() == []


@pytest.mark.django_db
def test_excludes_other_pipelines(client, api_key, pipeline):
    other = _make_pipeline("other-pipeline")
    mine = _make_dataset(pipeline, "mine")
    _make_config(mine, DatasetConfig.State.PUBLISHED)
    theirs = _make_dataset(other, "theirs")
    _make_config(theirs, DatasetConfig.State.PUBLISHED)

    response = _get(client, api_key.key_value)

    assert response.status_code == 200
    assert [item["slug"] for item in response.json()] == ["mine"]


@pytest.mark.django_db
def test_missing_api_key_is_unauthorized(client, pipeline):
    response = client.get(URL.format(slug="test-pipeline"))

    assert response.status_code == 401


@pytest.mark.django_db
def test_invalid_api_key_is_unauthorized(client, pipeline):
    response = _get(client, "not-a-real-key")

    assert response.status_code == 401


@pytest.mark.django_db
def test_inactive_api_key_is_unauthorized(client, api_key, pipeline):
    api_key.is_active = False
    api_key.save()

    response = _get(client, api_key.key_value)

    assert response.status_code == 401
