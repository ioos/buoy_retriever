from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest
from dagster import AssetKey

from buoy_retriever.config import DatasetBase, DatasetConfigBase
from buoy_retriever.config import subscriber as subscriber_module
from buoy_retriever.config.subscriber import Subscriber


class SubConfig(DatasetConfigBase):
    value: str = "x"


class SubDataset(DatasetBase):
    config: SubConfig

    @property
    def key_prefix(self) -> list[str]:
        return ["Test", self.safe_slug]


class StopLoop(Exception):
    """Raised to break out of the infinite subscribe loop."""


BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)


def make_dataset(slug="ds-one", edited_offset=0, value="x") -> SubDataset:
    return SubDataset(
        slug=slug,
        config=SubConfig(value=value),
        created=BASE_TIME,
        edited=BASE_TIME + timedelta(hours=edited_offset),
    )


class RecordingSubscriber(Subscriber[SubDataset]):
    """Subscriber that records the hooks it is called with."""

    dataset_type: type[SubDataset] = SubDataset
    pipeline_slug: str = "test-pipeline"

    # Pydantic ignores plain attributes with a leading underscore as private attrs
    _calls: list | None = None

    def record(self, *call):
        if self._calls is None:
            self._calls = []
        self._calls.append(call)

    def initial_config(self, dataset):
        self.record("initial", dataset.slug)

    def new_config(self, dataset):
        self.record("new", dataset.slug)

    def updated_config(self, new, old):
        self.record("updated", new.slug, new.edited, old.edited)


@pytest.fixture
def fake_backend(monkeypatch):
    """Patch BackendAPIClient to return scripted dataset lists per iteration."""
    state = {"script": [], "calls": []}

    class FakeBackend:
        def datasets_for_pipeline(self, pipeline_slug, dataset_model):
            state["calls"].append((pipeline_slug, dataset_model))
            return state["script"][len(state["calls"]) - 1]

    monkeypatch.setattr(subscriber_module, "BackendAPIClient", FakeBackend)
    return state


@pytest.fixture
def stop_after(monkeypatch):
    """Make time.sleep raise StopLoop on the Nth call."""

    def _stop_after(n):
        count = {"n": 0}

        def fake_sleep(_seconds):
            count["n"] += 1
            if count["n"] >= n:
                raise StopLoop

        monkeypatch.setattr(subscriber_module.time, "sleep", fake_sleep)

    return _stop_after


def test_subscribe_loop_routes_datasets(fake_backend, stop_after):
    a_v1 = make_dataset("a")
    b_v1 = make_dataset("b")
    a_v2 = make_dataset("a", edited_offset=1)
    c_v1 = make_dataset("c")
    fake_backend["script"] = [
        [a_v1, b_v1],  # initial load
        [a_v1, b_v1, c_v1],  # c is new, a and b unchanged
        [a_v2, b_v1, c_v1],  # a updated
        [a_v2, b_v1, c_v1],  # nothing changed
    ]
    stop_after(4)

    sub = RecordingSubscriber()
    with pytest.raises(StopLoop):
        sub.subscribe_loop(sleep_seconds=0)

    assert sub._calls == [
        ("initial", "a"),
        ("initial", "b"),
        ("new", "c"),
        ("updated", "a", a_v2.edited, a_v1.edited),
    ]
    assert fake_backend["calls"] == [("test-pipeline", SubDataset)] * 4


def test_subscribe_loop_passes_sleep_seconds(fake_backend, monkeypatch):
    fake_backend["script"] = [[]]
    sleeps = []

    def fake_sleep(seconds):
        sleeps.append(seconds)
        raise StopLoop

    monkeypatch.setattr(subscriber_module.time, "sleep", fake_sleep)

    with pytest.raises(StopLoop):
        RecordingSubscriber().subscribe_loop(sleep_seconds=7)

    assert sleeps == [7]


def test_reload_only_once_per_iteration(fake_backend, stop_after):
    fake_backend["script"] = [[make_dataset("a")], [make_dataset("a")]]
    client = Mock()

    class ReloadingSubscriber(RecordingSubscriber):
        def initial_config(self, dataset):
            self.reload()
            self.reload()

    sub = ReloadingSubscriber()
    sub._dagster_api_client = client
    stop_after(1)
    with pytest.raises(StopLoop):
        sub.subscribe_loop()
    assert client.reload_repo.call_count == 1
    assert sub._reloaded is True

    # The next iteration resets the flag, so a reload is allowed again
    fake_backend["calls"].clear()
    stop_after(1)
    with pytest.raises(StopLoop):
        sub.subscribe_loop()
    assert client.reload_repo.call_count == 2


def test_reload_resets_flag_between_iterations(fake_backend, stop_after):
    a = make_dataset("a")
    b = make_dataset("b")
    fake_backend["script"] = [[a], [a, b], [a, b, make_dataset("c")]]
    client = Mock()

    class ReloadOnNew(RecordingSubscriber):
        def new_config(self, dataset):
            self.reload()

    sub = ReloadOnNew()
    sub._dagster_api_client = client
    stop_after(3)
    with pytest.raises(StopLoop):
        sub.subscribe_loop()

    # One reload each for iterations 2 and 3
    assert client.reload_repo.call_count == 2


def test_report_config_observation():
    dataset = make_dataset("my-ds", edited_offset=2, value="hello")
    client = Mock()
    sub = RecordingSubscriber()
    sub._dagster_api_client = client

    sub.report_config_observation(dataset)

    client.report_observation.assert_called_once_with(
        AssetKey(["Test", "my_ds", "dataset_config"]).parts,
        dataset.edited.isoformat(),
        {
            "last_modified": dataset.edited.isoformat(),
            "config": dataset.model_dump_json(),
        },
    )
    metadata = client.report_observation.call_args.args[2]
    assert '"value":"hello"' in metadata["config"]


def test_default_hooks():
    """Base class hooks: initial/updated report, new reloads and reports."""
    dataset = make_dataset()
    client = Mock()
    sub = Subscriber[SubDataset](dataset_type=SubDataset, pipeline_slug="p")
    sub._dagster_api_client = client

    sub.initial_config(dataset)
    assert client.report_observation.call_count == 1
    client.reload_repo.assert_not_called()

    sub.updated_config(make_dataset(edited_offset=1), dataset)
    assert client.report_observation.call_count == 2
    client.reload_repo.assert_not_called()

    sub.new_config(dataset)
    assert client.reload_repo.call_count == 1
    assert client.report_observation.call_count == 3


def test_new_config_reloads_before_reporting():
    dataset = make_dataset()
    client = Mock()
    sub = Subscriber[SubDataset](dataset_type=SubDataset, pipeline_slug="p")
    sub._dagster_api_client = client

    sub.new_config(dataset)

    names = [c[0] for c in client.method_calls]
    assert names == ["reload_repo", "report_observation"]


def test_dagster_client_is_cached(monkeypatch):
    created = []

    class FakeClient:
        def __init__(self, repository):
            created.append(repository)

    monkeypatch.setattr(subscriber_module, "DagsterAPIClient", FakeClient)
    sub = Subscriber[SubDataset](dataset_type=SubDataset, pipeline_slug="my-pipe")

    first = sub.dagster_client()
    second = sub.dagster_client()

    assert first is second
    assert created == ["my-pipe"]
