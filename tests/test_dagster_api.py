import json
from unittest.mock import Mock

import httpx
import pytest
from dagster import AssetKey
from dagster_graphql import DagsterGraphQLClient

from buoy_retriever.dagster_api import (
    DagsterAPIClient,
    coerce_asset_keys,
    dagster_endpoint,
)


def test_bare_asset_key_is_rejected():
    with pytest.raises(TypeError):
        coerce_asset_keys(AssetKey(["Hohonu", "station", "daily_df"]))


def test_multi_part_paths_stay_single_keys():
    assert coerce_asset_keys([["Hohonu", "station", "daily_df"]]) == [
        AssetKey(["Hohonu", "station", "daily_df"]),
    ]


def test_mixed_coercible_keys():
    key = AssetKey(["a", "b"])
    assert coerce_asset_keys([key, "single", ["multi", "part"]]) == [
        key,
        AssetKey("single"),
        AssetKey(["multi", "part"]),
    ]


def test_flat_strings_are_single_part_keys():
    assert coerce_asset_keys(["a", "b"]) == [AssetKey("a"), AssetKey("b")]


def test_bare_string_is_rejected():
    with pytest.raises(TypeError):
        coerce_asset_keys("Hohonu")


def test_dagster_endpoint_default(monkeypatch):
    monkeypatch.delenv("DAGSTER_BASE_URL", raising=False)
    assert dagster_endpoint() == "http://dagster_ui:3002"


def test_dagster_endpoint_env_override(monkeypatch):
    monkeypatch.setenv("DAGSTER_BASE_URL", "http://example.test:1234")
    assert dagster_endpoint() == "http://example.test:1234"
    assert DagsterAPIClient(repository="r").base_url == "http://example.test:1234"


def test_http_client_is_cached():
    client = DagsterAPIClient(base_url="http://dagster.test:3000", repository="repo")
    http = client.http_client()
    assert isinstance(http, httpx.Client)
    assert str(http.base_url).rstrip("/") == "http://dagster.test:3000"
    assert client.http_client() is http


def test_graphql_client_is_cached_and_parses_url(monkeypatch):
    created = []

    class FakeGraphQL:
        def __init__(self, hostname, port_number=None):
            created.append((hostname, port_number))

    monkeypatch.setattr("buoy_retriever.dagster_api.DagsterGraphQLClient", FakeGraphQL)
    client = DagsterAPIClient(base_url="http://dagster.test:3456", repository="repo")

    first = client.graphql_client()
    assert client.graphql_client() is first
    assert created == [("dagster.test", 3456)]


@pytest.fixture
def gql_client():
    client = DagsterAPIClient(base_url="http://dagster.test:3000", repository="repo")
    client._graph_ql_client = Mock(spec=DagsterGraphQLClient)
    return client


def test_reload_repo(gql_client):
    gql_client.reload_repo()
    gql_client._graph_ql_client.reload_repository_location.assert_called_once_with(
        "repo",
    )


def test_materialize_assets_without_partition(gql_client):
    gql_client._graph_ql_client.submit_job_execution.return_value = "run-1"

    run_id = gql_client.materialize_assets([["a", "b"], "c"])

    assert run_id == "run-1"
    gql_client._graph_ql_client.submit_job_execution.assert_called_once_with(
        "__ASSET_JOB",
        repository_location_name="repo",
        repository_name="__repository__",
        asset_selection=[AssetKey(["a", "b"]), AssetKey("c")],
        tags={},
    )


def test_materialize_assets_with_partition(gql_client):
    gql_client._graph_ql_client.submit_job_execution.return_value = "run-2"

    run_id = gql_client.materialize_assets([["a", "b"]], "2026-01-01")

    assert run_id == "run-2"
    kwargs = gql_client._graph_ql_client.submit_job_execution.call_args.kwargs
    assert kwargs["tags"] == {"dagster/partition": "2026-01-01"}
    assert kwargs["asset_selection"] == [AssetKey(["a", "b"])]


def test_materialize_assets_for_partitions(gql_client):
    gql_client._graph_ql_client.submit_job_execution.side_effect = ["r1", "r2"]

    runs = gql_client.materialize_assets_for_partitions(
        [["a", "b"]],
        ["2026-01-01", "2026-01-02"],
    )

    assert runs == {"2026-01-01": "r1", "2026-01-02": "r2"}
    tags = [
        c.kwargs["tags"]
        for c in gql_client._graph_ql_client.submit_job_execution.call_args_list
    ]
    assert tags == [
        {"dagster/partition": "2026-01-01"},
        {"dagster/partition": "2026-01-02"},
    ]


def make_http_client(requests: list, status_code: int = 200) -> DagsterAPIClient:
    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status_code, json={})

    client = DagsterAPIClient(base_url="http://dagster.test:3000", repository="repo")
    client._http_client = httpx.Client(
        base_url="http://dagster.test:3000",
        transport=httpx.MockTransport(handler),
    )
    return client


def test_report_observation_without_metadata():
    requests = []
    client = make_http_client(requests)

    client.report_observation(["a", "b"], "v1")

    assert len(requests) == 1
    assert requests[0].method == "POST"
    assert requests[0].url.path == "/report_asset_observation/"
    assert json.loads(requests[0].content) == {
        "asset_key": ["a", "b"],
        "data_version": "v1",
    }


def test_report_observation_with_metadata():
    requests = []
    client = make_http_client(requests)

    client.report_observation(["a", "b"], "v1", {"k": "v"})

    assert json.loads(requests[0].content) == {
        "asset_key": ["a", "b"],
        "data_version": "v1",
        "metadata": {"k": "v"},
    }


def test_report_observation_raises_on_error_status():
    client = make_http_client([], status_code=500)

    with pytest.raises(httpx.HTTPStatusError):
        client.report_observation(["a"], "v1")
