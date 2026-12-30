from pathlib import Path
from unittest.mock import Mock

import pytest
import xarray as xr

from common.config import attributes as attributes_config
from common.config.attributes import NcAttributes


def test_apply_attributes():
    ds = xr.Dataset(
        {
            "var1": (("x", "y"), [[1, 2], [3, 4]]),
            "var2": (("x", "y"), [[5, 6], [7, 8]]),
        },
        coords={"x": [0, 1], "y": [0, 1]},
    )

    attrs = NcAttributes(
        global_attributes={"title": "Test Dataset", "institution": "Test Institute"},
        variables={
            "var1": {"units": "meters", "long_name": "Variable 1"},
            "var2": {"units": "seconds", "long_name": "Variable 2"},
        },
    )

    attrs.apply_to_dataset(ds)

    assert ds.attrs["title"] == "Test Dataset"
    assert ds.attrs["institution"] == "Test Institute"
    assert ds["var1"].attrs["units"] == "meters"
    assert ds["var1"].attrs["long_name"] == "Variable 1"
    assert ds["var2"].attrs["units"] == "seconds"
    assert ds["var2"].attrs["long_name"] == "Variable 2"


def test_load_attributes_from_yaml():
    path = Path(__file__).parent / "attributes.yaml"
    attrs = NcAttributes.from_yaml(path)

    assert attrs.global_attributes["project"] == "NERACOOS"
    assert attrs.global_attributes["institution"] == "Gulf of Maine Research Institute"
    assert attrs.variables["time"]["standard_name"] == "time"
    assert attrs.variables["time"]["axis"] == "T"
    assert attrs.variables["latitude"]["units"] == "degrees_north"
    assert attrs.variables["latitude"]["long_name"] == "Latitude"


@pytest.fixture
def metadata_service_response(monkeypatch):
    monkeypatch.setattr(
        attributes_config,
        "METADATA_SERVICE_URL",
        "https://metadata.example/{slug}",
    )
    response = Mock()
    monkeypatch.setattr(attributes_config.requests, "get", Mock(return_value=response))
    return response


@pytest.mark.parametrize("path", [None, "/0/nco_json"])
def test_load_attributes_from_metadata_service(
    monkeypatch,
    metadata_service_response,
    path,
):
    monkeypatch.setattr(attributes_config, "METADATA_SERVICE_NCOJSON_PATH", path)
    ncojson = {
        "attributes": {"title": {"type": "char", "data": "Test Dataset"}},
        "variables": {"temperature": {"attributes": {"units": "degree_C"}}},
    }
    metadata_service_response.json.return_value = (
        [{"nco_json": ncojson}] if path else ncojson
    )

    attrs = NcAttributes.from_metadata_service("test_dataset")

    assert attrs.global_attributes == {"title": "Test Dataset"}
    assert attrs.variables == {"temperature": {"units": "degree_C"}}


@pytest.mark.parametrize("path", ["/0/missing", "/1/nco_json"])
def test_load_attributes_from_metadata_service_with_invalid_path(
    monkeypatch,
    metadata_service_response,
    path,
):
    monkeypatch.setattr(attributes_config, "METADATA_SERVICE_NCOJSON_PATH", path)
    metadata_service_response.json.return_value = [{"nco_json": {}}]

    with pytest.raises(
        ValueError,
        match="^Error extracting metadata for test_dataset$",
    ):
        NcAttributes.from_metadata_service("test_dataset")
