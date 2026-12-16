#!/bin/bash
# Get Hohonu dataset ncoJson metadata from an RA ERDDAP
# and write to an ncoJson file.
#
# Note: requires ERDDAP to be at least v2.31.0 for
# ncoJson metadata output format.
#
# Examples:
# ./get-erddap-dataset.sh erddap.secoora.org fernandina-beach-1-fl io_hohonu_fernandina_beach_1
# ./get-erddap-dataset.sh data.neracoos.org Hohonu_tide_Boothbay_Harbor_ME boothbay_dmr

if ! command -v jq >/dev/null 2>&1; then
  echo "jq is required" >&1
  exit 1
fi

ERDDAP_HOST="$1"
ERDDAP_DATASET_ID="$2"
BUOY_RETRIEVER_ID="$3"

cd "$(dirname "$0")" || exit
mkdir -p ./metadata

# Remove _NCProperties attribute if present, as it can cause NetCDF writing errors.
# Force featureType global attribute to TimeSeries (erddapper enforces it).
# Remove sourceUrl global attribute if its value is "(local files)" (erddapper requires a URL)
curl -sSL "https://${ERDDAP_HOST}/erddap/info/${ERDDAP_DATASET_ID}.ncoJson" \
  | jq 'del(.attributes._NCProperties) | .attributes.featureType.data = "TimeSeries"' \
  | jq 'del(.attributes.sourceUrl | select(.data == "(local files)"))' \
  > "./metadata/${BUOY_RETRIEVER_ID}.json"
