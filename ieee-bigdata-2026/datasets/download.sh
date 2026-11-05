#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Fetch the Exp. 1/4 datasets into DATA_DIR, then check them.
#
#   download.sh DATA_DIR [--yelp-kaggle]
#
# The data is not redistributed with this repository: the Yelp Dataset Terms of Use forbid
# distributing it (section 4.A, 4.H), so each user downloads it under their own agreement.
#
# Pharma (ROAM): Kaggle roamresearch/prescriptionbasedprediction, via the Kaggle CLI
#   (pip install kaggle; API token in ~/.kaggle/kaggle.json).
# Yelp: accept the terms at https://www.yelp.com/dataset/download and put yelp_dataset.tar in
#   DATA_DIR; this script extracts the five JSON files. --yelp-kaggle instead downloads Kaggle's
#   yelp-dataset/yelp-dataset, which may be a different release (check_datasets.py will say).
set -euo pipefail

DIR=${1:?usage: download.sh DATA_DIR [--yelp-kaggle]}
YELP_KAGGLE=${2:-}
HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$DIR"
YELP_FILES=(business checkin review tip user)
ROAM=roam_prescription_based_prediction_org.jsonl

need_kaggle() {
  command -v kaggle > /dev/null || { echo "kaggle CLI not found: pip install kaggle" >&2; exit 1; }
}

# --- Pharma ---------------------------------------------------------------------------------
if [ ! -f "$DIR/$ROAM" ]; then
  need_kaggle
  tmp=$(mktemp -d "$DIR/.roam.XXXX")
  kaggle datasets download -d roamresearch/prescriptionbasedprediction -p "$tmp" --unzip
  found=$(find "$tmp" -name '*.jsonl' | head -1)
  [ -n "$found" ] || { echo "no .jsonl file in the ROAM download: $(ls "$tmp")" >&2; exit 1; }
  # The scripts expect the file name used in the paper's runs.
  mv "$found" "$DIR/$ROAM" && rm -rf "$tmp"
fi

# --- Yelp -----------------------------------------------------------------------------------
missing=0
for f in "${YELP_FILES[@]}"; do [ -f "$DIR/yelp_academic_dataset_$f.json" ] || missing=1; done
if [ $missing = 1 ]; then
  if [ "$YELP_KAGGLE" = "--yelp-kaggle" ]; then
    need_kaggle
    kaggle datasets download -d yelp-dataset/yelp-dataset -p "$DIR" --unzip
  elif [ -f "$DIR/yelp_dataset.tar" ]; then
    tar -xf "$DIR/yelp_dataset.tar" -C "$DIR" $(printf 'yelp_academic_dataset_%s.json ' "${YELP_FILES[@]}")
  else
    cat >&2 <<EOF
Yelp files missing. Either
  1. accept the terms at https://www.yelp.com/dataset/download, download the JSON archive,
     unpack it so that $DIR/yelp_dataset.tar exists, and rerun this script; or
  2. rerun with --yelp-kaggle (Kaggle yelp-dataset/yelp-dataset).
EOF
    exit 1
  fi
fi

python3 "$HERE/check_datasets.py" "$DIR"
