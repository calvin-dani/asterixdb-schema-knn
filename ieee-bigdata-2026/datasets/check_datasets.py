#!/usr/bin/env python3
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
"""Check that the dataset files are the ones the paper used.

For each file: present, record count equal to Table II, and sha256 equal to SHA256SUMS (taken
from the copies used for the paper's runs). A file with the right count but another checksum is
reported as a warning: a different release of the same dataset can give different results.
Exit code 0 only if every file is present with the right count.
"""

import argparse
import hashlib
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "scripts"))
from common import DATASETS  # noqa: E402


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def records(path):
    with open(path, "rb") as f:
        return sum(1 for line in f if line.strip())


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("data_dir", type=Path)
    ap.add_argument("--no-sha", action="store_true", help="skip the checksums (faster)")
    a = ap.parse_args()
    sums = dict(reversed(line.split()) for line in (HERE / "SHA256SUMS").read_text().splitlines() if line)
    bad = 0
    for name, fname, expected in DATASETS:
        p = a.data_dir / fname
        if not p.is_file():
            print(f"MISSING  {fname}")
            bad += 1
            continue
        n = records(p)
        if n != expected:
            print(f"COUNT    {fname}: {n} records, expected {expected}")
            bad += 1
            continue
        if a.no_sha:
            print(f"OK       {fname}: {n} records")
        elif sha256(p) == sums[fname]:
            print(f"OK       {fname}: {n} records, sha256 matches")
        else:
            print(f"WARNING  {fname}: {n} records, but sha256 differs from the paper's copy")
    print("DATASETS OK" if not bad else f"{bad} dataset problem(s)")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
