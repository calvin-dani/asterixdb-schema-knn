<!--
 ! Licensed to the Apache Software Foundation (ASF) under one
 ! or more contributor license agreements.  See the NOTICE file
 ! distributed with this work for additional information
 ! regarding copyright ownership.  The ASF licenses this file
 ! to you under the Apache License, Version 2.0 (the
 ! "License"); you may not use this file except in compliance
 ! with the License.  You may obtain a copy of the License at
 !
 !   http://www.apache.org/licenses/LICENSE-2.0
 !
 ! Unless required by applicable law or agreed to in writing,
 ! software distributed under the License is distributed on an
 ! "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 ! KIND, either express or implied.  See the License for the
 ! specific language governing permissions and limitations
 ! under the License.
 !-->

# Queryable schema inference in AsterixDB: IEEE BigData 2026 artifact

This directory holds what you need to rebuild and rerun the experiments of

> *From NoSQL to KnowSQL: Queryable Schema Inference in NoSQL Databases*, IEEE BigData 2026.

The paper adds four SQL++ functions that return a JSON Schema (draft 2020-12):

| Function | Paper name | Reads |
|---|---|---|
| `COLLECTION_SCHEMA(db, dv, ds)` | Collection Schema Inference | the dataset's declared type (metadata) |
| `QUERY_SCHEMA((query))` | Query Schema Inference | the query result, aggregated in parallel |
| `CURRENT_SCHEMA(db, dv, ds)` | LSM Schema Inference | schemas stored in the columnar LSM components |
| `SAMPLE_SCHEMA(db, dv, ds)` | Sample Schema Inference | the `ANALYZE` sample |

## What is covered

| Paper | Here | Notes |
|---|---|---|
| Exp. 1, correctness (recall) | `run_all.sh exp1` | 6 of the 7 datasets of Table II; GitHub is not scripted (see Limits) |
| Exp. 4, runtime, AsterixDB bars | `run_all.sh exp4` | the 4 functions; the Spark baselines are separate projects |
| Exp. 2/3, speed-up/scale-up | not included | 220 GB Twitter data that cannot be redistributed |

## Code on this branch

The branch is Apache AsterixDB `master` plus two commits:

1. **`[NO ISSUE][*DB] Add JSON schema inference`**: the four functions, as under review upstream (Gerrit change 19044, patch set 13).
2. **`[NO ISSUE][*DB] Track nulls, sample all nodes`**:
   - Inferred schemas keep `null`: a field that is sometimes null becomes `"type": ["string", "null"]`. Without this, Y_Business recall is 0.78 for CURRENT, QUERY and SAMPLE schema.
   - Columnar null flags are stored in a separate LSM component-metadata entry, so the on-disk column schema format is unchanged.
   - `SAMPLE_SCHEMA` merges the `ANALYZE` samples of **all** nodes; before, it read one random node's share.

This directory (scripts, configs, README) is a third commit.

## 1. Build

Requirements (versions used for the runs below are in brackets):
- JDK 21, because the poms set `maven.compiler.release` to 21 [OpenJDK 21.0.12];
- Maven [3.6.3];
- Python 3 [3.10.12];
- about 25 GB of free disk for Exp. 1: 9.3 GB of dataset files, plus 13 GB for the loaded row and column copies.

```bash
mvn clean install -DskipTests
```

If you build from a `git worktree`, add `-Dmaven.gitcommitid.skip=true`; otherwise `asterix-app` fails with "Could not get HEAD Ref".

The server is then at `asterixdb/asterix-server/target/asterix-server-*-binary-assembly/apache-asterixdb-*`. `cluster/start.sh` finds it there.

## 2. Tests

The schema-inference SQL++ suite (17 cases, run on a 2-NC test cluster) and the column-storage unit tests:

```bash
mvn test \
  -pl hyracks-fullstack/hyracks/hyracks-storage-am-lsm-btree-column,asterixdb/asterix-column,asterixdb/asterix-runtime,asterixdb/asterix-app \
  -Dtest=SqlppExecutionSchemaInference,TransformerTest,AssemblerTest,FlushSmallTest,FlushLargeTest,LoopControlStateTest \
  -Dsurefire.failIfNoSpecifiedTests=false
```

Each module in `-pl` must match at least one test name in `-Dtest`, because the build sets `failIfNoTests`; that is why the list names one test per module.

The suite's queries and expected results are in `asterixdb/asterix-app/src/test/resources/runtimets/{queries_sqlpp,results}/schema-inference/`. Test 18 checks that `SAMPLE_SCHEMA` sees the sample of both NCs.

## 3. Datasets

The data is **not** in this repository. The Yelp Dataset Terms of Use forbid distributing it (sections 4.A and 4.H), so every user downloads it under their own agreement. The scripts expect these six files in one directory:

| Dataset (paper) | File | Records | Source |
|---|---|---|---|
| Y_Checkin | `yelp_academic_dataset_checkin.json` | 131,930 | [Yelp Open Dataset](https://www.yelp.com/dataset/download) |
| Y_Business | `yelp_academic_dataset_business.json` | 150,346 | Yelp |
| Y_Tip | `yelp_academic_dataset_tip.json` | 908,915 | Yelp |
| Pharma | `roam_prescription_based_prediction_org.jsonl` | 239,930 | [Kaggle: roamresearch/prescriptionbasedprediction](https://www.kaggle.com/datasets/roamresearch/prescriptionbasedprediction) |
| Y_User | `yelp_academic_dataset_user.json` | 1,987,897 | Yelp |
| Y_Review | `yelp_academic_dataset_review.json` | 6,990,280 | Yelp |

```bash
# Yelp: accept the terms on yelp.com, download the JSON archive, and place yelp_dataset.tar in $DATA.
# Pharma: needs the Kaggle CLI (pip install kaggle) and an API token in ~/.kaggle/kaggle.json.
ieee-bigdata-2026/datasets/download.sh $DATA          # extracts Yelp, downloads Pharma, then checks
ieee-bigdata-2026/datasets/check_datasets.py $DATA    # record counts + sha256 against our copies
```

- `download.sh --yelp-kaggle` takes Yelp from Kaggle (`yelp-dataset/yelp-dataset`) instead.
- `check_datasets.py` compares record counts with the table above, and checksums with `datasets/SHA256SUMS`, taken from the files used for the paper's runs.
- A count mismatch is an error. A checksum mismatch is only a warning, but it means a different release, so the results may differ.
- The paper's Yelp files are the January 2022 release (`yelp_dataset.tar`).
- *Unverified:* whether today's Kaggle copies of Yelp and Pharma are byte-identical to ours. The checksum check will tell you.

## 4. Run the experiments

```bash
python3 -m venv venv && venv/bin/pip install -r ieee-bigdata-2026/scripts/requirements.txt
export PYTHON=$PWD/venv/bin/python

# Exp. 1: 1 NC, 1 data partition, 20 GB NC heap (change with: -- --heap 40g)
ieee-bigdata-2026/run_all.sh exp1 --data-dir $DATA --work /path/to/exp1-work

# Exp. 4: 2 NCs x 8 partitions, 3 GB heap; 11 runs per call, the first dropped
ieee-bigdata-2026/run_all.sh exp4 --data-dir $DATA --work /path/to/exp4-work [--drop-caches]
```

Each run:

1. checks the data;
2. starts a fresh cluster in `--work`;
3. loads every dataset twice: row format, plus a `<name>_column` copy in column format for `CURRENT_SCHEMA`;
4. flushes and `ANALYZE`s;
5. runs the experiment;
6. stops the cluster.

Results go to `ieee-bigdata-2026/results/<exp>-<timestamp>/`, which git ignores. Each run needs a new `--work` directory; the data stays there after the run.

- **Exp. 4 on two machines** (as in the paper): add `--host <this machine> -- --nc2-host <other machine>`. Before that, on the other machine, run `bin/asterixncservice` from the same build. The dataset files must be on the first machine, because `load.py --nc-host` reads them through `localfs`.
- **`--drop-caches`** clears the Linux page cache before every run, as the paper did. It needs passwordless `sudo` and clears only the machine running the script.

The scripts also run on their own against any running instance; use `--help` on each:

| Script | Does |
|---|---|
| `cluster/start.sh`, `cluster/stop.sh` | start/stop a 1- or 2-NC cluster; stop only kills the processes start launched |
| `scripts/load.py` | create `recallverse` and load the 6 datasets (row and column) |
| `scripts/exp1_recall.py` | infer with each function, validate every record with `jsonschema`, write `recall.md` and `report.json` |
| `scripts/exp4_timing.py` | time each call, write `exp4_runs.csv` and `exp4_summary.csv` (mean ± SD of runs 2..N) |

## 5. Expected results

### Exp. 1 (recall = records that validate / all records)

Measured with this branch on one Intel NUC (1 NC, 1 partition):

| Dataset | COLLECTION | CURRENT | SAMPLE | QUERY |
|---|---|---|---|---|
| Y_Checkin | 1.0 | 1.0 | 1.0 | 1.0 |
| Y_Business | 1.0 | 1.0 | 1.0 or 0.999315 | 1.0 |
| Y_Tip | 1.0 | 1.0 | 1.0 | 1.0 |
| Pharma | 1.0 | 1.0 | 1.0 | 1.0 |
| Y_User | 1.0 | 1.0 | 1.0 | 1.0 |
| Y_Review | 1.0 | 1.0 | 1.0 | 1.0 |

- **Y_Business SAMPLE:** 103 of the 150,346 records have `"categories": null`. The default `ANALYZE` sample is 1,063 records and is random, so whether any null is sampled changes between runs. When none is, recall is 0.999315, the paper's 0.9993.
- *Estimated, not measured:* that happens in about half of runs, since (1 − 103/150346)^1063 ≈ 0.48. `ANALYZE DATASET business WITH {"sample": "high"}` lowers it to about 1e-5.
- **COLLECTION_SCHEMA** is reported for completeness only. The declared type holds only the key, so its schema accepts every record; the paper excludes it from Exp. 1 for this reason.

### Exp. 4 (seconds, AsterixDB bars of the paper's figure)

These are the paper's values: 2 NCs × 8 partitions, 3 GB heap, Intel NUC i7-1165G7, 64 GB RAM, 2.5 Gbps network.

| Dataset | COLLECTION | CURRENT | SAMPLE | QUERY |
|---|---|---|---|---|
| Y_Checkin | 0.01 | 0.03 | 0.02 | 0.08 |
| Y_Business | 0.02 | 0.03 | 0.02 | 0.14 |
| Y_Tip | 0.02 | 0.04 | 0.02 | 0.16 |
| Pharma | 0.01 | 0.22 | 0.06 | 0.22 |
| Y_User | 0.02 | 0.03 | 0.02 | 0.85 |
| Y_Review | 0.02 | 0.04 | 0.02 | 1.42 |

Absolute times depend on the hardware; compare the shape. The metadata-based functions (COLLECTION, CURRENT, SAMPLE) stay well under a second, while QUERY grows with dataset size.

- *Not checked against this branch:* the numbers above came from the code at submission time. `SAMPLE_SCHEMA` on this branch adds one message round trip to every NC.
- *Unverified:* whether the paper's figure plots AsterixDB's `executionTime` or `elapsedTime`; `exp4_timing.py` records both.

## Limits

- **GitHub dataset** (51 GB, [Kaggle: johntukey/github-dataset](https://www.kaggle.com/datasets/johntukey/github-dataset)): not scripted. Add it to `DATASETS` in `scripts/common.py` to include it.
- **Spark baselines** of Exp. 4 are other authors' code and are not packaged here:
  - Baazizi et al. (EDBT 2017);
  - Spoth et al. (2021);
  - JSONoid / Mior's "Min" and "Simple" modes (2023).
- **Exp. 2/3** need the 220 GB Twitter dataset, which cannot be redistributed.
- **Memory:** the paper held 55 GB of each node's 64 GB in a separate process during runs. The scripts don't do that.
