# Football recruitment

DS8003 group project for reproducible football-player data preparation and recruitment analysis.

The data pipeline is working: **18,773 source rows and 74 columns become 18,740 cleaned rows and 97 columns**, stored in `football.recruitment.players` as an Iceberg table on HDFS. The import checks every record against the local cleaned release. Spark, HDFS, Iceberg and GraphFrames have also passed a small graph integration check.

The integration check uses a synthetic graph to verify the libraries and storage. A separate [verified reproduction of Eve's recruitment analysis](reproduction/eve/README.md) now includes the full cleaning, clustering, valuation, age, and replacement-graph workflow. Its additional analysis filters leave 16,557 outfield players; it preserves the existing 18,740-player group table.

The submitted analysis now uses one reproducible **728-player fresh-fit baseline**. The [professor reproduction guide](reproduction/eve/SUBMISSION.md) gives the commands and exact expected results. Both independent refitting and published-model reproduction must match 36 full result tables and the same flagged player IDs. Eve's original 726-player list is an explicitly labeled historical comparison.

The revised [20-page report and supporting figures](reports/final/README.md) use the submission baseline throughout, including its cluster labels, league comparisons and prospect examples. The [submission release](https://github.com/lyonsjx/football-recruitment/releases/tag/ds8003-submission-v2) includes fitted models, complete runs, the report and instructions for downloading the public raw input. Exact currency parsing and consistent full-precision threshold checks remain in place. Tardu Akinci and Gadmar Belamide are responsible for the joint presentation.

For an independent marking rehearsal, follow [MARKING.md](MARKING.md). The standalone checker refits and scores models, checks full result tables and report metrics, and regenerates the figures and Word report.

## Technology roles

| Technology | Version | Role in this project |
| --- | --- | --- |
| HDFS | Hadoop 3.4.3 | Stores Iceberg data and metadata in persistent Docker volumes |
| Iceberg | 1.11.0 | Manages the player table, its schema and snapshots |
| Spark | 3.5.9, Scala 2.12, Java 17 | Profiles, cleans, imports and queries data |
| GraphFrames | 0.12.2, Python and JVM components | Provides graph motifs, connected components and PageRank |

This is a local development stack with one DataNode and Spark running as `local[2]`. Each teammate creates their own tables and Docker volumes. Cloning the repository shares code, instructions and reports; it does not connect laptops to a shared live database.

## Prerequisites

- Git for cloning, or the complete submission ZIP linked above.
- Docker running Linux containers, with Docker Compose available.
- A Bash-capable terminal: macOS, Linux or Windows through WSL2.
- Internet access for the dataset download and initial image/dependency builds.

Python and Java run inside the containers. The Hadoop image is configured as `linux/amd64`; Docker on an ARM Mac must support running that image through emulation. The setup has been exercised on an Apple Silicon Mac.

Check Docker before starting:

```bash
docker info
docker compose version
```

## First setup

Run these sections in order. All commands below run from the repository root. Stop and resolve any command failure before continuing.

### Clone the repository

```bash
git clone --branch codex/eve-reproduction-fixes https://github.com/lyonsjx/football-recruitment.git
cd football-recruitment
mkdir -p data/raw data/processed data/quarantine
```

### Obtain the source data

Follow [the dataset source and download instructions](data/README.md). Place the unchanged CSV at `data/raw/new-players-data-full.csv`.

On macOS, verify its SHA-256:

```bash
shasum -a 256 data/raw/new-players-data-full.csv
```

On Linux, `sha256sum data/raw/new-players-data-full.csv` is an equivalent check. The result must be:

```text
576bf5dd7a178ae285f2ee6167a1fe2cebf58a36312e07c08d6cd63a812874b7
```

The pipeline is tied to this reviewed source snapshot. If the hash differs, resolve the source version with the group before changing the expected checksum.

### Build both runtime images

Build the base image first; the second image extends it with Iceberg and the GraphFrames JVM libraries.

```bash
docker build -t football-recruitment-spark:3.5.9 infra
bash infra/stack.sh config --quiet
bash infra/stack.sh build spark
```

The dependency versions are pinned in the Dockerfiles. The additional JVM downloads are checked against SHA-256 values during the second build. Keep the image names exactly as shown.

### Profile and clean the CSV

```bash
bash infra/run_profile.sh > reports/data_profile.txt
bash infra/run_clean.sh --write > reports/cleaning_validation.txt
cat reports/cleaning_validation.txt
```

Expected results are 33 exact duplicate copies removed, 18,740 cleaned rows, 97 columns, zero failed validation checks and zero duplicate player/snapshot keys. The saved Parquet schema, count and records must match the cleaned table.

The local release is written under `data/processed/players_v1/`, containing `players.parquet/`, `schema.json` and `manifest.json`. The manifest records checksums, cleaning-code identity, versions and validation results. A repeated cleaning run verifies and reuses the existing release.

### Start project HDFS

```bash
bash infra/stack.sh up -d --wait --wait-timeout 180 namenode datanode
bash infra/stack.sh exec -T namenode hdfs dfsadmin -report
```

Expect `Live datanodes (1)` and no missing or corrupt blocks. The `hdfs-volume-init` service exits successfully after preparing the volume permissions. The NameNode and DataNode remain running.

The [NameNode web interface](http://localhost:19870/) is available on this computer. Use `infra/stack.sh` for project lifecycle commands; it fixes the Compose project name to `football-recruitment` and keeps its containers, network and volumes separate from the assignment stacks.

### Check all four technologies

```bash
bash infra/stack.sh run --rm --no-deps spark /workspace/src/check_stack.py
```

The check creates or verifies two small Iceberg tables in `football.setup_checks`. It reads them from HDFS and checks a four-vertex graph with three edges. Expect three motif matches, two connected components, four PageRank vertices and:

```text
PASS: Spark + HDFS + Iceberg + GraphFrames work together.
```

### Import the cleaned players

```bash
bash infra/stack.sh run --rm --no-deps spark /workspace/src/load_players.py \
  > reports/iceberg_validation.txt
cat reports/iceberg_validation.txt
```

The loader verifies the raw CSV, cleaning code, release files, schema and keys. It creates `football.recruitment.players` once, partitioned by `snapshot_date`, then compares every saved value with the local release. The table contains 18,740 rows and 97 columns.

```text
PASS: cleaned players are verified in Iceberg on HDFS.
```

Both the table's metadata and data live under:

```text
hdfs://namenode:8020/football/warehouse/recruitment/players
```

A repeated import verifies the existing table without appending or replacing records. A table with conflicting provenance is left unchanged and the import fails.

The report records the local Iceberg snapshot ID and storage paths. Snapshot IDs, generated file names, manifest timestamps and image IDs may differ between teammates. Compare the source checksum, logical schema, row counts and validation results. Committed reports record earlier successful runs.

## Working with the group

Keep raw CSV files, processed Parquet data, warehouse contents, downloaded JARs and credentials outside Git. The ignore rules already cover these paths. See [dataset sharing terms](data/README.md#sharing) before distributing player data.

Use branches and pull requests for changes to the shared code. Before reviewing a change, run the checks relevant to it and inspect the files staged for commit. Coordinate changes to cleaning rules and dataset versions because existing releases and tables record their provenance.

For analysis, load `football.recruitment.players` through Spark using the project configuration. After creating an analysis script in `src/`, run it through the same Spark service used for the checks. Host files are visible under `/workspace`; local inputs in this service need an explicit `file:///workspace/...` URI because its default filesystem is HDFS.

The Spark service mounts the repository read-only. Write dataset outputs to HDFS and capture aggregate text reports through terminal redirection, as in the import command above.

The primary key is `(player_id, snapshot_date)`. Read the [cleaning rules and data limitations](data/README.md#cleaning-rules) before choosing recruitment features or graph edges.

## Stop and resume

Stop the project when finished:

```bash
bash infra/stack.sh stop
```

Resume its storage before running another Spark job:

```bash
bash infra/stack.sh up -d --wait --wait-timeout 180 namenode datanode
```

The named volumes retain HDFS data across container stops and recreation. Removing those volumes deletes the stored tables. Use the project's wrapper rather than lifecycle commands from an assignment directory.

## Troubleshooting

| Symptom | Next step |
| --- | --- |
| Missing `football-recruitment-spark:3.5.9` image | Run the base-image build before building or running the derived image |
| Missing `football-recruitment-lakehouse:3.5.9` image | Run `bash infra/stack.sh build spark` after the base build |
| HDFS connection fails | Check `bash infra/stack.sh ps --all` and start the NameNode and DataNode |
| A storage service stays unhealthy | Inspect `bash infra/stack.sh logs --tail 80 namenode datanode` |
| Source checksum differs | Check the download version; retain the reviewed checksum until the group reviews the new source |
| Cleaning code changed since export | Create a new named release after validating the change, then load it into a new table name |
| Existing table provenance differs | Review which release/table is intended; the loader preserves the existing table |

For an agreed change to cleaning rules on the same reviewed source, the cleaner supports `--release players_v2` and the loader supports `--release players_v2 --table players_v2`. These create separate artifacts; they do not replace the current release or table.

## Repository layout

| Location | Contents |
| --- | --- |
| `infra/` | Image definitions, Compose configuration and launch scripts |
| `config/` | Spark settings and Iceberg catalog configuration |
| `src/` | Profiling, cleaning, stack checks and player import code |
| `data/README.md` | Source instructions, cleaning rules and data limitations |
| `reports/` | Aggregate profiling and validation results |
| `reproduction/eve/` | Corrected Eve reproduction, methodology, aggregate evidence, and complete release-package links |
| `docs/`, `notebooks/`, `tests/`, `src/findings/` | Places for subsequent project documentation, exploration, tests and analysis |

## Technical references

- [Iceberg writes from Spark](https://iceberg.apache.org/docs/1.11.0/spark-writes/)
- [Iceberg queries and snapshots](https://iceberg.apache.org/docs/1.11.0/spark-queries/)
- [GraphFrames installation](https://graphframes.io/02-quick-start/01-installation.html)
- [Docker Compose project names](https://docs.docker.com/compose/how-tos/project-name/)
