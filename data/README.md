# Dataset

Source: [EA Sports FC 25 + Real Player Data (SoFIFA Merge)](https://www.kaggle.com/datasets/sametozturkk/ea-sports-fc-25-real-player-data-sofifa-merge).

The reviewed snapshot is **2025-07-17**. Cleaning and the import into `football.recruitment.players` have passed schema, row-count, key and full-record checks.

| Stage | Rows | Columns |
| --- | ---: | ---: |
| Original CSV | 18,773 | 74 |
| Cleaned local release `players_v1` | 18,740 | 97 |
| Iceberg table `football.recruitment.players` | 18,740 | 97 |

The cleaning step removes exactly 33 duplicate copies. All 74 source column names are retained, with numeric fields typed and 23 additional fields added for identity, dates, money, lists and quality flags.

## Source file and local setup

- Filename: `new-players-data-full.csv`.
- Original file size: **11,676,726 bytes**.
- Local location: `data/raw/new-players-data-full.csv`, relative to the repository root.
- Expected SHA-256:

```text
576bf5dd7a178ae285f2ee6167a1fe2cebf58a36312e07c08d6cd63a812874b7
```

1. Download the CSV from the source page under its applicable terms.
2. From the repository root, run `mkdir -p data/raw data/processed data/quarantine`. These ignored folders are not included when cloning.
3. Place the unchanged CSV in `data/raw/`.
4. Run `shasum -a 256 data/raw/new-players-data-full.csv` on macOS, or `sha256sum data/raw/new-players-data-full.csv` on Linux, and compare the result with the checksum above.
5. Follow the [project setup guide](../README.md#first-setup) to build the images, clean the data and import it into Iceberg.

If the checksum differs, check the source version with the group before proceeding. The same filename does not guarantee the same dataset. Keep the original CSV unchanged.

## Raw missingness

The original CSV has **157,687 missing cells across 19 columns**; 55 columns have no missing values. Counts and percentages below use all 18,773 raw rows, before deduplication.

| Fields | Missing per field | Percent |
| --- | ---: | ---: |
| Seven `country_*` fields | 18,014 | 95.96% |
| `specialities` | 17,862 | 95.15% |
| `play_styles` | 9,835 | 52.39% |
| `release_clause` | 1,610 | 8.58% |
| `club_joined` | 1,602 | 8.53% |
| Eight other club fields | 85 | 0.45% |

The eight club fields are `club_id`, `club_name`, `club_league_id`, `club_league_name`, `club_logo`, `club_position`, `club_kit_number` and `club_contract_valid_until`. The full per-column report is in [reports/data_profile.txt](../reports/data_profile.txt).

Optional missing fields are retained as null. Missing traits are not treated as confirmed absence of a trait. The `country_*` fields describe national-team metadata in this export and are incomplete; `country_name` is not a complete nationality field for recruitment filters.

## Cleaning rules

### Identity and duplicates

Remove only exact full-row duplicate copies. Names and `player_slug` are not unique identifiers.

`player_id` is a string derived from the two three-digit sections of the SoFIFA player image path. For example, `/players/231/866/25_120.png` gives `231866`. This derivation is validated for this source snapshot; a future source format needs review.

Use `(player_id, snapshot_date)` as the key. The cleaned snapshot has zero missing player IDs and zero duplicate keys. This uniqueness is checked by the pipeline; the table property documenting the key is not a database-enforced uniqueness constraint.

### Types and dates

Ratings, measurements and kit numbers are integers. Club and national-team identifiers remain strings; integral decimal notation such as `16.0` becomes `16`. Failed numeric conversions cause validation to fail.

`snapshot_date`, `birth_date` and `club_joined_date` are typed dates. Age is calculated at the snapshot date, not at execution time. Contract values retain their original precision: year-only values have `contract_end_year` and `contract_precision = 'year'`, without an invented end date. Full dates use `contract_end_date` and `contract_precision = 'day'`.

### Money

Use `value_eur`, `wage_eur` and `release_clause_eur` for numeric analysis. These are `DECIMAL(18,2)` amounts expanded from the source euro strings; the original strings are retained.

Zero values and wages remain zero and are flagged. They do not establish that a player is available for a free transfer. `has_positive_value` can identify rows eligible for comparisons requiring a positive price. The wage period has not been independently verified, so document that unit before calculating annual salary budgets.

### Positions and traits

`positions_list`, `specialities_list` and `play_styles_list` hold trimmed arrays while the original text fields remain available. Missing lists remain null. `best_position` remains a separate source attribute.

The single `LDM` position token is retained and flagged through `position_review_needed`; no position-group mapping has been imposed. `is_goalkeeper` identifies goalkeeper records for analyses that need a separate feature model.

## Verified cleaned baseline

| Check or retained condition | Result |
| --- | ---: |
| Failed validation checks | 0 |
| Duplicate player/snapshot keys | 0 |
| Age range at snapshot | 17–43 |
| Zero player values retained and flagged | 93 |
| Zero wages retained and flagged | 85 |
| Contract values before the snapshot flagged | 1,407 |
| Position labels requiring review | 1 |
| Goalkeepers | 2,101 |

The flagged rows remain in the cleaned dataset. Group clubs and leagues by their identifiers, especially `club_league_id`, rather than assuming names uniquely identify them.

## Local release and Iceberg storage

The ignored local folder `data/processed/players_v1/` contains:

- `players.parquet/`: the cleaned records, including typed and derived fields.
- `schema.json`: the complete 97-column schema.
- `manifest.json`: source and file checksums, cleaning-code hash, runtime information and validation results.

The loader imports this release into `football.recruitment.players`, partitioned by `snapshot_date`. Iceberg data and metadata are stored in the project's HDFS volumes under `hdfs://namenode:8020/football/warehouse/recruitment/players`.

The loader validates the release before writing and compares every saved field using the player/snapshot key. Repeated runs verify an existing matching table without adding rows or replacing data. A provenance mismatch stops the import and preserves the existing table.

See [reports/cleaning_validation.txt](../reports/cleaning_validation.txt) and [reports/iceberg_validation.txt](../reports/iceberg_validation.txt) for recorded runs. The Iceberg snapshot ID identifies the local table state from that run and can differ on another teammate's machine.

## Sharing

Keep raw and processed player data outside Git. Redistribution permission has not yet been verified; a private repository does not establish that permission.

Share source instructions, preparation code and aggregate validation reports through this repository. Each member can obtain the source directly under its terms and reproduce the table locally. Share a cleaned dataset only through an agreed destination after confirming that the terms permit it.

HDFS volumes stay on the machine running Docker. They are not uploaded by `git push`. Retain the unchanged source CSV and the committed pipeline so a local table can be rebuilt.
