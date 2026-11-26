# Dataset

Source: [EA Sports FC 25 + Real Player Data (SoFIFA Merge)](https://www.kaggle.com/datasets/sametozturkk/ea-sports-fc-25-real-player-data-sofifa-merge)

- Filename: `new-players-data-full.csv`
- Snapshot date: **2025-07-17**
- Original size: **18,773 rows × 74 columns**
- File size: **11,676,726 bytes**
- Local location: `data/raw/new-players-data-full.csv`

Expected SHA-256:

`576bf5dd7a178ae285f2ee6167a1fe2cebf58a36312e07c08d6cd63a812874b7`

## Local setup

1. Download the CSV from the source page under its applicable terms.
2. From the repository root, run `mkdir -p data/raw data/processed data/quarantine`. These ignored folders are not included when cloning.
3. Place the unchanged CSV in `data/raw/`.
4. Run `shasum -a 256 data/raw/new-players-data-full.csv` and compare the result with the checksum above.

If the checksum differs, check the source version with the group before proceeding. The same filename does not guarantee the same dataset.

## Cleaning status

The original file contains 33 exact duplicate copies. Removing only those copies would leave 18,740 records.

Player names and `player_slug` are not unique identifiers. Cleaning rules and player IDs must be agreed before joining tables or building the replacement graph.

No cleaned release has been published yet.

## Sharing

Keep raw and processed player data outside Git. Redistribution permission has not yet been verified.

Share source instructions and preparation code through this repository. Each member can obtain the source directly under its terms. Share a cleaned dataset only through an agreed destination after confirming that the terms permit it.

Keep the original CSV unchanged so every analysis can be reproduced from the same input.
