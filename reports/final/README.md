# DS8003 submission report — reproducible 728-player baseline

This revised report supersedes the earlier report based primarily on Eve’s archived assignments. It has 19 rendered pages, five findings, four course tools, code excerpts, work distribution, limitations, future work and references. Nine figures appear in the report; the gallery contains all 25.

- [Editable Word report](DS8003_Football_Recruitment_Report.docx)
- [PDF preview](DS8003_Football_Recruitment_Report.pdf)
- [Professor reproduction guide](REPRODUCE.md)
- [Full figure gallery](figure_gallery.html) — open locally after downloading; each figure is PNG, vector PDF and SVG.
- [Report text](report.md)
- [74-column data dictionary](column_dictionary.csv)
- [Analysis metrics](analysis_summary.json)
- [Validation and layout checks](quality_check.json)

The DOCX specifies **Calibri 12 pt and 1.5 spacing**. The PDF preview substitutes Carlito because Calibri was unavailable. For a PDF in Calibri, export the Word file on a computer with Calibri and confirm it remains within 20 pages.

The analysis actually ran with Spark 3.5.9, HDFS 3.4.3, Iceberg 1.11.0 and GraphFrames 0.12.2. Spark used the existing local two-thread development setup. Figures were rendered locally from its exported results.

The primary baseline is **18,773 raw rows; 33 duplicate copies removed; 16,557 cleaned players; 16,229 eligible players; 728 flagged players; 8,730 graph players; 174,600 directed edges**. A new complete refit (`submission_train`) and a complete published-model run (`submission_replay`) each matched **all 36 complete result tables and the exact 728 flagged IDs**. A deliberately wrong player list with the same total failed the checker. No count or flag was forced.

Eve’s 726-player list is historical comparison only, sharing 571 players with the submission. Her missing fitted models prevent claiming recovery of that original fit. Historical audits are preserved under `evidence/report_reference/`; they do not define the current report baseline. See `evidence/submission_train/` and `evidence/submission_replay/` for the current validation.

The [private submission release](https://github.com/lyonsjx/football-recruitment/releases/tag/ds8003-marking-v1) contains `football-marking-check-v1.zip`: infrastructure, code, published models, complete runs, report and figures. Use a new directory when extracting. Place the separately supplied, checksum-verified raw CSV in `data/raw/`; the existing repository policy keeps this source data out of shared bundles. The runner defaults to refitting; `--mode reproduce` recalculates from raw data using published models. Both routes check exact outputs. Different hardware or rebuilt runtimes must pass those checks before being called reproductions.

Members: Eve Widdifield, James Lyons, Tardu Akinci and Gadmar Belamide. Tardu and Gadmar’s joint presentation preparation/delivery is marked **planned**. The presentation is their separate deliverable.

Changes are on the existing [GitHub pull request](https://github.com/lyonsjx/football-recruitment/pull/1). Original group source and its 18,740-player table are preserved.

For the complete standalone marking check, follow [MARKING.md](../../MARKING.md). It regenerates both analyses, the extra report statistics, all figures and the editable Word report without a Codex installation.
