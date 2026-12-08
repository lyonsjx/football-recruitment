# DS8003 final submission report

The final submission is **20 pages**, with **eight embedded figures, six explained code excerpts and five footnotes**. Its analysis uses **728 flagged players** throughout. These Word and PDF files are byte-for-byte copies of the reviewed submission.

- [Final PDF](DS8003_Football_Recruitment_Report.pdf)
- [Editable Word report](DS8003_Football_Recruitment_Report.docx)
- [Report text](report.md)
- [Current analysis gallery](figure_gallery.html) — 23 figures; open locally after downloading.
- [Supporting notes](supporting_notes.html) — two historical comparison figures, separate from the report.
- [Reproduction instructions](REPRODUCE.md)
- [74-column data dictionary](column_dictionary.csv)
- [Analysis metrics](analysis_summary.json)
- [Saved-result validation](report_validation.json), [document checks](quality_check.json), and [visual review](visual_review.json)

All 25 figures are supplied as PNG, PDF and SVG. The DOCX specifies Calibri 12 pt and 1.5 spacing; the reviewed PDF uses Carlito substitution. Exporting in another environment can change pagination, so check the 20-page limit if exporting a new PDF.

The report uses the completed `james_20261201_184655` run: 18,773 raw rows, 33 duplicate copies removed, 16,557 cleaned outfield players, 16,229 eligible players, 728 flagged players, 8,730 graph players and 174,600 directed edges. All 36 complete analysis tables and the exact 728 flagged IDs match the unchanged submission baseline. Saved models reproduce all 16,557 assignments with zero mismatches. Evidence for this run is under `evidence/james_20261201_184655/`; older evidence folders are retained as historical records.

Spark 3.5.9, HDFS 3.4.3, Iceberg 1.11.0 and GraphFrames 0.12.2 performed the analysis in the local two-thread course stack. Figures were rendered locally from exported Spark results. This report update did not rerun or alter the analysis.

The [current submission release](https://github.com/lyonsjx/football-recruitment/releases/tag/ds8003-submission-v2) contains the complete code, models, saved runs, report and figures in `football-submission-v2.zip`. For just the report and supporting artifacts, download `football-submission-report-v2.zip`. The public source CSV is downloaded separately using [data/README.md](../../data/README.md). ZIP checksums are provided with the release; `file_manifest.json` verifies the contents of this report folder.

Members: Eve Widdifield, James Lyons, Tardu Akinci and Gadmar Belamide. Tardu and Gadmar are responsible for joint presentation preparation and delivery. Their presentation is a separate deliverable.
