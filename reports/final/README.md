# DS8003 football recruitment report

The report is complete: 19 rendered pages, five findings, four course tools, code excerpts, work distribution, limitations, future work and references. Nine figures appear in the report; the gallery contains all 25.

- [Editable Word report](DS8003_Football_Recruitment_Report.docx)
- [PDF preview](DS8003_Football_Recruitment_Report.pdf)
- [Full figure gallery](figure_gallery.html) — open locally after downloading the ZIP; each figure is available as PNG, vector PDF and SVG.
- [Report text](report.md)
- [74-column data dictionary](column_dictionary.csv)
- [Analysis metrics](analysis_summary.json)
- [Validation and layout checks](quality_check.json)

The DOCX specifies **Calibri 12 pt and 1.5 spacing**, as required by the handout. The PDF preview uses Carlito because Calibri was not installed in the rendering environment. If the submission must be PDF in Calibri, export the Word file from a computer with Calibri and confirm it remains within 20 pages.

The analysis actually ran with Spark, HDFS, Iceberg and GraphFrames. Spark used the existing local two-thread development setup; figures were rendered locally from its exported results. Both the reference and fresh-training runs completed all ten stages, including the replacement graph. Their evidence is included in `evidence/`; full tables, saved models and logs are in the separate `football-report-run-evidence.zip` release asset.

Verified baseline: **18,773 raw rows; 33 duplicate copies; 16,557 cleaned players; 726 reference flags; 8,730 graph players and 174,600 edges**. All 15 original-output comparisons passed. The fresh fit produces 728 flags, with 571 shared with the reference; the report explicitly explains this methodological uncertainty. No result count was forced.

Members: Eve Widdifield, James Lyons, Tardu Akinci and Gadmar Belamide. Tardu and Gadmar's joint presentation preparation/delivery is marked **planned**. The presentation itself is a separate deliverable assigned to them.

Source and reporting builders are on the existing [GitHub pull request](https://github.com/lyonsjx/football-recruitment/pull/1). Download complete report and run packages from the private [release](https://github.com/lyonsjx/football-recruitment/releases/tag/eve-reproduction-2026-11-30). Original group code and its 18,740-player table are preserved.
