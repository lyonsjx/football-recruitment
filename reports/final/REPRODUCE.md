# Reproduce the final submission

Download and extract the complete [submission v2 ZIP](https://github.com/lyonsjx/football-recruitment/releases/download/ds8003-submission-v2/football-submission-v2.zip) into a new directory. Git contains the code and report; the full ZIP also includes fitted models and complete saved runs.

- **Run individual stages and rebuild the report:** [reporting guide](../../reproduction/eve/reporting/README.md).
- **Expected results and fresh model fitting / saved-model execution:** [submission guide](../../reproduction/eve/SUBMISSION.md).
- **Optional automated full reproduction:** [marking guide](../../MARKING.md).
- **Dataset download and checksum:** [data guide](../../data/README.md).

The reviewed report uses saved run `james_20261201_184655`, validated against the unchanged `ds8003-submission-v1` numerical baseline. The release version is v2 because the report, reporting code and documentation were revised; the expected analytical results remain 728 flagged players. No count or threshold was adjusted for this update.

To rebuild only the figures and Word report from the bundled saved results, set `EVE_RUN_ID=james_20261201_184655` and follow the Figures and Word report sections of the reporting guide. This requires the reporting Python dependencies but does not require Spark or Docker. Keep the submitted PDF unchanged unless intentionally exporting and reviewing a replacement.
