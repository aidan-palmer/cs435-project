# Fresh checkout and context study reproduction

The original aligned study is frozen in `configs/final-study-v1.json`. The follow-up recipe in `configs/context-reproduction-v2.json` adds an LSTM with static housing and known target calendar context. It keeps the same 573 profiles, chronological splits, common test targets, budgets and physical assumptions. Do not pool the original run and a deterministic rerun as independent statistical repetitions.

## Inputs and fresh environment

The supplied `frozen-inputs.tar` contains 578 files: 573 interval-source Parquet files, Colorado baseline metadata and four key-free PVWatts cache responses. The archive and each member have SHA256 checksums. It contains no prepared features/sequences, trained models or saved predictions. The importer records acquisition in `reproduction-artifacts/input_acquisition.json` and rejects mismatches. An identical cache already checked into the source can be reused after hash verification.

This acquisition reproduces the frozen local source snapshot; it does not claim a new independent download from OEDI/PVWatts. Original source URLs, releases, units, transformations and clocks are recorded in `DATA.md`. Share the input archive and checksum separately from Git.

Use the README commands to create a new Python 3.12 environment with Java 17 and install both the forecasting lock and reporting requirements. Preserve pip's installation report and `pip check` output when demonstrating a new installation. The tested local environment uses TensorFlow 2.19, NumPy 2.1.3, PyArrow 17 and PySpark 4.0.1. Reporting requirements deliberately do not override forecasting's NumPy/pandas pins.

## Executed stages

`scripts/reproduce_final_study.py` has explicit `prepare`, `train`, `evaluate`, `scaling`, `verify`, `dashboard` and `report` stages. Its default runs all of them. Model fits use two concurrent lanes, RF and TensorFlow; the repeated scaling protocol begins only after model training has finished. Use `--serial-training` when concurrency is unsuitable.

1. Import and verify the source-input bundle.
2. Rebuild aligned UTC demand/temperature from intervals, independently prepare source-wall-clock hourly demand, rebuild PV from the cache, join solar/demand, and recompute grid imports.
3. Audit exact common building/hour keys and demand values, then regenerate the 168-hour/24-target sequence partitions.
4. Fit RF demand, RF temperature, RF housing, LSTM demand, LSTM temperature and LSTM context variants afresh. No trained weights or prepared inputs are imported.
5. Evaluate matched predictions, pre-decision and retrospective placement, six budgets and eight assumption cases. Six fitted variants plus two seasonal baselines yield 816 cases, including the frozen actual-history planning reference.
6. Repeat the fixed short local size-scaling measurements, three times at each of four nested sizes for RF and LSTM.
7. Reload every fitted model and reproduce saved test predictions; independently recalculate errors and audit allocation/scaling invariants.
8. Build the Results dashboard and portable Word/PDF reports from the verified same-run CSV artifacts.

`execution.json` retains stage commands, per-stage source hashes, elapsed times, return codes, failed attempts and validated retained-artifact events. `--resume` skips only completed artifacts with actual Parquet parts. Earlier repository revisions committed some Spark success/CRC markers without their ignored data. The runner archives such marker-only directories under the run's `checkout-placeholders/` instead of deleting or mistaking them for datasets.

Saved-model replay, full-data tests, clean-source tests, fresh dependency installation and fresh model training are different checks. Only after all required stages are present does the runner write `reproduction_status.json` as locally complete. The local runner does not itself execute YARN. Its historical status records keep that separate field; the later verified class case is recorded independently in `results/cluster/class-yarn-v1/verification.json`, with successful preprocessing and twelve RF measurements on two observed task-worker hosts.

During implementation, a fresh clone may receive an explicit source overlay before the fixes are committed. Such a run records its base revision and overlay manifest and is not called an unmodified published-source reproduction. Commit and publish the final code before the class SSH clone/re-run. Per-stage snapshots identify any orchestration/reporting changes made between stages.

## LSTM context inputs

`--context-metadata` and `--use-temperature` enable a functional Keras model with three inputs: 168-hour demand/temperature history, static housing, and the next 24 UTC calendar encodings. Floor area is standardized and heating fuel one-hot encoded using training-building IDs only, with an unseen-fuel slot. All annual consumption/outcome metadata fields are excluded. Target calendar uses sine/cosine of hour, weekday and within-year phase, all known at forecast issue.

The LSTM history state, housing vector and flattened target calendar are concatenated before Dense(64, ReLU) and Dense(24). Training keeps seed 42, learning rate 0.001, dropout 0.2, batch size 128, at most 30 epochs and validation early stopping with patience five and best weights restored. Existing history-only models and their original labels remain supported.

`normalization.json` retains the static encoding and lookup; `predict_lstm.py` recognizes context models and exports matched forecasts without retraining. Tests check train-only static encoding and that changing future demand cannot change context inputs. The first full context run scored MAE 0.461231 and RMSE 0.981844 kWh and replayed all 742,608 predictions exactly. This variant is reported even though it did not improve the temperature LSTM; completing the feature commitment is not evidence of better accuracy.

## SSH HDFS and YARN execution

The class preprocessing and RF benchmark have now succeeded and their transferred evidence has passed independent source/repeat/worker verification. For another run, follow `CLUSTER_RUN.md` once the source is cloned on the class SSH host. Import the same archive, upload intervals to HDFS and submit the provided preprocessing and fixed RF case through the actual class YARN environment. Keep application IDs, scheduler logs, actual worker hosts/resources, source hash and repeat measurements. The current Arrow-based TensorFlow trainer reads local/shared filesystem Parquet; copy any HDFS sequence output to an allocated compute environment before training it.

Do not copy the macOS virtual environment to Linux or mix its pinned Spark jars silently with a different class distribution. A multi-host YARN case must be executed and inspected before closing the proposal's cluster requirement. A single-machine YARN exercise is labeled as such. The packaging scripts and instructions alone are not an executed cluster result.

## Reports and evidence bundle

`reporting/build_report.py` produces the Word document, PDF, eight scientific figures, supporting CSV tables and a report manifest from a verified study root. It uses repository-relative data and a supplied output path; no personal absolute project path is required. Its reporting dependencies are tracked in `reporting/requirements.txt`.

Retain the input archive/checksum, dependency-install reports, source revision/overlay and per-stage records, prepared-data hashes, fitted models/normalizers/histories, validation/test forecasts, verification, all allocation/scaling outputs, dashboard and report. The class import packet includes the source zip and HDFS/YARN commands. Large inputs and evidence are kept out of source control and shared separately.
