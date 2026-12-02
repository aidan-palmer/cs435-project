# Forecasting Residential Electricity Demand to Guide Solar Investment

This project connects next-day household demand forecasting, hourly solar/grid-import simulation, modeled avoided CO2, and fixed-budget installation choices. The completed aligned study uses **573 simulated Larimer County profiles**, including **382 detached installation candidates**, as regional context for Fort Collins. These are simulated records, not real property recommendations.

## Current results and scope

The current aligned full-cohort comparison evaluates every method on **742,608 identical held-out building/hour targets** from 8 November through 31 December 2018 UTC. Six trained variants and two seasonal baselines use chronological training/validation/test partitions. Predicted benefits select installations; held-out simulated demand evaluates them.

| Method | MAE kWh | RMSE kWh |
|---|---:|---:|
| Previous day | 0.490481 | 1.089628 |
| Previous week | 0.526289 | 1.172454 |
| RF demand only | 0.419719 | 0.938238 |
| RF with temperature | 0.406690 | 0.900184 |
| RF with temperature and housing | **0.403447** | 0.893589 |
| LSTM demand only | 0.438829 | 0.915226 |
| LSTM with temperature | 0.426404 | **0.857991** |
| LSTM with temperature housing and calendar | 0.461231 | 0.981844 |

The current study includes **816 allocation cases** and **24 repeated local runtime measurements**. The context LSTM combines demand/temperature histories, static floor area/heating fuel, and future calendar values known at issue. Adding context did not improve this run. The original five-model aligned study retains its own 720-case snapshot.

A separate fresh-checkout run with an explicit source overlay and newly installed environment completed input import, preparation, all six model fits, evaluation, scaling, saved-model replay, dashboard and report rebuilding. Each model reproduced all 742,608 reference predictions exactly (maximum absolute difference 0 kWh), and all **82 tests passed**, with no skips. Source/input hashes and stage logs are retained. This is a same-platform fixed-seed reproduction; it is not an independent statistical replicate or an unmodified published-source run. The source overlay was committed and published as revision 4d85e9db95ced88be0f14ca28cc1119a90bdb3b6 before the class SSH run. See [the frozen original study](docs/FINAL_STUDY.md) and [the current reproduction protocol](configs/context-reproduction-v2.json).

Original aggregate logs with **728,856 targets**, stored under `results/random_forest/` and `results/lstm/`, are historical. Their preprocessing and exact paired keys were not independently recovered. Do not mix them with the new aligned prediction-level comparison. `scripts/summarize_forecasts.py` exports those historical logs only.

The primary research questions are whether RF/LSTM improve on seasonal forecasts, whether lower demand error improves portfolio benefit, and how cost, PV capacity and emissions assumptions affect outcomes. Single-seed differences are descriptive, with no statistical-significance claim. A simple frozen historical planning reference remains competitive with advanced models.

## Reproduce from a fresh checkout

Use **Python 3.12 and Java 17** for the tested local environment. Do not copy a macOS virtual environment to Linux. Class Spark/YARN jobs should use the cluster's supported Spark, Python and Java setup; see [the cluster instructions](docs/CLUSTER_RUN.md).

```bash
git clone https://github.com/aidan-palmer/cs435-project.git
cd cs435-project
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-forecasting.lock.txt -r reporting/requirements.txt
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PWD/.venv/bin/python"
```

Copy the separately supplied `frozen-inputs.tar` and `frozen-inputs.tar.sha256` into `reproduction-artifacts/`. This archive contains the 573 interval-source files, metadata and four PVWatts responses, with per-file hashes. It contains no prepared analysis data or models. Acquisition from this archive is recorded explicitly; it is not represented as a new public-source download. Original source links and transformation conventions are in [DATA.md](docs/DATA.md).

```bash
.venv/bin/python scripts/reproduction_bundle.py import reproduction-artifacts/frozen-inputs.tar \
  --sha256-file reproduction-artifacts/frozen-inputs.tar.sha256
.venv/bin/python scripts/reproduce_final_study.py --resume
```

The study runner executes **preparation -> six model variants -> evaluation -> repeated scaling -> saved-model verification -> dashboard -> report**. RF and LSTM train in separate lanes; `--serial-training` limits concurrency. Stage commands, source hashes, elapsed times and failures are retained in `outputs/final-study-v1/execution.json` and `logs/`. `--resume` requires real data files as well as completion markers; markers checked into earlier revisions without their Parquet data are archived safely. Choose a fresh checkout for a genuinely independent run.

Individual stages are available with `--stage prepare`, `train`, `evaluate`, `scaling`, `verify`, `dashboard`, or `report`. Never describe saved-model replay or unit tests as full retraining. Retain the input archive/hash, installation record, source revision plus any explicit source patch, execution log, fitted models, predictions, metrics, dashboard and report together. A reproduction using an uncommitted source overlay is labeled as such until those changes are published.

## View the application

After the dashboard stage completes:

```bash
.venv/bin/python scripts/serve_grid_dashboard.py data/processed/grid-import-2018 \
  --metadata data/raw/resstock/metadata.csv --port 8765 \
  --study-results data/processed/dashboard-results
```

Open `http://127.0.0.1:8765/results` for model comparison, hourly forecast curves, prospective/retrospective portfolios, saved sensitivities, measured runtimes and CSV downloads. `/` provides annual/hourly simulation views. Training does not run when a visitor changes a selection.

## Allocation assumptions

The original budgets are **$15,000 and $20,000**. At the historical research assumption of $10,800 per 4 kW system, each funds one whole installation. Additional budgets fund 2, 5, 10 or 20 systems: $21,600, $54,000, $108,000 and $216,000. **$54,000 is a five-home reference scenario**, not a budget specified by the proposal or an actual funding award.

The one-time installation decision freezes weekly planning profiles derived from 28 prior validation days at 8 November 00:00 UTC. These are pre-decision planning proxies, not direct multi-month forecasts or claims of earlier live deployment. Model-selection and construction delays are idealized away. Later daily test forecasts appear only in a separately labeled retrospective diagnostic.

Eight one-at-a-time scenarios vary installation cost, PV capacity and the constant regional emissions factor. PV cases rescale a fixed hourly shape at fixed cost; they are not physical inverter/clipping reruns. Exports receive zero credit. Each case uses the same candidates and 100 paired random seeds. Forecast errors, annual all-profile solar potential and shorter budget-portfolio benefits are distinct evidence.

## Data and implementation

- ResStock AMY 2018 Release 2 supplies interval demand, temperature and static housing metadata.
- PVWatts supplies representative 4 kW typical-year production averaged over four source locations.
- EPA eGRID supplies the documented constant regional emissions proxy; ACS provides separate county housing context.
- Solar-to-Grid, CAMPD, EIA-930 and Cambium were candidate sources, not all required inputs to the adopted implementation.
- `scripts/` contains executable processing, forecasting, allocation, verification and app code.
- `reporting/` contains the portable report builder; `configs/` freezes the study assumptions.
- `tests/` contains data-quality, feature-availability, allocation, API and HTML checks.
- Raw/prepared data and trained models are distributed separately from source control.

## Run on a teammate cluster

Each teammate uses their own Hadoop/YARN client configuration; NameNodes and ResourceManagers come from its XML files, and YARN chooses their registered workers. The application does not require the historical school hostnames. Copy `configs/cluster.example.json` to the Git-ignored `configs/cluster.local.json`, set your Python path, queue/resources and optional configuration directories, then pass `--cluster-config configs/cluster.local.json` to either submission stage. Existing `HADOOP_CONF_DIR`/`YARN_CONF_DIR` are inherited. `--dry-run` prints the command without submitting. See [the portable cluster workflow](docs/CLUSTER_RUN.md#use-your-own-namenode-resourcemanager-and-workers).

Each new run uses its own HDFS output path, application IDs, observed worker hosts and evidence directory. The importer discovers the run folder and reads application IDs from your scheduler records.The earlier supplied class run is summarized in `results/cluster/class-yarn-reported-summary.json`; the verified December 2 run is recorded in `results/cluster/class-yarn-v1/`. Hostnames in these records are observed YARN task-worker hosts, not NameNode or ResourceManager addresses.

## Proposal completion and cluster execution

The local final study completed on macOS with Python 3.12.4 and Java 17.0.21.1. The pipeline produced the evaluation, scaling results, verification output, dashboard, and PDF and Word reports. The full-data and clean-source checks passed; 82 tests passed. This verifies the documented local workflow on this machine.

The class YARN workflow was also run and its transferred evidence was validated. Preprocessing succeeded as application `application_1788909150121_0001`, producing 5,019,480 hourly rows across 573 profiles. The RF benchmark succeeded as `application_1788909150121_0002`, with three repeats for cohorts of 50, 150, 300, and 573 buildings. The measurements and verification records are in [`results/cluster/class-yarn-v1/`](results/cluster/class-yarn-v1/).

| Buildings | Processing median (s) | Training median (s) | Prediction median (s) |
|---:|---:|---:|---:|
| 50 | 1.122 | 2.657 | 0.245 |
| 150 | 1.725 | 3.956 | 0.289 |
| 300 | 2.682 | 5.761 | 0.316 |
| 573 | 4.007 | 8.576 | 0.392 |

The YARN run used Spark 4.1.1, Python 3.13.5, and Java 17.0.20. Its source revision was `4d85e9db95ced88be0f14ca28cc1119a90bdb3b6`; the evidence validator checked 41 packaged source files against that revision. The observed task-worker hostnames were `santa-fe` and `springfield`. These are worker hosts, not the NameNode or ResourceManager.

An earlier supplied school run is recorded separately in [`results/cluster/class-yarn-reported-summary.json`](results/cluster/class-yarn-reported-summary.json). Its hostnames and measurements are historical results; they are not the Dec 2 run above.

These runs do not provide a controlled local-versus-cluster speed comparison. The available scheduler evidence does not show a time-resolved resource-allocation trace, YARN log aggregation was disabled, and no HDFS content-checksum inventory was supplied. TensorFlow training remains local CPU work.

## Tests and definition of done

```bash
.venv/bin/python -m unittest discover -s tests
```

A complete submission requires the documented input acquisition/preparation, matched forecast metrics, held-out simulation/allocation, sensitivity, computation measurements, app/report rebuild and instructor-required cluster evidence to be reproducible from published source plus the supplied input/evidence bundle. Test counts, data-dependent skips, model replay, fresh environment installation and full training are recorded separately. Finish team review of figures/citations and practice the application presentation.

## Team

Reese Edens, Calvin Edlund, Kaleb Flowers, and Aidan Palmer.
