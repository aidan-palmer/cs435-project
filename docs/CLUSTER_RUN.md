# Import and run on the class Spark and YARN cluster

The local study and class-cluster execution are separate evidence. The job below performs actual Spark preprocessing and a measured RF scaling case under YARN. It records the YARN application ID, Spark version, source revision, observed task-worker hostnames, partitions, counts and phase times. It refuses to label `local[...]` execution as a YARN result. TensorFlow training is not represented as distributed by this job.

## Use your own NameNode ResourceManager and workers

No school hostname, worker list, username, or application ID is required by the submission helper. Hadoop client configuration selects your NameNode (or HA nameservice) through `core-site.xml`/`hdfs-site.xml`; `yarn-site.xml` selects your ResourceManager. YARN schedules the job on your registered workers. Do not replace worker names in the benchmark source. The recorded hostnames are observed YARN task-worker hosts; they are not NameNode or ResourceManager addresses.

On your own SSH submission host, use your working class environment. If Hadoop/YARN commands already reach your cluster, keep that setup. Otherwise point `HADOOP_CONF_DIR` and/or `YARN_CONF_DIR` at your own client XML directory before running **both** HDFS commands and this helper. For example, replace the path in:

```bash
export HADOOP_CONF_DIR="/path/to/your/hadoop-client-config"
export YARN_CONF_DIR="$HADOOP_CONF_DIR"
hdfs getconf -confKey fs.defaultFS
hdfs dfs -ls /
yarn node -list
```

These checks must display your filesystem and workers. The helper inherits those variables and passes them to Spark; it does not edit system configuration or start daemons. If using a Kerberos cluster, authenticate using that cluster's normal procedure first.

For reusable personal settings:

```bash
cp configs/cluster.example.json configs/cluster.local.json
```

Edit `cluster.local.json` with your own queue, resource sizes and Python executable. `null` configuration-directory values inherit your environment; a `null` Python value selects the interpreter running the helper. The personal profile is ignored by Git. Prefer absolute paths for configuration directories and Python, and verify that the selected Python is available at the same path on every worker. Use your cluster-supported Spark/Java/Python versions rather than copying the Mac environment.

If needed, set `filesystem` to your own `hdfs://namenode:port`, HA nameservice URI, or `viewfs://mount-table` authority. It overrides Spark's default filesystem and qualifies absolute input/output paths. Explicit HDFS/viewfs URIs retain their own authority. HDFS shell uploads must use the same filesystem (configure the client XML consistently or use full URIs); setting a profile alone does not configure separate `hdfs` commands. ResourceManager selection always comes from your YARN client configuration.

Both stages accept `--cluster-config configs/cluster.local.json`. Flags such as `--python`, `--queue`, `--executors`, `--executor-cores`, `--executor-memory`, `--driver-memory`, `--hadoop-conf-dir`, `--yarn-conf-dir` and `--filesystem` override profile values. Inspect the generated command without submitting or changing HDFS:

```bash
python3 scripts/submit_yarn.py hourly \
  --cluster-config configs/cluster.local.json \
  --input "$SOLAR_HDFS_RUN/intervals" \
  --output "$SOLAR_HDFS_RUN/aligned-hourly" \
  --bundle reproduction-artifacts/yarn-source --dry-run
```

Define `SOLAR_HDFS_RUN` and build the bundle as shown below first. A dry run checks local settings and paths; it does not verify remote connectivity, installed worker Python, permissions or scheduling. Remove `--dry-run` to submit.

## Current execution status

The previously supplied class logs documented an earlier run: preprocessing `application_1790359980575_0002` and RF benchmarking `application_1790359980575_0003`, with 12 measurements and observed task hosts `montgomery` and `phoenix`. Its summary remains at `results/cluster/class-yarn-reported-summary.json`.

The local end-to-end study, dashboard, and report completed on macOS with Python 3.12.4 and Java 17.0.21.1. A fresh YARN run completed on 2026-12-02: preprocessing succeeded as `application_1788909150121_0001`, producing 5,019,480 hourly rows across 573 profiles. RF benchmarking succeeded as `application_1788909150121_0002`, retaining 12 measurements from three repeats at 50, 150, 300, and 573 buildings. Task execution was observed on `santa-fe` and `springfield`. The run used source revision `4d85e9db95ced88be0f14ca28cc1119a90bdb3b6`, Spark 4.1.1, Python 3.13.5, and Java 17.0.20. The evidence validator verified 41 packaged source files against the committed revision. The current results are in `results/cluster/class-yarn-v1/`; the dashboard and report were rebuilt with them.

Observed hostnames do not establish physical topology, and the scheduler records do not provide a time-resolved resource-allocation trace. YARN log aggregation was disabled, and no HDFS content-checksum inventory was supplied. This is not a controlled local-versus-cluster speedup comparison; TensorFlow training remains local CPU work.

## Clone and import on the SSH host

After these source changes are committed and available in GitHub, log in using the class instructions, then:

```bash
git clone https://github.com/aidan-palmer/cs435-project.git
cd cs435-project
git rev-parse HEAD
spark-submit --version
hdfs dfs -ls /
yarn node -list
```

Use the class environment/module setup for Spark, Hadoop, Java and Python. Preserve its version output; do not install the macOS virtual environment or silently replace the cluster Spark with the local PySpark wheel. Spark 4 requires Java 17 while the Hadoop daemons may require a different Java version. Use the class-supported combination and [Spark's YARN instructions](https://spark.apache.org/docs/4.0.1/running-on-yarn.html). `HADOOP_CONF_DIR` or `YARN_CONF_DIR` must contain the class cluster client configuration.

The supplied preprocessing uses Spark 3.5+ APIs; the local reference is Spark 4.0.1. Check the class version before submission and adapt/test compatibility if it is older. Run any CPU TensorFlow training in an allocated compute environment under the class workflow; the RF submission helper does not schedule TensorFlow training.

Transfer the supplied `frozen-inputs.tar` and checksum to `reproduction-artifacts/` on that SSH host. The archive contains the interval-source snapshot, metadata and four cached PV responses, without models or prepared analysis data. Import using the available Python (the import helper uses only its standard library):

```bash
python3 scripts/reproduction_bundle.py import reproduction-artifacts/frozen-inputs.tar \
  --sha256-file reproduction-artifacts/frozen-inputs.tar.sha256
```

The importer verifies every file and safely reuses any identical PV cache already in the checkout. It refuses conflicting files. Record the import log and archive hash. For a complete local/node CPU rerun including TensorFlow and report building, create a new Linux Python 3.12 environment from the lock files and use the README workflow. Do not copy compiled macOS dependencies to the SSH host.

## Upload intervals and submit preprocessing

Use a new run name each time; the example uses your HDFS home directory and the configured default filesystem. It does not assume a NameNode address.

```bash
export SOLAR_HDFS_RUN="/user/$USER/solaropt-$(date +%Y%m%d-%H%M%S)"
hdfs dfs -mkdir -p "$SOLAR_HDFS_RUN/intervals"
hdfs dfs -put data/raw/resstock/intervals/*.parquet "$SOLAR_HDFS_RUN/intervals/"
python3 scripts/package_yarn_job.py --output reproduction-artifacts/yarn-source
python3 scripts/submit_yarn.py hourly \
  --cluster-config configs/cluster.local.json \
  --input "$SOLAR_HDFS_RUN/intervals" \
  --output "$SOLAR_HDFS_RUN/aligned-hourly" \
  --bundle reproduction-artifacts/yarn-source
```

Set the class queue with `--queue` if it differs from `default`. Python must have the same minor version on driver and workers when Python tasks execute. The preprocessing result should contain 5,019,480 UTC building-hours across 573 profiles. A source bundle hash and per-file code manifest accompany the submission. The runtime JSON is written next to the aligned data in HDFS.

The submission helper explicitly sets the driver and executor Python, defaulting to the interpreter running the helper. Override with `--python /absolute/path/to/python3` when needed. Verify that executable exists on **every** worker before submitting; the login host's `python3 --version` does not establish the YARN container's default version. Spark 4.1.1 requires Python 3.10+. A first class attempt (`application_1790359980575_0001`) failed while importing PySpark with `TypeError: unsupported operand type(s) for |: 'type' and 'type'`, consistent with an older container interpreter. Its failure is not a completed preprocessing measurement. Retain the failed logs and the interpreter correction alongside the successful rerun. See [Spark Python configuration](https://spark.apache.org/docs/4.1.1/configuration.html).

## Run and retain the measured YARN case

```bash
python3 scripts/submit_yarn.py benchmark \
  --cluster-config configs/cluster.local.json \
  --input "$SOLAR_HDFS_RUN/aligned-hourly" \
  --output "$SOLAR_HDFS_RUN/rf-scaling" \
  --bundle reproduction-artifacts/yarn-source
```

The fixed protocol uses RF with historical temperature, 50 trees/depth 8, July training and seven validation/test days, nested 50/150/300/573-building cohorts, three repeats, and a ten-building warm-up excluded from measurements. It retains 12 measurements and a fitted 573-building model. This is comparable in protocol to the RF lane of the local short benchmark, not to full accuracy tuning. Different Spark versions/resources prevent treating a raw wall-clock ratio as a controlled speedup claim without further matching.

The default requires task rows on at least two distinct worker hostnames. YARN can place two executors on the same worker; if that happens, retain the `insufficient-worker-hosts` result and request resources/placement that span workers under the class rules. More executors alone do not prove more machines. For an intentionally single-machine YARN exercise, explicitly pass `--minimum-worker-hosts 1` and describe its topology; that does not demonstrate the class multi-worker commitment.

Copy the application ID printed by `spark-submit`, then retain its scheduler status and logs with `yarn application -status` and `yarn logs -applicationId` using that ID. Download the HDFS evidence to the repository:

```bash
mkdir -p reproduction-artifacts/class-cluster
hdfs dfs -get "$SOLAR_HDFS_RUN/rf-scaling" reproduction-artifacts/class-cluster/
hdfs dfs -get "$SOLAR_HDFS_RUN/aligned-hourly-runtime.json" reproduction-artifacts/class-cluster/hourly-success-runtime.json
cp reproduction-artifacts/yarn-source/source_manifest.json reproduction-artifacts/class-cluster/
yarn node -list > reproduction-artifacts/class-cluster/yarn-nodes.txt
spark-submit --version > reproduction-artifacts/class-cluster/spark-version.txt 2>&1
```

Save each successful application status as `hourly-success-status.txt` or `rf-success-status.txt` inside `reproduction-artifacts/class-cluster/`, using **your own application IDs** from submission output. Keep `evidence.json`, raw repeat JSON files, application status/logs, source manifest, HDFS input identity, worker resources and the actual physical deployment description together. Transfer that evidence back for the report update. For another reproduction, require job success and inspect those artifacts before claiming execution. The current class case has passed those checks; independent physical topology, complete container allocation traces and an HDFS checksum inventory were not supplied. Successful driver/executor logs were not transferred because aggregation was disabled; submission logs and scheduler success records are retained.

For reporting the completed local study on the SSH host, the full input/evidence bundle can also be imported or rebuilt. HDFS sequence output must be copied to a local/shared filesystem before the current Arrow-based TensorFlow trainer reads it. The local runner deliberately uses local Spark; use the submission helper above for the measured YARN case instead of merely changing its name or claiming local timings as cluster timings.

## Validate a transferred evidence archive

After safely extracting the archive to a new directory, validate its `reproduction-artifacts/` subdirectory with `python3 scripts/ingest_cluster_evidence.py --bundle EXTRACTED/reproduction-artifacts --output results/cluster/NEW_RUN`. The verifier auto-detects your benchmark folder name and reads your application IDs and worker names from the evidence, without requiring the school run names. If more than one benchmark directory exists, select one with `--run-name YOUR_RUN_FOLDER`. It matches the packaged source against its committed Git revision, checks standalone repeats and worker coverage, and recalculates medians/IQR/ranges. It does not rerun training or infer physical topology from hostnames.
