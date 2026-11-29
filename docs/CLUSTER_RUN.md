# Import and run on the class Spark and YARN cluster

The local study and class-cluster execution are separate evidence. The job below performs actual Spark preprocessing and a measured RF scaling case under YARN. It records the YARN application ID, Spark version, source revision, observed task-worker hostnames, partitions, counts and phase times. It refuses to label `local[...]` execution as a YARN result. TensorFlow training is not represented as distributed by this job.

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
export SOLAR_HDFS_RUN="/user/$USER/solaropt-context-v2"
hdfs dfs -mkdir -p "$SOLAR_HDFS_RUN/intervals"
hdfs dfs -put data/raw/resstock/intervals/*.parquet "$SOLAR_HDFS_RUN/intervals/"
python3 scripts/package_yarn_job.py --output reproduction-artifacts/yarn-source
python3 scripts/submit_yarn.py hourly \
  --input "$SOLAR_HDFS_RUN/intervals" \
  --output "$SOLAR_HDFS_RUN/aligned-hourly" \
  --bundle reproduction-artifacts/yarn-source
```

Set the class queue with `--queue` if it differs from `default`. Python must have the same minor version on driver and workers when Python tasks execute. The preprocessing result should contain 5,019,480 UTC building-hours across 573 profiles. A source bundle hash and per-file code manifest accompany the submission. The runtime JSON is written next to the aligned data in HDFS.

## Run and retain the measured YARN case

```bash
python3 scripts/submit_yarn.py benchmark \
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
hdfs dfs -get "$SOLAR_HDFS_RUN/aligned-hourly-runtime.json" reproduction-artifacts/class-cluster/
yarn node -list > reproduction-artifacts/class-cluster/yarn-nodes.txt
spark-submit --version > reproduction-artifacts/class-cluster/spark-version.txt 2>&1
```

Keep `evidence.json`, raw repeat JSON files, application status/logs, source manifest, HDFS input identity, worker resources and the actual physical deployment description together. Transfer that evidence back for the report update. The cluster requirement remains pending until the job succeeds and these artifacts are inspected; these instructions are not an executed cluster result.

For reporting the completed local study on the SSH host, the full input/evidence bundle can also be imported or rebuilt. HDFS sequence output must be copied to a local/shared filesystem before the current Arrow-based TensorFlow trainer reads it. The local runner deliberately uses local Spark; use the submission helper above for the measured YARN case instead of merely changing its name or claiming local timings as cluster timings.
