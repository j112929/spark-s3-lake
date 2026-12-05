# Spark S3 Lake

A Scala application and embeddable API for converting S3 CSV objects to partitioned
Parquet with Spark's native readers and writers. It supports ordinary Parquet datasets
and a checkpointed ingestion layout with explicit publication rules.

## Build and runtime

| Component | Version or selection |
| --- | --- |
| Spark | 4.3.0 |
| Scala | 2.13 binary line, build compiler 2.13.18 |
| JDK | 17, use a current patch release. Spark also supports 21 and 25 |
| Hadoop S3A | 3.5.0 with the stock Spark distribution |
| AWS SDK v2 bundle | 2.35.4 from the Hadoop 3.5.0 POM |
| Parquet | Spark-managed bundled version |
| Iceberg | Optional 1.12.0 profile on Spark 4.1.4 |

Use a stock Spark binary distribution with Hadoop, JDK 17+, and sbt. Set
`JAVA_HOME` and `SPARK_HOME` to the chosen installations. The application jar
contains project classes. Spark supplies its runtime, and `scripts/submit.sh`
resolves `spark-hadoop-cloud`, which selects the Spark-aligned S3A dependencies.
Keep Hadoop client and S3A versions matched. For managed clusters with the matching
connector already installed, set `LAKE_PACKAGES=` to disable package resolution.
Use one AWS SDK v2 dependency set on the driver and executors.

```bash
sbt compile package
LAKE_PACKAGES= sbt test
```

The local test uses the Spark distribution on `SPARK_HOME`. The integration test
uses Docker, Docker Compose, curl, and the AWS CLI. Set throwaway MinIO credentials
in `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (password at least eight
characters), then run:

```bash
scripts/integration.sh
```

The script starts MinIO, creates a fresh test bucket, and invokes the Scala suite.
The suite generates and uploads test input via S3A, including a compressed object
and rejected rows. It checks recovery by deliberately failing a write before
publication and rerunning that input. Run `docker compose down` when finished.

Official references: [Spark downloads](https://spark.apache.org/downloads.html),
[Spark build and Hadoop documentation](https://spark.apache.org/docs/4.3.0/building-spark.html),
[Hadoop dependency POM](https://central.sonatype.com/artifact/org.apache.hadoop/hadoop-project/3.5.0),
[Iceberg runtime matrix](https://iceberg.apache.org/multi-engine-support/).

## Deploy and ingest

Pre-create buckets in AWS and attach a workload IAM role to the driver and
executors. Grant list/get on the source and list/get/put/delete and required
multipart operations on the output prefixes. Use AWS S3A credential defaults for
instance or container roles, or set `spark.hadoop.fs.s3a.aws.credentials.provider`
for the deployment's workload identity. Set the S3 endpoint region through
`spark.hadoop.fs.s3a.endpoint.region` as needed. Leave `LAKE_MINIO` unset for AWS.
For local MinIO export `LAKE_MINIO=1` and provide the same local credentials used
to start Compose. Substitute your actual bucket names below.

```bash
LAKE_S3_COMMITTERS=1 scripts/submit.sh --master 'local[*]' \
  --class lake.SparkApplication target/scala-2.13/spark-s3-lake_2.13-0.1.0.jar \
  batch examples/events.schema.json s3a://warehouse/events/ s3a://warehouse/rejected/ \
  event_date 's3a://raw/events/*.csv*'
```

Use native `spark-submit` options for a remote master. For cluster deploy mode
ship the schema with `--files` and give the driver its localized filename. Set
Spark settings in `conf/application.conf` or use `--conf`. The MinIO endpoint in
`conf/minio.conf` is reachable from host-local Spark. For remote executors configure
an endpoint they can reach. `LAKE_S3_COMMITTERS=1` selects the S3A magic committer
with Spark's cloud binding. Configure it for S3-backed Parquet jobs. Set an S3
lifecycle policy for abandoned multipart uploads.

### DataFrame and SQL

```scala
import lake.catalog.SparkDataLake
import lake.config.LakeConfig
import lake.storage.WriteOptions

val lake = SparkDataLake.builder().spark(spark).config(LakeConfig()).build()
val df = lake.read.format("csv").schema(schema)
  .options(Map("delimiter" -> ",", "encoding" -> "UTF-8",
    "recursiveFileLookup" -> "true", "pathGlobFilter" -> "*.csv*"))
  .load("s3a://raw/events/")
lake.write(df).options(WriteOptions(repartition = Some(32), maxRecordsPerFile = Some(1000000)))
  .partitionBy("event_date").mode("append").save("s3a://warehouse/events/")
val result = lake.read.load("s3a://warehouse/events/")
result.createOrReplaceTempView("events")
spark.sql("SELECT event_date, COUNT(*) FROM events GROUP BY event_date").show()
```

The reader accepts multiple paths and Hadoop globs. Compression is detected using
Hadoop codecs and filename suffixes. Use `select` for column projection and
Spark CSV options such as `multiLine`, `nullValue`, and `dateFormat` as needed.
Opt into inference with `LakeConfig(allowInference = true)`. The direct reader
uses Spark's malformed-record modes. Use `Ingestion.convert` for quarantine
and row-level nullability validation. Quarantine includes the source, validation
error, and Spark's corrupt-record text when available. The validator relies on
Spark CSV semantics for records with missing or extra tokens. Required fields
are checked separately. Header mismatches can fail the job. Keep CSV parser
column pruning disabled for consistent validation across projections.

The in-memory `SchemaRegistry` validates existing columns in order and permits
appending nullable columns and relaxing required fields. Keep authoritative
schema JSON versions in source control. For mixed-layout Parquet columns use
`.options(Map("mergeSchema" -> "true"))` when reading. For mixed CSV headers,
ingest each header version with its corresponding schema. Use separate output and
quarantine prefixes. Raw batch mode uses ErrorIfExists by default and writes
quarantine first. The two writes do not share a transaction. If a batch fails,
inspect both prefixes and retry into fresh prefixes or use incremental mode.
Run concurrent mutations of a plain Parquet destination only under an external
coordination policy that serializes writers.

## Incremental ingestion

Use the same application command with `incremental schema.json s3a://warehouse/checkpointed/ - event_date INPUT...`.
Supply a dedicated root per dataset and keep discovered input objects immutable.
The manifest key combines the qualified input URI, size, and modification time.
This is a file fingerprint, not a content checksum or S3 version ID.

Each object has deterministic data and quarantine paths. After both writes succeed,
the driver publishes a completed checkpoint. Retries skip completed inputs and
overwrite only the unpublished object's output paths. Failed attempts record the
exception class and input fingerprint. The next run resumes from discovery and
stops at the first new error. Logs retain failed attempts after recovery. Use a
single active driver per destination, enforced by your scheduler. Plain Parquet
writes do not provide exactly-once delivery, atomic multi-object replacement, or
a consistent multi-writer snapshot. Reading the internal paths directly can show
partial output. Deleting checkpointed data or changing the schema or partition
strategy in place requires an explicit migration.

```scala
import lake.pipeline.IncrementalIngestion
import lake.storage.WriteOptions

val job = new IncrementalIngestion(spark, "s3a://warehouse/checkpointed/",
  schema, Map.empty, WriteOptions(partitions = Seq("event_date")))
job.run(Seq("s3a://raw/events/"))
job.readCommitted().createOrReplaceTempView("events")
spark.sql("SELECT event_date, COUNT(*) FROM events GROUP BY event_date").show()
```

Discovery traverses matching prefixes recursively and filters CSV suffixes.
A Spark write per object prioritizes retry isolation and works best with larger
input objects. Checkpoint listing and planned read paths grow with object count.
For large streams of small files, group or compact inputs upstream and plan for
a transactional table when file counts become unbounded.

## Iceberg profile

Iceberg 1.12.0 publishes a Spark 4.1 runtime. Build this optional profile with
`sbt -Dlake.spark.version=4.1.4 clean package` and use Spark 4.1.4 as
`SPARK_HOME`. Resolve `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0`
together with `org.apache.spark:spark-hadoop-cloud_2.13:4.1.4` for S3A by setting
`LAKE_PACKAGES` and `LAKE_SPARK_VERSION=4.1.4`. The 4.1 cloud artifact selects
the connector for that profile. Set
`spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions`
and configure a `SparkCatalog` with a transactional catalog backend such as REST
and its server-provided storage configuration. Keep the Parquet-specific
committer configuration off for Iceberg jobs.

Use `lake.read.format("iceberg").load("prod.db.events")` and
`lake.write(df).format("iceberg").mode("append").save("prod.db.events")`.
The default write mode creates the table. Configure partition transforms,
compression and layout in the catalog table. Iceberg SQL provides `MERGE INTO`,
`UPDATE`, `DELETE`, `ALTER TABLE`, and `VERSION AS OF`. Atomic commits and
snapshot isolation depend on the chosen Iceberg catalog. The checkpointed plain
Parquet loader is independent of Iceberg.

## Performance

Run the benchmark against a fresh URI. It generates approximate CSV targets of
100 MB, 1 GB, 10 GB and 100 GB by default. Override `LAKE_BENCH_BYTES` with a
space-separated list, `LAKE_BENCH_PARTITIONS` for parallelism, and
`LAKE_MASTER` for a cluster.

```bash
LAKE_MINIO=1 LAKE_S3_COMMITTERS=1 LAKE_BENCH_BYTES=100000000 \
  benchmarks/run.sh s3a://benchmark/fresh-run
```

It reports elapsed time, actual part-file bytes, scan/write throughput, grouped
query latency, aggregate executor task CPU time, and shuffle bytes written.
Throughput uses total dataset bytes divided by elapsed time. The displayed query
plans show projection, pushed filters and Parquet partition pruning. The Parquet
write includes date partitioning and its shuffle in the measured cost.
Task CPU seconds are aggregated CPU work, so they can exceed wall seconds.
S3 request counts require an external bucket or endpoint metric. Repeat into
fresh prefixes and vary run order to account for JVM warmup and caching.

AQE and the vectorized Parquet reader are enabled in the default configuration.
Control parallel reads with Spark file partition settings and Hadoop connection
limits. Tune `spark.sql.shuffle.partitions` for job scale, and use output
repartitioning, coalescing or `maxRecordsPerFile` to manage file counts.
Repartitioning solely by partition columns can create hot tasks for skewed keys.

## Verification in this workspace

Shell syntax and Docker Compose configuration were checked. The environment
exposes Java 8 and 11, has no sbt or Spark installation, cannot resolve Maven
Central, and has no running Docker daemon. Scala compilation, Spark tests,
MinIO execution, and benchmark measurements remain unverified.
