package lake

import scala.collection.mutable

import lake.config.SparkRuntime
import org.apache.hadoop.fs.Path
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerTaskEnd}
import org.apache.spark.sql.functions._

object LakeBenchmark {
  private final class Metrics extends SparkListener {
    private val stages = mutable.Map.empty[Int, String]
    private val totals = mutable.Map.empty[String, (Long, Long)]

    override def onJobStart(event: SparkListenerJobStart): Unit = synchronized {
      Option(event.properties).flatMap(p => Option(p.getProperty("spark.jobGroup.id"))).foreach { group =>
        event.stageIds.foreach(id => stages.update(id, group))
      }
    }

    override def onTaskEnd(event: SparkListenerTaskEnd): Unit = synchronized {
      for (group <- stages.get(event.stageId); metrics <- Option(event.taskMetrics)) {
        val (cpu, shuffle) = totals.getOrElse(group, (0L, 0L))
        totals.update(group, (cpu + metrics.executorCpuTime, shuffle + metrics.shuffleWriteMetrics.bytesWritten))
      }
    }

    def apply(group: String): (Long, Long) = synchronized(totals.getOrElse(group, (0L, 0L)))
  }

  def main(args: Array[String]): Unit = {
    require(args.length == 3, "Usage: LakeBenchmark fresh-output-root target-csv-bytes partitions")
    val Array(root, target, parallelism) = args
    val bytes = target.toLong
    val partitions = parallelism.toInt
    require(bytes > 0 && partitions > 0)
    val spark = SparkRuntime.session("CSV vs Parquet")
    val metrics = new Metrics
    spark.sparkContext.addSparkListener(metrics)
    val durations = mutable.LinkedHashMap.empty[String, (Double, Long)]

    def measured[A](name: String, size: => Long)(body: => A): A = {
      spark.sparkContext.setJobGroup(name, name)
      val start = System.nanoTime()
      try {
        val result = body
        durations.update(name, ((System.nanoTime() - start) / 1e9, size))
        result
      } finally spark.sparkContext.clearJobGroup()
    }

    def sizeOf(uri: String): Long = {
      val path = new Path(uri)
      val iter = path.getFileSystem(spark.sparkContext.hadoopConfiguration).listFiles(path, true)
      Iterator.continually(iter).takeWhile(_.hasNext).map(_.next())
        .filter(_.getPath.getName.startsWith("part-")).map(_.getLen).sum
    }

    try {
      val input = spark.range(0L, math.max(1L, bytes / 150L), 1L, partitions)
        .select(col("id"), expr("date_add(DATE '2026-01-01', CAST(id % 30 AS INT))").as("event_date"),
          concat(sha2(col("id").cast("string"), 256),
            sha2(concat(lit("data"), col("id")), 256)).as("payload"))
      val csv = root.stripSuffix("/") + "/csv"
      val parquet = root.stripSuffix("/") + "/parquet"
      measured("csv_write", sizeOf(csv)) { input.write.option("header", "true").csv(csv) }
      measured("parquet_write", sizeOf(parquet)) {
        input.repartition(partitions, col("event_date")).write.partitionBy("event_date").parquet(parquet)
      }
      val formats = Seq("csv" -> csv, "parquet" -> parquet)
      formats.foreach { case (kind, uri) =>
        def scan = if (kind == "csv") spark.read.schema(input.schema).option("header", "true").csv(uri)
        else spark.read.parquet(uri)
        val stored = sizeOf(uri)
        measured(kind + "_read", stored) {
          scan.select(xxhash64(col("id"), col("event_date"), col("payload")).as("hash"))
            .agg(sum(col("hash").cast("decimal(38,0)"))).collect()
        }
        measured(kind + "_query", stored) {
          val query = scan.filter(col("event_date") === lit("2026-01-05").cast("date"))
            .groupBy("event_date").agg(sum("id"))
          query.explain()
          query.collect()
        }
      }
    } finally spark.stop()

    println("operation,seconds,dataset_bytes,MiB_per_second,executor_cpu_seconds,shuffle_write_bytes")
    durations.foreach { case (name, (seconds, stored)) =>
      val (cpu, shuffle) = metrics(name)
      val rate = if (name.endsWith("_query")) "" else f"${stored / seconds / 1048576}%.2f"
      println(f"$name,$seconds%.3f,$stored,$rate,${cpu / 1e9}%.3f,$shuffle")
    }
  }
}
