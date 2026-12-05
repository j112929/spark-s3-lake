package lake

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.zip.GZIPOutputStream
import scala.util.Try

import lake.catalog.SparkDataLake
import lake.config.SparkRuntime
import lake.pipeline.{IncrementalIngestion, Ingestion}
import lake.schema.SchemaRegistry
import lake.storage.WriteOptions
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.types._

object LakeChecks {
  def main(args: Array[String]): Unit = {
    val schema = new StructType()
      .add("id", LongType, nullable = false)
      .add("event_date", DateType, nullable = false)
      .add("payload", StringType)
    val registry = SchemaRegistry().register("events", schema)
    assert(registry.register("events", schema.add("country", StringType))("events").length == 4)
    assert(Try(registry.register("events", schema.add("country", StringType, nullable = false))).isFailure)
    assert(Try(WriteOptions(repartition = Some(1), coalesce = Some(1))).isFailure)

    val spark = SparkRuntime.session("Lake checks")
    val local = Files.createTempDirectory("spark-s3-lake-").toUri.toString
    try {
      check(spark, sys.env.getOrElse("LAKE_TEST_ROOT", local), schema)
      println("Lake checks passed")
    } finally {
      try {
        val path = new Path(local)
        path.getFileSystem(spark.sparkContext.hadoopConfiguration).delete(path, true)
      } finally spark.stop()
    }
  }

  private def check(spark: org.apache.spark.sql.SparkSession, root: String, schema: StructType): Unit = {
    def path(relative: String): String = root.stripSuffix("/") + "/" + relative
    val conf = spark.sparkContext.hadoopConfiguration
    def seed(relative: String, content: String): Unit = {
      val file = new Path(path(relative))
      val fs = file.getFileSystem(conf)
      fs.mkdirs(file.getParent)
      val raw = fs.create(file, false)
      val out = if (relative.endsWith(".gz")) new GZIPOutputStream(raw) else raw
      try out.write(content.getBytes(UTF_8))
      finally out.close()
    }
    val header = "id,event_date,payload\n"
    seed("raw/one.csv", header + "1,2026-12-04,ok\nbad,2026-12-04,invalid\n2,,missing\n")
    seed("raw/nested/two.csv.gz", header + "3,2026-12-05,ok\n")
    val lake = SparkDataLake.builder().spark(spark).build()
    assert(Try(lake.read.format("csv").load(path("raw/one.csv"))).isFailure)
    assert(lake.read.format("csv").schema(schema).select("id")
      .load(path("raw/nested/*.csv.gz")).head().getLong(0) == 3)
    val write = WriteOptions(partitions = Seq("event_date"), repartition = Some(2), maxRecordsPerFile = Some(10))
    new Ingestion(spark).convert(Seq(path("raw")), path("batch"), path("bad"), schema,
      Map("recursiveFileLookup" -> "true"), write)
    val batch = lake.read.load(path("batch"))
    assert(batch.count() == 2 && lake.read.load(path("bad")).count() == 2)
    assert(new Path(path("batch/event_date=2026-12-04")).getFileSystem(conf)
      .exists(new Path(path("batch/event_date=2026-12-04"))))
    batch.createOrReplaceTempView("events")
    assert(spark.sql("SELECT count(*) FROM events WHERE event_date = DATE '2026-12-04'")
      .head().getLong(0) == 1)
    assert(Try(lake.write(batch).save(path("batch"))).isFailure)
    lake.write(batch).mode("ignore").save(path("batch"))
    assert(lake.read.load(path("batch")).count() == 2)

    val inputs = Seq(path("raw"))
    val warehouse = path("incremental")
    val failing = new IncrementalIngestion(spark, warehouse, schema, Map.empty,
      write.copy(partitions = Seq("nonexistent")))
    assert(Try(failing.run(inputs)).isFailure)
    val failed = new Path(warehouse + "/_checkpoints/failed")
    assert(failed.getFileSystem(conf).exists(failed))
    assert(Try(failing.readCommitted()).isFailure)
    val job = new IncrementalIngestion(spark, warehouse, schema, Map.empty, write)
    assert(job.run(inputs) == 2 && job.run(inputs) == 0)
    assert(job.readCommitted().count() == 2 && job.readQuarantine().count() == 2)
    seed("raw/three.csv", header + "4,2026-12-05,new\n")
    assert(job.run(inputs) == 1 && job.readCommitted().count() == 3)
  }
}
