package lake

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}

import lake.config.SparkRuntime
import lake.pipeline.{IncrementalIngestion, Ingestion}
import lake.schema.SchemaRegistry
import lake.storage.WriteOptions
import org.apache.spark.sql.types.{DataType, StructType}

object SparkApplication {
  def main(args: Array[String]): Unit = {
    require(args.length >= 6,
      "Usage: batch|incremental schema.json destination quarantine|- partitions|- input [input ...]")
    val Array(command, schemaFile, destination, quarantine, partitionArg) = args.take(5)
    val inputs = args.drop(5).toVector
    val schema = DataType.fromJson(Files.readString(Paths.get(schemaFile), UTF_8)).asInstanceOf[StructType]
    val registered = SchemaRegistry().register("input", schema)
    val options = WriteOptions(partitions = if (partitionArg == "-") Nil else partitionArg.split(",").toVector)
    val spark = SparkRuntime.session("Spark S3 Lake")
    try {
      command match {
        case "batch" =>
          require(quarantine != "-", "Batch requires a quarantine path")
          new Ingestion(spark).convert(inputs, destination, quarantine, registered("input"),
            Map.empty, options)
        case "incremental" =>
          println(s"Committed inputs: ${new IncrementalIngestion(spark, destination, registered("input"),
            Map.empty, options).run(inputs)}")
        case other => throw new IllegalArgumentException(s"Unknown command: $other")
      }
    } finally spark.stop()
  }
}
