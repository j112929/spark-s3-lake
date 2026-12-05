package lake.storage

import lake.datasource.{Columns, ParquetReader}
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}

final case class WriteOptions(
    mode: SaveMode = SaveMode.ErrorIfExists,
    partitions: Seq[String] = Seq.empty,
    compression: String = "snappy",
    repartition: Option[Int] = None,
    coalesce: Option[Int] = None,
    maxRecordsPerFile: Option[Long] = None
) {
  require(repartition.isEmpty || coalesce.isEmpty, "Choose repartition or coalesce")
  require(repartition.forall(_ > 0) && coalesce.forall(_ > 0) &&
    maxRecordsPerFile.forall(_ > 0), "File and partition limits must be positive")
}

trait DataWriter {
  def write(df: DataFrame, path: String, options: WriteOptions): Unit
}

final class ParquetWriter extends DataWriter {
  override def write(df: DataFrame, path: String, options: WriteOptions): Unit = {
    val shaped = options.repartition.map { count =>
      if (options.partitions.isEmpty) df.repartition(count)
      else df.repartition(count, options.partitions.map(Columns.literal): _*)
    }.orElse(options.coalesce.map(df.coalesce)).getOrElse(df)
    val writer = shaped.write.mode(options.mode).option("compression", options.compression)
    options.maxRecordsPerFile.foreach(value => writer.option("maxRecordsPerFile", value))
    if (options.partitions.nonEmpty) writer.partitionBy(options.partitions: _*)
    writer.parquet(path)
  }
}

trait StorageProvider {
  def read(spark: SparkSession, references: Seq[String], options: Map[String, String]): DataFrame
  def write(df: DataFrame, reference: String, options: WriteOptions): Unit
}

final class ParquetStorageProvider extends StorageProvider {
  override def read(spark: SparkSession, references: Seq[String], options: Map[String, String]): DataFrame =
    new ParquetReader(spark, options).read(references)

  override def write(df: DataFrame, reference: String, options: WriteOptions): Unit =
    new ParquetWriter().write(df, reference, options)
}

final class IcebergStorageProvider extends StorageProvider {
  override def read(spark: SparkSession, references: Seq[String], options: Map[String, String]): DataFrame = {
    require(references.size == 1, "Provide one Iceberg catalog table")
    spark.read.format("iceberg").options(options).load(references.head)
  }

  override def write(df: DataFrame, reference: String, options: WriteOptions): Unit = {
    require(options.partitions.isEmpty && options.repartition.isEmpty && options.coalesce.isEmpty &&
      options.maxRecordsPerFile.isEmpty && options.compression == "snappy",
      "Configure Iceberg layout and compression through the table catalog")
    val writer = df.writeTo(reference).using("iceberg")
    options.mode match {
      case SaveMode.Append => writer.append()
      case SaveMode.ErrorIfExists => writer.create()
      case mode => throw new IllegalArgumentException(s"Use Iceberg SQL for $mode")
    }
  }
}
