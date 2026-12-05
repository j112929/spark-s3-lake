package lake.datasource

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StructType

trait DataReader {
  def read(path: String): DataFrame = read(Seq(path))
  def read(paths: Seq[String]): DataFrame
}

final class CsvReader(
    spark: SparkSession,
    schema: Option[StructType],
    options: Map[String, String] = Map.empty,
    allowInference: Boolean = false
) extends DataReader {
  override def read(paths: Seq[String]): DataFrame = {
    require(paths.nonEmpty, "At least one input path is required")
    require(schema.nonEmpty || allowInference, "CSV requires an explicit schema or opt-in inference")
    val reader = spark.read.format("csv")
      .options(Map("header" -> "true", "enforceSchema" -> "false", "mode" -> "FAILFAST"))
      .options(options)
    schema.fold(reader.option("inferSchema", "true"))(reader.schema).load(paths: _*)
  }
}

final class ParquetReader(
    spark: SparkSession,
    options: Map[String, String] = Map.empty
) extends DataReader {
  override def read(paths: Seq[String]): DataFrame = {
    require(paths.nonEmpty, "At least one input path is required")
    spark.read.options(options).parquet(paths: _*)
  }
}

private[lake] object Columns {
  def literal(name: String): org.apache.spark.sql.Column =
    col("`" + name.replace("`", "``") + "`")
}
