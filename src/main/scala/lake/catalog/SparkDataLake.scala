package lake.catalog

import lake.config.LakeConfig
import lake.datasource.{Columns, CsvReader}
import lake.storage._
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.types.StructType

object SparkDataLake {
  def builder(): Builder = Builder()

  final case class Builder(
      session: Option[SparkSession] = None,
      settings: LakeConfig = LakeConfig(),
      providers: Map[String, StorageProvider] = Map(
        "parquet" -> new ParquetStorageProvider, "iceberg" -> new IcebergStorageProvider)
  ) {
    def spark(value: SparkSession): Builder = copy(session = Some(value))
    def config(value: LakeConfig): Builder = copy(settings = value)
    def provider(name: String, value: StorageProvider): Builder =
      copy(providers = providers.updated(name, value))
    def build(): SparkDataLake =
      new SparkDataLake(session.getOrElse(throw new IllegalArgumentException("SparkSession required")),
        settings, providers)
  }
}

final class SparkDataLake private (
    spark: SparkSession,
    config: LakeConfig,
    providers: Map[String, StorageProvider]
) {
  def read: Read = Read()
  def write(df: DataFrame): Write = Write(df)

  final case class Read(
      kind: String = "parquet",
      fields: Option[StructType] = None,
      settings: Map[String, String] = Map.empty,
      projection: Seq[String] = Seq.empty
  ) {
    def format(value: String): Read = copy(kind = value)
    def schema(value: StructType): Read = copy(fields = Some(value))
    def options(value: Map[String, String]): Read = copy(settings = settings ++ value)
    def select(names: String*): Read = copy(projection = names.toVector)

    def load(paths: String*): DataFrame = {
      val df = if (kind == "csv") new CsvReader(spark, fields, settings, config.allowInference).read(paths.toVector)
      else {
        require(fields.isEmpty, "Explicit schema is available for CSV reads")
        providers(kind).read(spark, paths.toVector, settings)
      }
      if (projection.isEmpty) df else df.select(projection.map(Columns.literal): _*)
    }
  }

  final case class Write(df: DataFrame, kind: String = "parquet", settings: WriteOptions = WriteOptions()) {
    def format(value: String): Write = copy(kind = value)
    def options(value: WriteOptions): Write = copy(settings = value)
    def partitionBy(names: String*): Write = copy(settings = settings.copy(partitions = names.toVector))
    def mode(value: String): Write = {
      val mode = value.toLowerCase(java.util.Locale.ROOT) match {
        case "append" => SaveMode.Append
        case "overwrite" => SaveMode.Overwrite
        case "error" | "errorifexists" => SaveMode.ErrorIfExists
        case "ignore" => SaveMode.Ignore
        case other => throw new IllegalArgumentException(s"Unknown save mode: $other")
      }
      copy(settings = settings.copy(mode = mode))
    }
    def save(path: String): Unit = providers(kind).write(df, path, settings)
  }
}
