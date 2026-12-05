package lake.validation

import lake.datasource.{Columns, CsvReader}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{input_file_name, lit, when}
import org.apache.spark.sql.types.{StringType, StructType}

object CsvValidation {
  val Corrupt = "_corrupt_record"
  val Source = "_source_file"
  val Error = "_validation_error"

  def classify(
      spark: SparkSession,
      paths: Seq[String],
      schema: StructType,
      options: Map[String, String]
  ): DataFrame = {
    require(!schema.fieldNames.exists(n => Set(Corrupt, Source, Error).exists(_.equalsIgnoreCase(n))),
      "Schema contains reserved validation columns")
    val parseSchema = StructType(schema.map(_.copy(nullable = true))).add(Corrupt, StringType)
    val parseOptions = options.filterNot { case (key, _) =>
      Set("mode", "columnnameofcorruptrecord").contains(key.toLowerCase(java.util.Locale.ROOT))
    } ++ Map("mode" -> "PERMISSIVE", "columnNameOfCorruptRecord" -> Corrupt)
    val parsed = new CsvReader(spark, Some(parseSchema), parseOptions).read(paths)
    val malformed = when(Columns.literal(Corrupt).isNotNull, lit("malformed CSV or invalid type"))
    val errors = schema.filterNot(_.nullable).foldLeft(malformed) { (expr, field) =>
      expr.when(Columns.literal(field.name).isNull, lit(s"missing required field: ${field.name}"))
    }
    parsed.withColumn(Source, input_file_name()).withColumn(Error, errors.otherwise(lit(null).cast(StringType)))
  }
}
