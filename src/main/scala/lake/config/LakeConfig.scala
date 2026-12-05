package lake.config

import org.apache.spark.sql.SparkSession

final case class LakeConfig(allowInference: Boolean = false)

object SparkRuntime {
  def session(name: String): SparkSession =
    SparkSession.builder()
      .appName(name)
      .config("spark.sql.csv.parser.columnPruning.enabled", "false")
      .getOrCreate()
}
