package lake.pipeline

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import scala.util.control.NonFatal

import lake.datasource.Columns
import lake.storage.{ParquetReader, ParquetWriter, WriteOptions}
import lake.validation.CsvValidation
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.types.StructType
import org.apache.spark.storage.StorageLevel

final class Ingestion(spark: SparkSession) {
  def convert(
      inputs: Seq[String],
      destination: String,
      quarantine: String,
      schema: StructType,
      csvOptions: Map[String, String],
      output: WriteOptions
  ): Unit = {
    require(destination.stripSuffix("/") != quarantine.stripSuffix("/"),
      "Use separate destination and quarantine paths")
    val classified = CsvValidation.classify(spark, inputs, schema, csvOptions)
      .persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val error = Columns.literal(CsvValidation.Error)
      val writer = new ParquetWriter
      writer.write(classified.filter(error.isNotNull), quarantine, output.copy(partitions = Nil))
      val valid = classified.filter(error.isNull).select(schema.fieldNames.toSeq.map(Columns.literal): _*)
      writer.write(valid, destination, output)
    } finally classified.unpersist()
  }
}

/** One active driver per dataset. Inputs must be immutable after discovery. */
final class IncrementalIngestion(
    spark: SparkSession,
    root: String,
    schema: StructType,
    csvOptions: Map[String, String],
    output: WriteOptions
) {
  private val conf = spark.sparkContext.hadoopConfiguration
  private val base = new Path(root)
  private val fs = base.getFileSystem(conf)
  private val checkpoints = new Path(base, "_checkpoints")
  private val completed = new Path(checkpoints, "completed")
  private val ingestion = new Ingestion(spark)

  private val dataRoot = new Path(base, "_data")
  private val quarantineRoot = new Path(base, "_quarantine")
  private val objectColumn = "lake_object_id"
  require(!schema.fieldNames.exists(_.equalsIgnoreCase(objectColumn)), "Reserved object ID column")

  private def objectPath(parent: Path, id: String): Path =
    new Path(parent, s"$objectColumn=$id")

  private def saveMetadata(path: Path, body: String): Unit = {
    fs.mkdirs(path.getParent)
    val stream = fs.create(path, false)
    try stream.write(body.getBytes(UTF_8))
    finally stream.close()
  }

  private def sourceFiles(input: String): Iterator[FileStatus] = {
    val path = new Path(input)
    val source = path.getFileSystem(conf)
    Option(source.globStatus(path)).toSeq.flatten.iterator.flatMap { status =>
      if (status.isFile) Iterator.single(status)
      else {
        val files = source.listFiles(status.getPath, true)
        Iterator.continually(files).takeWhile(_.hasNext).map(_.next())
      }
    }.filter(_.getPath.getName.matches("(?i)[^._].*\\.csv(\\.(gz|bz2|deflate|snappy|lz4|zst))?"))
  }

  def run(inputs: Seq[String]): Int = {
    require(inputs.nonEmpty, "At least one input path is required")
    inputs.iterator.flatMap(sourceFiles).map { obj =>
      val fingerprint = s"${obj.getPath.toUri.toASCIIString}\n${obj.getLen}\n${obj.getModificationTime}"
      val id = MessageDigest.getInstance("SHA-256").digest(fingerprint.getBytes(UTF_8))
        .map(b => f"${b & 255}%02x").mkString
      val marker = new Path(completed, id)
      if (fs.exists(marker)) 0
      else {
        try {
          ingestion.convert(Seq(obj.getPath.toString), objectPath(dataRoot, id).toString,
            objectPath(quarantineRoot, id).toString,
            schema, csvOptions, output.copy(mode = SaveMode.Overwrite))
          saveMetadata(marker, fingerprint + "\n" + Instant.now())
          1
        } catch {
          case NonFatal(error) =>
            try saveMetadata(new Path(checkpoints, s"failed/$id/${UUID.randomUUID()}"),
              s"${Instant.now()}\n${error.getClass.getName}\n$fingerprint")
            catch { case NonFatal(logError) => error.addSuppressed(logError) }
            throw error
        }
      }
    }.sum
  }

  def readCommitted(): DataFrame = readOutputs(dataRoot)
  def readQuarantine(): DataFrame = readOutputs(quarantineRoot)

  private def readOutputs(parent: Path): DataFrame = {
    require(fs.exists(completed), "No committed inputs")
    val paths = fs.listStatus(completed).iterator.filter(s =>
      s.isFile && s.getPath.getName.matches("[a-f0-9]{64}")
    ).map(s => objectPath(parent, s.getPath.getName).toString).toVector
    require(paths.nonEmpty, "No committed inputs")
    new ParquetReader(spark, Map("mergeSchema" -> "true", "basePath" -> parent.toString))
      .read(paths).drop(objectColumn)
  }
}
