ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version := "0.1.0"
name := "spark-s3-lake"

val sparkVersion = sys.props.getOrElse("lake.spark.version", "4.3.0")
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % sparkVersion % Provided,
  "org.apache.spark" %% "spark-hadoop-cloud" % sparkVersion % Provided
)

Test / test := {
  val jar = (Test / packageBin).value
  val mainJar = (Compile / packageBin).value
  val status = scala.sys.process.Process(Seq(
    "bash", "scripts/submit.sh", "--master", "local[2]",
    "--jars", mainJar.getAbsolutePath, "--class", "lake.LakeChecks",
    jar.getAbsolutePath
  )).!
  if (status != 0) sys.error(s"Lake checks failed ($status)")
}
