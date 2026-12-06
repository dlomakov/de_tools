name := "structure_comparator"
version := "1.2.0"
scalaVersion := sys.props.getOrElse("scala.version.for.spark", "2.12.18")

val sparkVersion = sys.props.getOrElse("spark.version", "3.5.6")

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion % Provided,
  "org.apache.spark" %% "spark-sql" % sparkVersion % Provided,
  "org.scalatest" %% "scalatest-funsuite" % "3.2.9" % Test
)

Compile / mainClass := Some("StructureComparator")
Test / parallelExecution := false
