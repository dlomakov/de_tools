name := "structure_comparator"
version := "1.1.0"
scalaVersion := sys.props.getOrElse("scala.version.for.spark", "2.11.12")

val sparkVersion = sys.props.getOrElse("spark.version", "2.4.7")

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion % Provided,
  "org.apache.spark" %% "spark-sql" % sparkVersion % Provided,
  "org.scalatest" %% "scalatest-funsuite" % "3.2.9" % Test
)

Compile / mainClass := Some("StructureComparator")
Test / parallelExecution := false
