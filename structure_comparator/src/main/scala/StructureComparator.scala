import java.io.IOException
import java.util.Locale

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.io.Source
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.schema.{GroupType, Type}
import org.apache.spark.SparkConf
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}

object StructureComparator {

  private val usage = "Usage: StructureComparator [--strict | --fail-on-diff] [--catalog-only] " +
    "(<production_table> <shadow_table> | --pairs-file <pairs.tsv>)"
  private val switches = Set("--strict", "--fail-on-diff", "--catalog-only")

  case class Options(left: String, right: String, catalogOnly: Boolean, failOnDiff: Boolean)

  def main(production: String, shadow: String, spark: Option[SparkSession] = None): Int =
    executeArgs(Array("--strict", production, shadow), spark)

  def main(pairs: Seq[(String, String)]): Int = main(pairs, None)

  def main(pairs: Seq[(String, String)], spark: Option[SparkSession]): Int =
    execute(spark, batch = true) {
      pairs.iterator.map { case (production, shadow) =>
        Options(production, shadow, catalogOnly = false, failOnDiff = true)
      }.toVector
    }

  def main(spark: SparkSession, args: Array[String]): Int = executeArgs(args, Option(spark))

  def main(args: Array[String]): Unit = {
    val existing = currentSession
    val code = executeArgs(args, existing)
    // Keep an interactive JVM with a borrowed session alive after errors.
    if (code != 0 && existing.isEmpty) sys.exit(code)
  }

  private def currentSession: Option[SparkSession] =
    SparkSession.getActiveSession.filterNot(_.sparkContext.isStopped)
      .orElse(SparkSession.getDefaultSession.filterNot(_.sparkContext.isStopped))

  def parseArgs(args: Seq[String]): Options = {
    val (flags, tables) = args.partition(_.startsWith("-"))
    require(tables.size == 2 && tables.forall(_.trim.nonEmpty) && flags.forall(switches), usage)
    Options(tables.head, tables.last, flags.contains("--catalog-only"),
      flags.contains("--strict") || flags.contains("--fail-on-diff"))
  }

  private def readPairs(file: String, flags: Seq[String]): Vector[Options] = {
    val source = Source.fromFile(file, "UTF-8")
    try {
      source.getLines().zipWithIndex.flatMap { case (line, index) =>
        val row = if (index == 0) line.stripPrefix("\uFEFF") else line
        if (row.trim.isEmpty || row.trim.startsWith("#")) None
        else {
          val fields = row.split("\t", -1).map(_.trim)
          require(fields.length == 2 && fields.forall(s => s.nonEmpty && !s.startsWith("-")),
            s"$file, line ${index + 1}: expected two table names separated by a tab")
          Some(parseArgs(flags ++ fields))
        }
      }.toVector
    } finally source.close()
  }

  private def executeArgs(args: Array[String], supplied: Option[SparkSession]): Int = {
    if (args.toList == List("--help")) {
      println(usage)
      return 0
    }

    val (flags, inputs) = args.toVector.partition(switches)
    execute(supplied, batch = inputs.contains("--pairs-file")) {
      inputs match {
        case Vector("--pairs-file", file) => readPairs(file, flags)
        case _ => Vector(parseArgs(args))
      }
    }
  }

  private def execute(supplied: Option[SparkSession], batch: Boolean)(inputs: => Vector[Options]): Int = {
    val pairs = try {
      val rows = inputs
      require(rows.nonEmpty, "Supply at least one production/shadow pair")
      require(rows.forall(p => p.left.trim.nonEmpty && p.right.trim.nonEmpty), "Table names must be nonempty")
      rows
    } catch {
      case NonFatal(e) =>
        Console.err.println(s"ERROR: ${reason(e)}")
        return 2
    }

    val session = Try {
      supplied.orElse(currentSession) match {
        case Some(existing) =>
          require(!existing.sparkContext.isStopped, "The supplied Spark session has stopped")
          (existing, false)
        case None =>
          val catalog = new SparkConf().get("spark.sql.catalogImplementation", "hive")
          val created = SparkSession.builder().appName("StructureComparator")
            .config("spark.sql.catalogImplementation", catalog).getOrCreate()
          (created, true)
      }
    }

    val results = session match {
      case Failure(e) => pairs.map(pair => unavailable(pair, e))
      case Success((spark, owned)) =>
        try pairs.map { pair =>
          try comparePair(spark, pair) catch { case NonFatal(e) => unavailable(pair, e) }
        } finally {
          if (owned) spark.stop()
        }
    }

    val worst = results.max
    if (batch) {
      println("\nBATCH SUMMARY")
      println(s"Pairs: ${pairs.size} | PASS: ${results.count(_ == 0)} | FAIL: ${results.count(_ == 1)} | ERROR: ${results.count(_ == 2)}")
      pairs.zip(results).foreach { case (pair, result) =>
        if (result != 0) println(s"${verdict(result)}  ${pair.left} -> ${pair.right}")
      }
      println(s"Overall result: ${verdict(worst)}")
    }
    exitCode(worst, pairs.head.failOnDiff)
  }

  private val verdict = Vector("PASS", "FAIL", "ERROR")

  private def exitCode(result: Int, failOnDiff: Boolean): Int =
    if (result == 1 && !failOnDiff) 0 else result

  private def metadata(spark: SparkSession, table: String): CatalogTable = {
    val state = spark.sessionState
    state.catalog.getTableMetadata(state.sqlParser.parseTableIdentifier(table))
  }

  private case class Check(differences: Vector[Difference] = Vector.empty,
                           error: Option[String] = None, skipped: Boolean = false) {
    def status: String =
      if (skipped) "SKIPPED"
      else if (error.isDefined) "ERROR"
      else if (differences.nonEmpty) "FAIL"
      else "PASS"
  }

  private val skipped = Check(skipped = true)

  private def reason(e: Throwable): String =
    Option(e.getMessage).filter(_.trim.nonEmpty).getOrElse(e.getClass.getSimpleName)

  private def check(differences: => Vector[Difference]): Check = {
    try Check(differences)
    catch { case NonFatal(e) => Check(error = Some(reason(e))) }
  }

  private def printDetails(label: String, result: Check): Unit = {
    result.differences.foreach { diff =>
      val column = if (diff.path == "$") "(root)" else diff.path.stripPrefix("$.")
      def value(text: String): String = diff.kind match {
        case "TYPE" | "ADDED" | "REMOVED" => text.toUpperCase(Locale.ROOT)
        case _ => text
      }

      println()
      println("Mismatch:")
      println(s"  Column: $column")
      diff.within match {
        case None =>
          println(s"  Production: ${value(diff.left)}")
          println(s"  Shadow:     ${value(diff.right)}")
        case Some(files) =>
          println(s"  ${files.side} reference: ${value(diff.left)} (${files.reference})")
          println(s"  ${files.side} variant:   ${value(diff.right)} (${files.variant})")
      }
      if (label != "Hive schema") println(s"  Check: $label")
      if (diff.kind != "TYPE") println(s"  Difference: ${diff.kind}")
    }
  }

  private def report(options: Options, hive: Check, partitions: Check, parquet: Check): Int = {
    val checks = Vector("Hive schema" -> hive, "Partition columns" -> partitions, "Parquet schema" -> parquet)
    val errors = checks.flatMap(_._2.error).distinct
    val hasDiff = checks.exists(_._2.differences.nonEmpty)
    val result = if (errors.nonEmpty) 2 else if (hasDiff) 1 else 0

    println("SCHEMA COMPARISON")
    println(s"Production: ${options.left}")
    println(s"Shadow:     ${options.right}")
    println()
    checks.foreach { case (label, result) =>
      val title = label + ":"
      println(f"$title%-19s${result.status}%s")
    }
    checks.foreach { case (label, result) => printDetails(label, result) }
    errors.foreach(message => println(s"\nError: $message"))
    println(s"\nOverall result: ${verdict(result)}")

    result
  }

  private def unavailable(options: Options, cause: Throwable): Int = {
    val failed = Check(error = Some(reason(cause)))
    report(options, failed, failed, if (options.catalogOnly) skipped else failed)
  }

  private def catalogDiff(spark: SparkSession, left: StructType, right: StructType) =
    compareShapes(fromSpark(left), fromSpark(right), spark.conf.get("spark.sql.caseSensitive").toBoolean)

  private def physical(spark: SparkSession, table: CatalogTable): Vector[Variant] = {
    val storage = table.storage
    val isParquet = table.provider.exists(_.equalsIgnoreCase("parquet")) ||
      Seq(storage.serde, storage.inputFormat).flatten.exists(_.toLowerCase(Locale.ROOT).contains("parquet"))
    require(isParquet, s"${table.qualifiedName} is not a Parquet table (use --catalog-only for catalog checks)")
    val roots = if (table.partitionColumnNames.nonEmpty && table.tracksPartitionsInCatalog) {
      spark.sessionState.catalog.listPartitions(table.identifier).map(p => new Path(p.location))
    } else Seq(new Path(table.location))
    try scanParquetFiles(roots, spark.sessionState.newHadoopConf())
    catch {
      case NonFatal(e) => throw new IOException(s"${table.qualifiedName}: ${e.getMessage}", e)
    }
  }

  private def compareFiles(spark: SparkSession, production: CatalogTable, shadow: CatalogTable): Vector[Difference] = {
    val prodFiles = physical(spark, production)
    val sameTable = production.identifier == shadow.identifier
    val shadowFiles = if (sameTable) prodFiles else physical(spark, shadow)

    def withinTable(side: String, variants: Vector[Variant]): Vector[Difference] = {
      val reference = variants.head
      variants.tail.flatMap { variant =>
        val files = FilePair(side, reference.example, variant.example)
        compareShapes(reference.schema, variant.schema, caseSensitive = true).map(_.copy(within = Some(files)))
      }
    }

    val across = compareShapes(prodFiles.head.schema, shadowFiles.head.schema, caseSensitive = true)
    if (sameTable) across ++ withinTable("Production/Shadow", prodFiles)
    else across ++ withinTable("Production", prodFiles) ++ withinTable("Shadow", shadowFiles)
  }

  def run(spark: SparkSession, options: Options): Int =
    exitCode(comparePair(spark, options), options.failOnDiff)

  private def comparePair(spark: SparkSession, options: Options): Int = {
    val (production, shadow) = try {
      val prod = metadata(spark, options.left)
      (prod, if (options.left == options.right) prod else metadata(spark, options.right))
    } catch {
      case NonFatal(e) => return unavailable(options, e)
    }

    val hive = check(catalogDiff(spark, production.dataSchema, shadow.dataSchema))
    val partitions = check(catalogDiff(spark, production.partitionSchema, shadow.partitionSchema))
    val parquet = if (options.catalogOnly) skipped else check(compareFiles(spark, production, shadow))
    report(options, hive, partitions, parquet)
  }

  private def printSingleCheck(label: String, result: Check): Unit = {
    println(s"$label: ${result.status}")
    printDetails(label, result)
    result.error.foreach(message => println(s"Error: $message"))
  }

  def compareTables(spark: SparkSession, table1: String, table2: String): Unit = {
    run(spark, Options(table1, table2, catalogOnly = false, failOnDiff = false))
    ()
  }

  def compareSchemas(schema1: StructType, schema2: StructType): Unit = {
    printSingleCheck("Hive schema", check(compareShapes(fromSpark(schema1), fromSpark(schema2),
      caseSensitive = false)))
    ()
  }

  // Compatibility entry points for callers of the original standalone utility.
  def getPartitionColumns(spark: SparkSession, table: String): Map[String, String] =
    metadata(spark, table).partitionSchema.fields.map(f =>
      f.name.toLowerCase(Locale.ROOT) -> f.dataType.catalogString).toMap

  def comparePartitionColumns(partitions1: Map[String, String], partitions2: Map[String, String]): Unit = {
    def unordered(columns: Map[String, String]) = Shape("struct",
      columns.toVector.sortBy(_._1).map { case (name, t) => Field(name, Shape(t)) })
    printSingleCheck("Partition columns", check(compareShapes(unordered(partitions1), unordered(partitions2), caseSensitive = true)))
    ()
  }

  def getTableLocation(spark: SparkSession, table: String): Option[String] =
    try metadata(spark, table).storage.locationUri.map(_.toString)
    catch { case _: AnalysisException => None }

  def compareParquetSchemas(spark: SparkSession, table1: String, table2: String): Unit = {
    printSingleCheck("Parquet schema", check(compareFiles(spark, metadata(spark, table1), metadata(spark, table2))))
    ()
  }

  case class Field(name: String, shape: Shape)
  case class Shape(kind: String, fields: Vector[Field] = Vector.empty,
                   attributes: Map[String, String] = Map.empty) {
    def withAttribute(name: String, value: Any): Shape =
      copy(attributes = attributes.updated(name, value.toString))
  }

  case class FilePair(side: String, reference: String, variant: String)
  case class Difference(kind: String, path: String, left: String, right: String, within: Option[FilePair] = None) {
    override def toString: String = s"$kind $path: $left -> $right"
  }

  def fromSpark(dataType: DataType): Shape = dataType match {
    case struct: StructType =>
      Shape("struct", struct.fields.iterator.map { field =>
        Field(field.name, fromSpark(field.dataType).withAttribute("nullable", field.nullable))
      }.toVector)
    case ArrayType(element, containsNull) =>
      Shape("array", Vector(Field("element", fromSpark(element))),
        Map("containsNull" -> containsNull.toString))
    case MapType(key, value, valueContainsNull) =>
      Shape("map", Vector(Field("key", fromSpark(key)), Field("value", fromSpark(value))),
        Map("valueContainsNull" -> valueContainsNull.toString))
    case atomic => Shape(atomic.catalogString)
  }

  private def quoted(name: String): String =
    if (name.matches("[A-Za-z_][A-Za-z0-9_]*")) name
    else "`" + name.replace("`", "``") + "`"

  private def childPath(parent: String, kind: String, name: String): String = kind match {
    case "array" => s"$parent[]"
    case "map" => s"$parent<$name>"
    case _ => parent + "." + quoted(name)
  }

  def compareShapes(left: Shape, right: Shape, caseSensitive: Boolean): Vector[Difference] = {
    val differences = Vector.newBuilder[Difference]
    def key(field: Field): String =
      if (caseSensitive) field.name else field.name.toLowerCase(Locale.ROOT)

    def visit(path: String, a: Shape, b: Shape): Unit = {
      if (a.kind != b.kind) differences += Difference("TYPE", path, a.kind, b.kind)
      // Container-specific properties only make sense for matching container types.
      val attributes = if (a.kind == b.kind) a.attributes.keySet ++ b.attributes.keySet
                       else a.attributes.keySet intersect b.attributes.keySet
      attributes.toVector.sorted.foreach { name =>
        val before = a.attributes.getOrElse(name, "-")
        val after = b.attributes.getOrElse(name, "-")
        if (before != after) differences += Difference(name, path, before, after)
      }
      if (a.kind == b.kind && (a.fields.nonEmpty || b.fields.nonEmpty)) {
        val before = a.fields.groupBy(key)
        val after = b.fields.groupBy(key)
        val names = (a.fields ++ b.fields).map(key).distinct
        val common = names.filter(n => before.get(n).exists(_.size == 1) &&
          after.get(n).exists(_.size == 1)).toSet
        val leftOrder = a.fields.map(key).filter(common)
        val rightOrder = b.fields.map(key).filter(common)
        if (leftOrder != rightOrder) {
          differences += Difference("ORDER", path,
            leftOrder.map(quoted).mkString(", "), rightOrder.map(quoted).mkString(", "))
        }
        names.foreach { name =>
          val lhs = before.getOrElse(name, Vector.empty)
          val rhs = after.getOrElse(name, Vector.empty)
          val location = childPath(path, a.kind, (lhs ++ rhs).head.name)
          (lhs, rhs) match {
            case (Vector(l), Vector(r)) => visit(location, l.shape, r.shape)
            case (Vector(l), Vector()) => differences += Difference("REMOVED", location, l.shape.kind, "-")
            case (Vector(), Vector(r)) => differences += Difference("ADDED", location, "-", r.shape.kind)
            case _ => differences += Difference("AMBIGUOUS", location,
              lhs.map(_.name).mkString("[", ", ", "]"), rhs.map(_.name).mkString("[", ", ", "]"))
          }
        }
      }
    }

    visit("$", left, right)
    differences.result()
  }

  case class Variant(schema: Shape, example: String, files: Long)

  // parquet-mr 1.10 (Spark 2.4) exposes OriginalType. Its successor also exposes
  // richer logical annotations, e.g. timestamp units and isAdjustedToUTC.
  private val logicalTypeMethod = classOf[Type].getMethods.find(_.getName == "getLogicalTypeAnnotation")

  private def field(t: Type): Field = {
    val base = if (t.isPrimitive) {
      val p = t.asPrimitiveType()
      val physical = Shape(p.getPrimitiveTypeName.toString)
      val sized = if (p.getTypeLength > 0) physical.withAttribute("length", p.getTypeLength) else physical
      Option(p.getDecimalMetadata).fold(sized) { d =>
        sized.withAttribute("precision", d.getPrecision).withAttribute("scale", d.getScale)
      }
    } else parquetGroup(t.asGroupType())
    val annotation = logicalTypeMethod match {
      case Some(method) => Option(method.invoke(t))
      case None => Option(t.getOriginalType)
    }
    val attrs = Map("repetition" -> t.getRepetition.toString) ++
      annotation.map(a => "annotation" -> a.toString) ++ Option(t.getId).map(id => "id" -> id.toString)
    Field(t.getName, base.copy(attributes = base.attributes ++ attrs))
  }

  def parquetGroup(t: GroupType): Shape = Shape("group", t.getFields.asScala.map(field).toVector)

  /** Read file footers only. Keep one reproducible example path per observed schema. */
  private def scanParquetFiles(roots: Seq[Path], conf: Configuration): Vector[Variant] = {
    val variants = mutable.Map.empty[Shape, Variant]
    def visible(status: FileStatus): Boolean = {
      val name = status.getPath.getName
      !name.startsWith(".") && (!name.startsWith("_") || (status.isDirectory && name.contains("=")))
    }
    def visit(status: FileStatus): Unit = {
      val path = status.getPath
      if (status.isDirectory) {
        path.getFileSystem(conf).listStatus(path).filter(visible).foreach(visit)
      } else {
        val schema = try {
          val footer = ParquetFileReader.readFooter(conf, status, ParquetMetadataConverter.SKIP_ROW_GROUPS)
          parquetGroup(footer.getFileMetaData.getSchema)
        } catch {
          case NonFatal(e) => throw new IOException(s"Cannot read Parquet footer $path: ${e.getMessage}", e)
        }
        val file = path.toString
        val variant = variants.get(schema) match {
          case Some(v) => v.copy(example = if (v.example <= file) v.example else file, files = v.files + 1)
          case None => Variant(schema, file, 1)
        }
        variants.update(schema, variant)
      }
    }

    roots.distinct.foreach { root =>
      visit(root.getFileSystem(conf).getFileStatus(root))
    }
    if (variants.isEmpty) throw new IOException("No Parquet data files found in the selected table locations")
    variants.values.toVector.sortBy(_.example)
  }
}
