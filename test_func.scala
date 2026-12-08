// =================  SAFE SELECT HELPERS =================

// ---------------- Models ----------------

// One output column: what to call it (out), where to read it from in the XML (xmlPath), and what Spark type to cast to (dt).
case class ColSpec(out: String, xmlPath: String, dt: DataType = StringType)
// One table: list of nested paths to traverse/explode (explodes), optional "carry" columns (keys/UnitID,PersonId etc)
case class TableSpec(explodes: Seq[String], carry: Seq[ColSpec] = Nil, cols: Seq[ColSpec])

// ---------------- Schema walk / safety utilities ----------------

// Walk a schema following a dotted path: return the DataType at the end if it exists.
def dtype(dt: DataType, parts: List[String]): Option[DataType] = (dt, parts) match {
case (_, Nil) => Some(dt)
case (s: StructType, h :: t) => s.fields.find(_.name == h).flatMap(f => dtype(f.dataType, t))
case (ArrayType(e,_), ps)    => dtype(e, ps)
case _ => None
}
// Quick check "does this path exist under this DF" guard.
def hasPath(df: DataFrame, path: String): Boolean =
Option(path).exists(p => p.nonEmpty && dtype(df.schema, p.split("\\.").toList).nonEmpty)

// If the selected leaf is an array, select its first element; else select as-is.
def scalar(df: DataFrame, full: String): Column = dtype(df.schema, full.split("\\.").toList) match {
case Some(ArrayType(_, _)) => element_at(col(full), 1)   // take first if array leaf
case _                     => col(full)
}

// ---------------- Explode logic ----------------

//Defines a function that:
// starts from a DataFrame df, walks a sequence of relative nested paths (e.g. Seq("Units.Unit","Persons.Person")),
// and returns: a new DataFrame after doing the explodes/aliases, 
//a string prefix that points to the last exploded/aliased column (e.g. "row1.").

def explodeChain(df: DataFrame, paths: Seq[String]): (DataFrame, String) = {
var cur = df
//Mutable variable that always holds the 'current' working DataFrame as we descend.
var pfx = ""
// The current prefix to reach the place we're at. It starts empty, then becomes "row0.", "row1.", etc.
paths.zipWithIndex.foreach { case (rp, i) =>
val full  = if (pfx.isEmpty) rp else s"$pfx$rp"   // note: no extra dot
val alias = s"row$i"
val dtOpt = dtype(cur.schema, full.split("\\.").toList)
// Loop over each requested path with its index:
//rp = the relative path at this step (e.g. "Units.Unit", then "Persons.Person").
//i = step number (0, 1, 2, ?). We'll use it to name columns "row0", "row1", 
//Build the full path to select at the current level: Otherwise, prefix already ends with a dot (e.g. "row0.")


cur = dtOpt match {
case Some(ArrayType(_, _)) => cur.withColumn(alias, explode_outer(col(full)))     // array  explode
case Some(_: StructType)   => cur.withColumn(alias, col(full))                    // struct  alias, no explode
case Some(_)               => cur.withColumn(alias, col(full))                    // primitive  alias
case None                  => cur.withColumn(alias, explode_outer(array()))       // missing  0 rows
}
pfx = s"$alias."
}
(cur, pfx)
}
//Return the transformed DataFrame and the final prefix. If you exploded 2 levels, pfx will be "row1.".

// ---------------- Casting helpers ----------------

// Map Spark types to SQL type names used in try_cast(...)
def sqlType(dt: DataType): String = dt match {
case IntegerType              => "INT"
case LongType                 => "BIGINT"
case ShortType                => "SMALLINT"
case ByteType                 => "TINYINT"
case DoubleType               => "DOUBLE"
case FloatType                => "FLOAT"
case BooleanType              => "BOOLEAN"
case TimestampType            => "TIMESTAMP"
case DateType                 => "DATE"
case d: DecimalType           => s"DECIMAL(${d.precision},${d.scale})"
case _                        => "STRING"
}

// Build a Column according to ColSpec, honoring the current explode prefix.
// Rules:
//  - If xmlPath starts with '^', treat it as absolute (never prefix).
//  - Otherwise try <prefix + path>; if missing, fall back to <path> from the current DF.
//  - If still missing, return NULL of the requested type.
//  - If the leaf is an array, auto-pick the first element.
//  - Use try_cast to avoid ANSI cast errors; malformed values become NULL.
def pick(df: DataFrame, pfx: String, c: ColSpec): Column = {
val isAbs   = c.xmlPath.startsWith("^")
val rel     = if (isAbs) c.xmlPath.drop(1) else c.xmlPath
val pref = if (!isAbs && pfx.nonEmpty) s"$pfx$rel" else rel
val chosen  = if (hasPath(df, pref)) pref else if (hasPath(df, rel)) rel else null
if (chosen == null) return lit(null).cast(c.dt).as(c.out)

// scalarize array leafs
val isArrayLeaf = dtype(df.schema, chosen.split("\\.").toList).exists(_.isInstanceOf[ArrayType])
val baseExpr    = if (isArrayLeaf) s"element_at($chosen, 1)" else chosen

// use try_cast for everything except STRING (STRING doesnt need casting)
if (c.dt == StringType) expr(baseExpr).as(c.out)
else expr(s"try_cast($baseExpr AS ${sqlType(c.dt)})").as(c.out)
}

// ---------------- Table builder ----------------

// Apply the explode chain (if any), then select carry + load columns using pick().
def makeTable(root: DataFrame, spec: TableSpec): DataFrame = {
val (base, pfx) = if (spec.explodes.isEmpty) (root, "") else explodeChain(root, spec.explodes)
base.select((spec.carry ++ spec.cols).map(c => pick(base, pfx, c)):_*)
}

// ---------------- Utility + optional autoinc ----------------

// Pick the first existing candidate path (handy for schemas that might be Unit.Unit OR Units.Unit).
def firstExisting(df: DataFrame, candidates: Seq[String]): Option[String] =
candidates.find(p => hasPath(df, p))

// Configuration for adding a deterministic 1..N column.
// - partitionBy: reset counter per group (e.g., (Crash_Id, UnitNumber))
// - orderBy: deterministic order within each partition; if empty we use a synthetic stable order.
case class AutoIncConf(name: String,
partitionBy: Seq[String] = Nil,  // reset counter per these cols (optional)
orderBy: Seq[String] = Nil)      // deterministic order (optional)

// Add a row_number() column according to AutoIncConf.
def addAutoInc(df: DataFrame, cfg: AutoIncConf): DataFrame = {
val base = if (cfg.orderBy.nonEmpty) df else df.withColumn("_miid", monotonically_increasing_id())
val orderCols = if (cfg.orderBy.nonEmpty) cfg.orderBy.map(col) else Seq(col("_miid"))
val w = if (cfg.partitionBy.nonEmpty)
Window.partitionBy(cfg.partitionBy.map(col): _*).orderBy(orderCols: _*)
else
Window.orderBy(orderCols: _*)
val withId = base.withColumn(cfg.name, row_number().over(w))
if (cfg.orderBy.nonEmpty) withId else withId.drop("_miid")
}


val unitPath           = firstExisting(rootDF, Seq("Units.Unit")).toSeq
val PropertyDamagePath = firstExisting(rootDF, Seq("DamagedProperties.PropertyDamage")).toSeq





val CrashIdentification_init = TableSpec(explodes = Seq.empty, cols = Seq(
ColSpec("Crash_Id",   "CrashIdentification.CrashID"),
ColSpec("CrashID",    "CrashIdentification.CrashID"),
ColSpec("CaseID",     "CrashIdentification.CaseID"),
ColSpec("LocalUse",   "CrashIdentification.LocalUse"),
ColSpec("CrashDate",  "CrashIdentification.CrashDate"),
ColSpec("CrashTime",  "CrashIdentification.CrashTime"),
ColSpec("SecondaryCrashFlag", "CrashIdentification.SecondaryCrashFlag._ID"),
ColSpec("AlcoholRelatedFlag",  "CrashIdentification.AlcoholRelatedFlag._ID"),
ColSpec("DrugRelatedFlag", "CrashIdentification.DrugRelatedFlag._ID")
))

val CrashIdentification = CrashIdentification_init.withColumn(
  "CrashTime",
  to_timestamp(
    concat_ws(" ", col("CrashDate"), col("CrashTime")),
    "yyyy-MM-dd HH:mm:ss"
  )
)

val updatedTables = tables.updated(
  "CrashIdentification",
  tables("CrashIdentification").withColumn(
    "CrashTime",
    concat(col("CrashDate"), lit(" "), col("CrashTime"))
  )
)
