import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types._

// Input: df with one row per crash.
// Use a full input schema if absent sections must retain all payload columns.

// Reusable function to expand nested objects
def expandStruct(
    source: DataFrame,
    structName: String,
    keys: Seq[String]
): DataFrame = {
  source.schema.find(_.name == structName).map(_.dataType) match {
    case Some(_: StructType) =>
      source.filter(col(structName).isNotNull)
        .select((keys.map(col) :+ col(structName + ".*")): _*)

    case None | Some(NullType) | Some(StringType) =>
      source.select(keys.map(col): _*).limit(0)

    case other => throw new IllegalArgumentException(s"Expected object for $structName, got $other")
  }
}

// Reusable function to expand nested arrays
def expandArray(
    source: DataFrame,
    arrayName: String,
    keys: Seq[String],
    idName: String
): DataFrame = {
  source.schema.find(_.name == arrayName).map(_.dataType) match {
    case Some(ArrayType(_: StructType, _)) =>
      val tmp = source.select(
        (keys.map(col) :+
          posexplode(col(arrayName)).as(Seq("pos", "Item"))): _*
      ).filter(col("Item").isNotNull)

      val ids = keys.map(col) :+ (col("pos") + 1).alias(idName)
      tmp.select((ids :+ col("Item.*")): _*)

    // Spark can infer ARRAY<STRING> if every array is empty.
    case None | Some(NullType) | Some(StringType) | Some(ArrayType(StringType, _)) =>
      source.select(keys.map(col): _*).limit(0).withColumn(idName, lit(0))

    case other => throw new IllegalArgumentException(s"Expected array for $arrayName, got $other")
  }
}

// Renumber IDs within each Crash_ID
def renumberIds(
    df: DataFrame,
    idCol: String,
    orderCols: String*
): DataFrame = {
  val w = Window.partitionBy("Crash_ID")
    .orderBy(orderCols.map(col): _*)

  df.withColumn(idCol, row_number().over(w))
}

//display(df)


//---------------------------------------------------------

// 1. General
val general_df_init1 = df.select("General.*")
  .withColumn("Crash_ID", col("CrashDocumentNumber"))

val general_df_init = general_df_init1
  .drop("Officer", "Location", "CommercialData")
  .withColumn("ArchDateTime", current_timestamp())

// 2. Officer
val officer_df_init = expandStruct(
  general_df_init1, "Officer", Seq("Crash_ID")
).withColumn("ArchDateTime", current_timestamp())

// 3. Location
val location_df_init = expandStruct(
  general_df_init1, "Location", Seq("Crash_ID")
).withColumn("ArchDateTime", current_timestamp())

// 4. CommercialData
val commercialdata_df_init = expandStruct(
  general_df_init1, "CommercialData", Seq("Crash_ID")
).withColumn("ArchDateTime", current_timestamp())

// 5. Vehicles
val vehicles_df_init1 = expandArray(
  df.withColumn("Crash_ID", col("General.CrashDocumentNumber")),
  "Vehicles", Seq("Crash_ID"), "Vehicles_Id"
)
val vehicles_df_init = vehicles_df_init1
  .drop("CrashEvents", "ImpactAreas", "CommercialVehicleData", "Owner", "Driver", "Passengers")
  .withColumn("ArchDateTime", current_timestamp())

// 6. CrashEvents
val crashevents_df_init = expandStruct(
  vehicles_df_init1, "CrashEvents", Seq("Crash_ID", "Vehicles_Id")
).withColumn("ArchDateTime", current_timestamp())

// 7. ImpactAreas
val impactareas_df_init1 = renumberIds(
  expandStruct(vehicles_df_init1, "ImpactAreas", Seq("Crash_ID", "Vehicles_Id")),
  "ImpactAreas_Id", "Vehicles_Id"
)
val impactareas_df_init = impactareas_df_init1.drop("ImpactAreaTypes")
  .withColumn("ArchDateTime", current_timestamp())

// 8. ImpactAreaTypes
val impactareatypes_df_init = renumberIds(
  expandArray(impactareas_df_init1, "ImpactAreaTypes",
    Seq("Crash_ID", "Vehicles_Id", "ImpactAreas_Id"), "ImpactAreaTypes_Id"),
  "ImpactAreaTypes_Id", "Vehicles_Id", "ImpactAreaTypes_Id"
).withColumn("ArchDateTime", current_timestamp())

// 9. CommercialVehicleData
val commercialvehicledata_df_init = expandStruct(
  vehicles_df_init1, "CommercialVehicleData", Seq("Crash_ID", "Vehicles_Id")
).withColumn("ArchDateTime", current_timestamp())

// 10. Owner
val owner_df_init = expandStruct(
  vehicles_df_init1, "Owner", Seq("Crash_ID", "Vehicles_Id")
).withColumn("ArchDateTime", current_timestamp())

// 11. Driver
val driver_df_init1 = renumberIds(
  expandStruct(vehicles_df_init1, "Driver", Seq("Crash_ID", "Vehicles_Id")),
  "Driver_Id", "Vehicles_Id"
)
val driver_df_init = driver_df_init1.drop("LicenseClasses", "CommercialEndorsements")
  .withColumn("ArchDateTime", current_timestamp())

// 12. LicenseClasses
val licenseclasses_df_init = renumberIds(
  expandArray(driver_df_init1, "LicenseClasses",
    Seq("Crash_ID", "Vehicles_Id", "Driver_Id"), "LicenseClasses_Id"),
  "LicenseClasses_Id", "Vehicles_Id", "LicenseClasses_Id"
).withColumn("ArchDateTime", current_timestamp())

// 13. CommercialEndorsements
val commercialendorsements_df_init = renumberIds(
  expandArray(driver_df_init1, "CommercialEndorsements",
    Seq("Crash_ID", "Vehicles_Id", "Driver_Id"), "CommercialEndorsements_Id"),
  "CommercialEndorsements_Id", "Vehicles_Id", "CommercialEndorsements_Id"
).withColumn("ArchDateTime", current_timestamp())

// 14. Passengers
val passengers_df_init = renumberIds(
  expandArray(vehicles_df_init1, "Passengers",
    Seq("Crash_ID", "Vehicles_Id"), "Passengers_Id"),
  "Passengers_Id", "Vehicles_Id", "Passengers_Id"
).withColumn("ArchDateTime", current_timestamp())

// 15. Pedestrians
val pedestrians_df_init = expandArray(
  df.withColumn("Crash_ID", col("General.CrashDocumentNumber")),
  "Pedestrians", Seq("Crash_ID"), "Pedestrians_Id"
).withColumn("ArchDateTime", current_timestamp())

//display(general_df_init)
//display(officer_df_init)
//display(location_df_init)
//display(commercialdata_df_init)
//display(vehicles_df_init)
//display(crashevents_df_init)
//display(impactareas_df_init)
//display(impactareatypes_df_init)
//display(commercialvehicledata_df_init)
//display(owner_df_init)
//display(driver_df_init)
//display(licenseclasses_df_init)
//display(commercialendorsements_df_init)
//display(passengers_df_init)
//display(pedestrians_df_init)
