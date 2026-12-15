// Reusable function to expand nested arrays
def expandArray(
    source: DataFrame,
    arrayName: String,
    keys: Seq[String],
    idName: String
): DataFrame = {

  val tmp = source.select(
    (keys.map(col) :+
      posexplode(col(arrayName)).as(Seq("pos", "Item"))): _*
  )
  .filter(col("Item").isNotNull)

  val ids = keys.map(col) :+
    (col("pos") + 1).alias(idName)

  tmp.schema("Item").dataType match {

    case _: StructType =>
      tmp.select((ids :+ col("Item.*")): _*)

    case StringType if arrayName == "Witnesses" =>
      val jsonStrings = tmp
        .filter(trim(col("Item")).startsWith("{"))
        .select("Item")
        .as[String]

      if (jsonStrings.take(1).nonEmpty) {
        val schema = spark.read.json(jsonStrings).schema

        tmp.select(
          (ids :+
            from_json(col("Item"), schema).alias("Parsed")): _*
        ).select(
          (keys.map(col) :+
            col(idName) :+
            col("Parsed.*")): _*
        )
      } else {
        tmp.select((ids :+ col("Item").alias(arrayName)): _*)
      }

    case _ =>
      tmp.select((ids :+ col("Item").alias(arrayName)): _*)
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


// 1. Crash
val crash_df_init = df
  .drop("Units", "Witnesses")
  .withColumn("Crash_ID", col("DocumentNumber"))
  .withColumn("ArchDateTime", current_timestamp())

// 2. Units
val units_df_init1 = expandArray(
  df
  .withColumnRenamed("DocumentNumber", "Crash_ID")
  .withColumn("ArchDateTime", current_timestamp()),
  "Units", Seq("Crash_ID"), "Units_Id"
)
val units_df_init = units_df_init1.drop("People", "DamagedAreas", "SequenceOfEvents").withColumn("ArchDateTime", current_timestamp())

// 3. Witnesses
val witnesses_df_init1 = expandArray(
  df
  .withColumnRenamed("DocumentNumber", "Crash_ID")
  .withColumn("ArchDateTime", current_timestamp()),
  "Witnesses", Seq("Crash_ID"), "Witness_Id"
)
val witnesses_df_init = witnesses_df_init1.drop("Witnesses").withColumn("ArchDateTime", current_timestamp())

// 4. DamagedAreas
val damagedareas_df_init1 = renumberIds(
  expandArray(units_df_init1, "DamagedAreas",
    Seq("Crash_ID", "Units_Id"), "DamagedAreas_Id"),
  "DamagedAreas_Id", "Units_Id", "DamagedAreas_Id"
)
val damagedareas_df_init = damagedareas_df_init1.withColumn("ArchDateTime", current_timestamp())

// 5. SequenceOfEvents
val sequenceofevents_df_init1 = renumberIds(
  expandArray(units_df_init1, "SequenceOfEvents",
    Seq("Crash_ID", "Units_Id"), "SequenceOfEvents_Id"),
  "SequenceOfEvents_Id", "Units_Id", "SequenceOfEvents_Id"
)
val sequenceofevents_df_init = sequenceofevents_df_init1.withColumn("ArchDateTime", current_timestamp())

// 6. People - assign final People_Id first
val people_df_init1 = renumberIds(
  expandArray(units_df_init1, "People",
    Seq("Crash_ID", "Units_Id"), "People_Id"),
  "People_Id", "Units_Id", "People_Id"
)
val people_df_init = people_df_init1.drop("Endorsements", "Restriction", "DrugTestResult").withColumn("ArchDateTime", current_timestamp())

// 7. Endorsements - inherit correct People_Id
val endorsements_df_init1 = renumberIds(
  expandArray(people_df_init1, "Endorsements",
    Seq("Crash_ID", "Units_Id", "People_Id"),
    "Endorsements_Id"),
  "Endorsements_Id",
  "People_Id", "Endorsements_Id"
)
val endorsements_df_init = endorsements_df_init1.withColumn("ArchDateTime", current_timestamp())

// 8. Restrictions - inherit correct People_Id
val restrictions_df_init1 = renumberIds(
  expandArray(people_df_init1, "Restriction",
    Seq("Crash_ID", "Units_Id", "People_Id"),
    "Restriction_Id"),
  "Restriction_Id",
  "People_Id", "Restriction_Id"
)
val restrictions_df_init = restrictions_df_init1.withColumn("ArchDateTime", current_timestamp())

// 9. DrugTestResult - inherit correct People_Id
val drugtestresult_df_init1 = renumberIds(
  expandArray(people_df_init1, "DrugTestResult",
    Seq("Crash_ID", "Units_Id", "People_Id"),
    "DrugTestResult_Id"),
  "DrugTestResult_Id",
  "People_Id", "DrugTestResult_Id"
)
val drugtestresult_df_init = drugtestresult_df_init1.withColumn("ArchDateTime", current_timestamp())

//display(crash_df_init)
//display(units_df_init)
//display(witnesses_df_init)
//display(damagedareas_df_init)
//display(sequenceofevents_df_init)
//display(people_df_init)
//display(endorsements_df_init)
//display(restrictions_df_init)
//display(drugtestresult_df_init)

