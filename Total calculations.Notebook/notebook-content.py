# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "eaef0938-24d3-446a-97b9-1935c286910b",
# META       "default_lakehouse_name": "Railway_Data",
# META       "default_lakehouse_workspace_id": "3bdb4003-e290-43cd-8576-47c0416a0051",
# META       "known_lakehouses": [
# META         {
# META           "id": "eaef0938-24d3-446a-97b9-1935c286910b"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Imports

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Helper functions

def add_week_columns(df: DataFrame, date_col: str) -> DataFrame:
    """
    Add WeekStart, WeekEnd, and WeekAnchorDate based on a date column.

    WeekStart = Monday
    WeekEnd = Sunday
    WeekAnchorDate = Thursday (used for ISO-like period assignment)
    """
    return (
        df
        .withColumn(date_col, F.to_date(F.col(date_col)))
        .withColumn("WeekStart", F.date_sub(F.next_day(F.col(date_col), "Mon"), 7))
        .withColumn("WeekEnd", F.date_add(F.col("WeekStart"), 6))
        .withColumn("WeekAnchorDate", F.date_add(F.col("WeekStart"), 3))
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def add_valid_to(
    df: DataFrame,
    partition_cols: list[str],
    valid_from_col: str = "ValidFrom",
    fallback_end_date: str | None = None
) -> DataFrame:
    if partition_cols:
        w = Window.partitionBy(*partition_cols).orderBy(F.col(valid_from_col))
    else:
        w = Window.orderBy(F.col(valid_from_col))

    return (
        df
        .withColumn(valid_from_col, F.to_date(F.col(valid_from_col)))
        .withColumn("NextValidFrom", F.lead(F.col(valid_from_col)).over(w))
        .withColumn(
            "ValidTo",
            F.when(
                F.col("NextValidFrom").isNotNull(),
                F.date_sub(F.col("NextValidFrom"), 1)
            ).otherwise(F.lit(fallback_end_date).cast("date"))
        )
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def expand_periods_to_weeks(
    period_df: DataFrame,
    calendar_df: DataFrame,
    valid_from_col: str = "ValidFrom",
    valid_to_col: str = "ValidTo"
) -> DataFrame:
    """
    Expand period-based rows to weekly rows using WeekAnchorDate.

    The calendar dataframe must contain:
    - WeekStart
    - WeekEnd
    - WeekAnchorDate
    - optionally Week
    """
    calendar_cols = [c for c in ["WeekStart", "WeekEnd", "WeekAnchorDate", "Week"] if c in calendar_df.columns]

    cal = calendar_df.select(*calendar_cols).dropDuplicates()

    return (
        period_df.alias("p")
        .join(
            cal.alias("c"),
            (
                (F.col("c.WeekAnchorDate") >= F.col(f"p.{valid_from_col}")) &
                (F.col("c.WeekAnchorDate") <= F.col(f"p.{valid_to_col}"))
            ),
            "inner"
        )
        .drop(F.col("c.WeekAnchorDate"))
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def add_week_label(df: DataFrame) -> DataFrame:
    """
    Add ISO-like week label based on WeekAnchorDate or WeekStart.
    Expects WeekStart to already exist.
    """
    base = (
        df
        .withColumn("WeekAnchorDate", F.date_add(F.col("WeekStart"), 3))
        .withColumn("ISOYear", F.year(F.col("WeekAnchorDate")))
        .withColumn("ISOWeek", F.weekofyear(F.col("WeekAnchorDate")))
        .withColumn(
            "Week",
            F.concat(
                F.col("ISOYear").cast("string"),
                F.lit("W"),
                F.lpad(F.col("ISOWeek").cast("string"), 2, "0")
            )
        )
    )

    return base

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def select_and_rename(df: DataFrame, mapping: dict[str, str]) -> DataFrame:
    """
    Select columns and rename them in one go.

    Example:
        mapping = {
            "dateKey": "ValidFrom",
            "origin_state": "StateShort",
            "corridor": "Port",
            "Tariff_metric_ton": "RailRate"
        }
    """
    return df.select(
        *[F.col(src).alias(dst) for src, dst in mapping.items()]
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

calendar_df = spark.table("calendar")

calendar_df = calendar_df.withColumn("WeekAnchorDate", F.date_add(
        F.date_sub(F.next_day(F.col("Date"), "Mon"), 7),
        3
    )
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Example:
plant_raw_df = spark.table("plant")

plant_weekly_df = (
    select_and_rename(
        plant_raw_df,
        {
            "dateKey": "Date",
            "trade_loc": "State",
            "Price": "Price"
        }
    )
    .withColumn("Date", F.to_date("Date"))
    .transform(lambda df: add_week_columns(df, "Date"))
    .drop("Date")
    .dropDuplicates(["State", "WeekStart"])
)

# If your calendar already exists and you want to bring in the week label from there:
plant_weekly_df = (
    plant_weekly_df.alias("p")
    .join(
        calendar_df.select("WeekStart", "WeekEnd", "Week").dropDuplicates().alias("c"),
        on="WeekStart",
        how="left"
    )
    .select(
        F.col("p.State"),
        F.col("p.Price"),
        F.col("p.WeekStart"),
        F.col("c.WeekEnd"),
        F.col("c.Week")
    )
)

# display(plant_weekly_df.orderBy("State", "WeekStart"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Example:
truck_raw_df = spark.table("truck")

# Get a fallback end date from the calendar
max_week_start = (
    calendar_df
    .agg(F.max("WeekStart").alias("MaxWeekStart"))
    .collect()[0]["MaxWeekStart"]
)

# 1. Keep only the relevant rows
truck_filtered_df = (
    truck_raw_df
    .filter(F.col("distance").isin(25, 100))
)

# Optional: if you want to keep only one region explicitly
truck_filtered_df = truck_filtered_df.filter(F.col("region") == "North Central")

# 2. Standardize columns
truck_base_df = (
    truck_filtered_df
    .select(
        F.to_date(F.col("date")).alias("ValidFrom"),
        F.col("distance").cast("int").alias("distance"),
        F.col("rate_mile_truckload").cast("double").alias("Rate")
    )
)

# 3. Pivot distance bands into columns
truck_pivot_df = (
    truck_base_df
    .groupBy("ValidFrom")
    .pivot("distance", [25, 100])
    .agg(F.first("Rate"))
    .withColumnRenamed("25", "Rate25")
    .withColumnRenamed("100", "Rate100")
)

# 4. Calculate 75-mile truck rate
truck_rate75_df = (
    truck_pivot_df
    .withColumn(
        "TruckRate75",
        F.when(
            F.col("Rate25").isNotNull() & F.col("Rate100").isNotNull(),
            F.col("Rate25") + ((F.lit(75) - F.lit(25)) / (F.lit(100) - F.lit(25))) * (F.col("Rate100") - F.col("Rate25"))
        ).otherwise(F.lit(None).cast("double"))
    )
)

# 5. Add ValidTo
truck_period_df = add_valid_to(
    truck_rate75_df,
    partition_cols=[],
    valid_from_col="ValidFrom",
    fallback_end_date=str(max_week_start)
)

# 6. Expand to weeks
truck_weekly_df = (
    expand_periods_to_weeks(
        truck_period_df,
        calendar_df,
        valid_from_col="ValidFrom",
        valid_to_col="ValidTo"
    )
    .select(
        "WeekStart",
        "WeekEnd",
        "Week",
        "TruckRate75"
    )
    .dropDuplicates(["WeekStart"])
    .orderBy("WeekStart")
)

# display(truck_weekly_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Example:
barge_raw_df = spark.table("barge")

# Get fallback end date from calendar
max_week_start = (
    calendar_df
    .agg(F.max("WeekStart").alias("MaxWeekStart"))
    .collect()[0]["MaxWeekStart"]
)

# 1. Standardize columns
barge_base_df = (
    barge_raw_df
    .select(
        F.col("city").alias("City"),
        F.to_date(F.col("date")).alias("ValidFrom"),
        F.col("value").cast("double").alias("BargeRate")
    )
    .filter(F.col("BargeRate").isNotNull())
)

# 2. Add ValidTo per City
barge_period_df = add_valid_to(
    barge_base_df,
    partition_cols=["City"],
    valid_from_col="ValidFrom",
    fallback_end_date=str(max_week_start)
)

# 3. Expand to weekly rows using calendar + anchor logic
barge_weekly_df = (
    expand_periods_to_weeks(
        barge_period_df,
        calendar_df,
        valid_from_col="ValidFrom",
        valid_to_col="ValidTo"
    )
    .select(
        "City",
        "WeekStart",
        "WeekEnd",
        "Week",
        "BargeRate"
    )
    .dropDuplicates(["City", "WeekStart"])
    .orderBy("City", "WeekStart")
)

# display(barge_weekly_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# One row per city per week?
barge_weekly_df.groupBy("City", "WeekStart").count().filter("count > 1").show()

# Any missing rates?
barge_weekly_df.filter(F.col("BargeRate").isNull()).show()

# Timeline per city
display(
    barge_weekly_df
    .filter(F.col("City") == "Chicago")
    .orderBy("WeekStart")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

from pyspark.sql import functions as F

statecityriver_df = spark.table("statecityriver")

state_river_barge_weekly_df = (
    statecityriver_df
    .filter(F.col("state") != "NOTUSED")
    .select(
        F.col("state").alias("State"),
        F.col("city").alias("City"),
        F.col("river").alias("River")
    )
    .dropDuplicates(["State", "City", "River"])
    .join(
        barge_weekly_df.select("City", "WeekStart", "WeekEnd", "Week", "BargeRate"),
        on="City",
        how="left"
    )
    .filter(F.col("BargeRate").isNotNull())
    .groupBy(
        "State",
        "River",
        "WeekStart",
        "WeekEnd",
        "Week"
    )
    .agg(
        F.expr("percentile_approx(BargeRate, 0.5)").alias("BargeRate"),
        F.count("City").alias("CityCount")
    )
    .orderBy("State", "River", "WeekStart")
)

# display(state_river_barge_weekly_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# (
#     state_river_barge_weekly_df
#     .groupBy("State", "River", "WeekStart")
#     .count()
#     .filter(F.col("count") > 1)
#     .show()
# )
# 
# display(
#     state_river_barge_weekly_df
#     .filter(F.col("State") == "Iowa")
#     .orderBy("River", "WeekStart")
# )

display(
    state_river_barge_weekly_df
    .select("State", "River", "WeekStart", "CityCount", "BargeRate")
    .orderBy("State", "River", "WeekStart")
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

from pyspark.sql import functions as F

truck_barge_weekly_df = (
    plant_weekly_df.alias("p")
    .join(
        truck_weekly_df.alias("t"),
        F.col("p.WeekStart") == F.col("t.WeekStart"),
        "left"
    )
    .join(
        state_river_barge_weekly_df.alias("b"),
        (
            (F.col("p.State") == F.col("b.State")) &
            (F.col("p.WeekStart") == F.col("b.WeekStart"))
        ),
        "left"
    )
    .select(
        F.col("p.State"),
        F.col("b.River"),
        F.col("p.WeekStart"),
        F.col("p.WeekEnd"),
        F.col("p.Week"),
        F.col("p.Price"),
        F.col("t.TruckRate75"),
        F.col("b.BargeRate"),
        F.col("b.CityCount")
    )
    .withColumn("Mode", F.lit("TruckBarge"))
    .dropDuplicates(["State", "River", "WeekStart"])
    .orderBy("State", "River", "WeekStart")
)

(
    truck_barge_weekly_df
    .write
    .mode("overwrite")
    .option("mergeSchema", "true")
    .saveAsTable("truck_barge_weekly")
)

# display(truck_barge_weekly_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# (
#     truck_barge_weekly_df
#     .groupBy("State", "River", "WeekStart")
#     .count()
#     .filter(F.col("count") > 1)
#     .show()
# )
# 

truck_barge_weekly_df.filter(F.col("BargeRate").isNull()).count()




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************



display(truck_barge_weekly_df.select('City').distinct().collect())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

from pyspark.sql import functions as F

# Example:
rail_raw_df = spark.table("rail")
statemap_df = spark.table("states")

# Get fallback end date
max_week_start = (
    calendar_df
    .agg(F.max("WeekStart").alias("MaxWeekStart"))
    .collect()[0]["MaxWeekStart"]
)

rail_raw_df = rail_raw_df.filter(F.col("rn")==1)

# 1. Select and clean columns
rail_base_df = (
    rail_raw_df
    .select(
        F.to_date(F.col("dateKey")).alias("ValidFrom"),
        F.col("origin_state").alias("StateShort"),
        F.col("corridor").alias("Corridor"),
        F.col("tariff_metric_ton").cast("double").alias("RailRate")
    )
    .filter(F.col("RailRate").isNotNull())
)

# 2. Map state short → full state
rail_mapped_df = (
    rail_base_df.alias("r")
    .join(
        statemap_df.alias("s"),
        F.col("r.StateShort") == F.col("s.StateShort"),
        "left"
    )
    .select(
        F.col("s.State"),
        F.col("r.StateShort"),
        F.col("r.Corridor"),
        F.col("r.ValidFrom"),
        F.col("r.RailRate"),
        F.col("s.region")
    )
)

# 3. Add ValidTo (per State + Corridor)
rail_period_df = add_valid_to(
    rail_mapped_df,
    partition_cols=["State", "Corridor"],
    valid_from_col="ValidFrom",
    fallback_end_date=str(max_week_start)
)

# 4. Expand to weekly rows
rail_weekly_df = (
    expand_periods_to_weeks(
        rail_period_df,
        calendar_df,
        valid_from_col="ValidFrom",
        valid_to_col="ValidTo"
    )
    .select(
        "State",
        "Corridor",
        "WeekStart",
        "WeekEnd",
        "Week",
        "RailRate",
        "region"
    )
    .dropDuplicates(["State", "Corridor", "WeekStart"])
    .orderBy("State", "Corridor", "WeekStart")
)

regional_rates_df = (
    rail_weekly_df
    .groupBy("region", "Corridor", "WeekStart")
    .agg(F.first("WeekEnd", ignorenulls=True).alias("WeekEnd"),
        F.first("Week", ignorenulls=True).alias("Week"),
        F.expr("percentile_approx(RailRate, 0.5, 10000)").alias("RegionalRate"))
)


# (
#     rail_weekly_df
#     .write
#     .mode("overwrite")
#     .option("mergeSchema", "true")
#     .saveAsTable("rail_weekly")
# )

# display(regional_rates_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

missing_routes_data = [
    ("Michigan", "Texas Gulf"),
    ("South Dakota", "Texas Gulf")
]

missing_routes = spark.createDataFrame(
    missing_routes_data,
    ["State", "Corridor"]
)

missing_routes_with_region = (
    missing_routes.alias("m")
    .join(
        statemap_df.alias("s"),
        on="State",
        how="left"
    )
)

regional_fallback_routes = (
    missing_routes_with_region.alias("m")
    .join(
        regional_rates_df.alias("r"),
        on=[
            F.col("m.region") == F.col("r.region"),
            F.col("m.Corridor") == F.col("r.Corridor")
        ],
        how="left"
    )
    .select(
        F.col("m.State").alias("State"),
        F.col("m.Corridor").alias("Corridor"),
        F.col("r.WeekStart").alias("WeekStart"),
        F.col("r.WeekEnd").alias("WeekEnd"),
        F.col("r.Week").alias("Week"),
        F.col("r.RegionalRate").alias("RailRate"),
        F.col("m.region").alias("region")
    )
    .withColumn("RateSource", F.lit("Interpolated"))
).filter("WeekStart is not NULL")

observed_rail = (
    rail_weekly_df
    .withColumn("RateSource", F.lit("Observed"))
    .select(
        "State",
        "Corridor",
        "WeekStart",
        "WeekEnd",
        "Week",
        "RailRate",
        "region",
        "RateSource"
    )
)

rail_weekly_completed = (
    observed_rail
    .unionByName(regional_fallback_routes)
)

# display(rail_weekly_completed.filter("RateSource = 'Interpolated'"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

plant_prepared = (
    plant_weekly_df
    .withColumnRenamed("Price", "PlantPrice")
)

rail_prepared = (
    rail_weekly_completed
    .dropDuplicates(["State", "Corridor", "WeekStart"])
)

rail_option_weekly = (
    plant_prepared.alias("p")
    .join(
        rail_prepared.alias("r"),
        on=["State", "WeekStart"],
        how="left"
    )
#    .withColumn("Mode", F.lit("Rail"))
    .filter(~F.col("Corridor").isin("Other", "Corridor"))
    .select(
        F.col("State"),
        F.col("Corridor"),
        F.col("WeekStart"),
        F.col("p.WeekEnd").alias("WeekEnd"),
        F.col("p.Week").alias("Week"),
        F.col("PlantPrice"),
        F.col("RailRate"),
        F.col("RateSource")
    )
)

(
    rail_option_weekly
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("rail_weekly")
)

# display(rail_option_weekly)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# -----------------------------
# 1. Truck + Barge -> long format
# -----------------------------

truck_barge_long_df = (
    truck_barge_weekly_df
    .select(
        F.col("State"),
        F.col("river").alias("Corridor"),
        F.col("WeekStart"),
        F.col("Week"),
        F.lit("Truck+Barge").alias("Mode"),
        F.lit("Plant").alias("Component"),
        F.col("Price").cast("double").alias("Value")
    )

    .unionByName(
        truck_barge_weekly_df.select(
            F.col("State"),
            F.col("river").alias("Corridor"),
            F.col("WeekStart"),
            F.col("Week"),
            F.lit("Truck+Barge").alias("Mode"),
            F.lit("Truck").alias("Component"),
            F.col("TruckRate75").cast("double").alias("Value")
        )
    )

    .unionByName(
        truck_barge_weekly_df.select(
            F.col("State"),
            F.col("river").alias("Corridor"),
            F.col("WeekStart"),
            F.col("Week"),
            F.lit("Truck+Barge").alias("Mode"),
            F.lit("Barge").alias("Component"),
            F.col("BargeRate").cast("double").alias("Value")
        )
    )
)

# -----------------------------
# 2. Rail -> long format
# -----------------------------

rail_long_df = (
    rail_option_weekly
    .select(
        F.col("State"),
        F.col("Corridor"),
        F.col("WeekStart"),
        F.col("Week"),
        F.lit("Rail").alias("Mode"),
        F.lit("Plant").alias("Component"),
        F.col("PlantPrice").cast("double").alias("Value")
    )

    .unionByName(
        rail_option_weekly.select(
            F.col("State"),
            F.col("Corridor"),
            F.col("WeekStart"),
            F.col("Week"),
            F.lit("Rail").alias("Mode"),
            F.lit("Rail").alias("Component"),
            F.col("RailRate").cast("double").alias("Value")
        )
    )
)

# -----------------------------
# 3. Combine both modes
# -----------------------------

transport_options_weekly_df = (
    truck_barge_long_df
    .unionByName(rail_long_df)
    .filter(F.col("Value").isNotNull())
)

transport_options_weekly_df = transport_options_weekly_df.withColumn("StateCorridor", F.concat(F.col("State") , F.lit(" - ") , F.col("Corridor")))


# Optional sort
transport_options_weekly_df = (
    transport_options_weekly_df
    .orderBy("State", "Corridor", "WeekStart", "Mode", "Component")
)



# Optional display
# display(transport_options_weekly_df)

transport_options_weekly_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("all_weekly")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
