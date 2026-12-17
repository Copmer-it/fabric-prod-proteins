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

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
from pyspark.sql.functions import col, when
import pandas as pd
import requests
from pyspark.sql.window import Window

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!
# RAIL_BASE = "https://agtransport.usda.gov/resource/3az4-jkr6.json"
RAIL_BASE = "https://agtransport.usda.gov/resource/idbx-qf4w.json"

state_map = spark.table("states")
state_inc = state_map.filter("included=1").select("stateShort").orderBy("stateShort").rdd.flatMap(lambda x:x).collect()
state_list = ','.join([f"'{s}'" for s in state_inc])
rail_ext = f"?$where=origin_state IN ({state_list})&$limit=5000&$order=date DESC"

response = requests.get(f"{RAIL_BASE}{rail_ext}")
data_json = response.json() 

df = pd.DataFrame(data_json)
df_r = spark.createDataFrame(df)
df_r = df_r.withColumn(
    "dateKey",
    F.to_date(F.col("date"), "yyyy-MM-dd'T'HH:mm:ss.SSS")
)

df_r = df_r.withColumn("corridor",
                        when(col("destination_city").like('%Houston%'), 'Texas Gulf')
                        .when(col("destination_city").like('%Ama, LA%') | col("destination_city").like('%Convent, LA%'), 'LA')
                        .when(col("destination_city").like('%Reserve, LA%'), 'LA')
                        .when(col("destination_city").like('%Chesapeake, VA%'), 'Chesapeake')
                        .when(col("destination_city").like('%Mobile, AL%'), 'Mobile')
                        .otherwise('Other')
                        )
df_r = df_r.withColumn("tariff_per_metric_ton", col("tariff_mt").cast(DecimalType(precision=18, scale=3)))
df_r = df_r.withColumn("tariff_fsc_per_metric_ton", col("tariffplusfsc_mt").cast(DecimalType(precision=18, scale=3)))
df_r = df_r.withColumn("Tariff_metric_ton", col("tariff_per_metric_ton") + col("tariff_fsc_per_metric_ton"))

# rail_with_priority = (
#    df_r.withColumn(
#        "OwnershipPriority",
#        F.when(F.col("car_ownership") == "Private", 1)
#         .when(F.col("car_ownership") == "Railroad/Private", 2)
#         .when(F.col("car_ownership") == "Railroad", 3)
#         .otherwise(99)
#    )
#)

w = Window.partitionBy(
    "dateKey",
    "origin_state",
    "corridor"
).orderBy(
#    F.col("OwnershipPriority").asc(),
    F.col("tariff_metric_ton").asc(),
    F.col("railroad").asc()
)

# Keep only best row
rail_preferred = (
    df_r # rail_with_priority
    .withColumn("rn", F.row_number().over(w))
#    .filter(F.col("rn") == 1)
#    .drop('rn', 'OwnershipPriority')
#    .drop("rn")
#    .drop("OwnershipPriority")
)

# rail_base = (
#     rail_preferred.alias("r")
#     .join(
#         state_map.alias("s"),
#         F.col("r.origin_state") == F.col("s.StateShort"),
#         how="left"
#     )
# )

# rail_base = rail_base.filter(F.col("corridor")!='Other')

display(rail_preferred)

# rail_preferred.write.mode("overwrite").format("delta").option("overwriteSchema", "True").saveAsTable("X_Rail")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
