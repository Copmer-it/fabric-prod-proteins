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
from pyspark.sql.functions import col, when, lit
import pandas as pd
import requests
from pyspark.sql.window import Window

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

RAIL_BASE = "https://agtransport.usda.gov/resource/3az4-jkr6.json"

state_map = spark.table("states")
state_inc = state_map.filter("included=1").select("stateShort").orderBy("stateShort").rdd.flatMap(lambda x:x).collect()
state_list = ','.join([f"'{s}'" for s in state_inc])
rail_ext = f"?$where=origin_state IN ({state_list})&$limit=5000&$order=date DESC"

# Added timeout to request 20260624
response = requests.get(f"{RAIL_BASE}{rail_ext}", timeout=120)
data_json = response.json() 

df = pd.DataFrame(data_json)
df_r = spark.createDataFrame(df)
df_r = df_r.withColumn(
    "dateKey",
    F.to_date(F.col("date"), "yyyy-MM-dd'T'HH:mm:ss.SSS")
)

df_r = df_r.withColumn("corridor",
                        when(col("destination").like('%Houston%'), 'Texas Gulf')
                        .when(col("destination").like('%Ama, LA%') | col("destination").like('%Convent, LA%'), 'LA')
                        .when(col("destination").like('%Reserve, LA%'), 'LA')
                        .when(col("destination").like('%Chesapeake, VA%'), 'Chesapeake')
                        .when(col("destination").like('%Mobile, AL%'), 'Mobile')
                        .otherwise('Other')
                        )
df_r = df_r.withColumn("tariff_per_metric_ton", col("tariff_per_metric_ton").cast(DecimalType(precision=18, scale=3)))
df_r = df_r.withColumn("tariff_fsc_per_metric_ton", col("tariff_fsc_per_metric_ton").cast(DecimalType(precision=18, scale=3)))
df_r = df_r.withColumn("Tariff_metric_ton", col("tariff_per_metric_ton") + col("tariff_fsc_per_metric_ton"))
df_r = df_r.withColumn("stateCorridor", F.concat(col("origin_state"), lit(" - "), col("corridor") ))

rail_with_priority = (
    df_r.withColumn(
        "OwnershipPriority",
        F.when(F.col("car_ownership") == "Private", 1)
         .when(F.col("car_ownership") == "Railroad/Private", 2)
         .when(F.col("car_ownership") == "Railroad", 3)
         .otherwise(99)
    )
)

w = Window.partitionBy(
    "dateKey",
    "origin_state",
    "corridor"
).orderBy(
    F.col("OwnershipPriority").asc(),
    F.col("tariff_metric_ton").asc(),
    F.col("railroad").asc()
)

# Keep only best row
rail_preferred = (
    rail_with_priority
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

# display(rail_preferred)

rail_preferred.write.mode("overwrite").format("delta").option("overwriteSchema", "True").saveAsTable("Rail")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
import requests

TRUCK_BASE = "https://agtransport.usda.gov/resource/fxkn-2w9c.json"

def fetch_socrata_all(base_url: str, limit: int = 50000):
    """
    Fetch all rows from a Socrata endpoint using $limit / $offset paging.
    Returns a Python list[dict].
    """
    all_rows = []
    offset = 0

    while True:
        params = {"$limit": limit, "$offset": offset}
        r = requests.get(base_url, params=params, timeout=60)
        r.raise_for_status()
        batch = r.json()

        if not batch:
            break

        all_rows.extend(batch)
        offset += limit

    return all_rows

# 1) Pull all rows
rows = fetch_socrata_all(TRUCK_BASE, limit=50000)

# 2) Create Spark DF directly from list-of-dicts
df_t = spark.createDataFrame(rows)

# 3) Split distance like "123 miles" -> "123"
df_t = df_t.withColumn(
    "distance",
    F.split(F.col("distance"), " ")[0]
) #.drop()  # (don’t drop here yet unless you know what you want gone)

# If you want to drop the original 'distance' string and keep numeric, do:
df_t = df_t.withColumn("distance", F.col("distance").cast("int"))

# 4) Parse date string to date
df_t = df_t.withColumn(
    "dateKey",
    F.to_date(F.col("date"), "yyyy-MM-dd'T'HH:mm:ss.SSS")
)

# 5) Cast rate_mile_truckload to Decimal
# (safe: handles commas too if they ever appear)
df_t = df_t.withColumn(
    "rate_mile_truckload",
    F.col("rate_mile_trukload").cast(DecimalType(18, 3)) # cast("string"), ",", ".").
)

df_td = df_t.drop("rate_mile_trukload")

# display(df_t)

# 6) Write to Delta
df_td.write.mode("overwrite").format("delta").option("mergeSchema", "true").saveAsTable("Truck")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests
from requests.auth import HTTPBasicAuth

# --- CONFIG ---
API_KEY = "J5v4ZF527NXT8UVQW8Q1uxWsVbWHmHP+"
PLANT_BASE = "https://marsapi.ams.usda.gov/services/v1.2/reports/3618"

params = {
    "q": "commodity=Distillers Grain", # ;report_begin_date=02/09/2026
     "allSections": "true"
}

# --- REQUEST ---
req = requests.get(
    PLANT_BASE,
    params=params,
    auth=HTTPBasicAuth(API_KEY, "")  # API key as username, blank password
)

resp = requests.get(PLANT_BASE, params=params, auth=HTTPBasicAuth(API_KEY, ""))
resp.raise_for_status()
sections = resp.json()

detail = next((s for s in sections if s.get("reportSection") == "Report Detail"), None)
if not detail:
    raise RuntimeError("No 'Report Detail' section returned")

rows = detail.get("results", [])
print("Detail rows:", len(rows))

# filter variety client-side
dried10 = [r for r in rows if r.get("variety") == "Dried 10%"]
print("Dried 10% rows:", len(dried10))
# print(dried10[0] if dried10 else "No matches")
# display(dried10)

df_tmp = pd.DataFrame(dried10)
df_p = spark.createDataFrame(df_tmp)
df_p = df_p.withColumn("dateKey", F.to_date(F.col("report_begin_date"), "MM/dd/yyyy"))

df_p.write.mode("overwrite").format("delta").option("mergeSchema", "True").saveAsTable("Plant")

# display(df_p)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# This code is not used as we get barge-rates from another source
# But it's kept just in case

BARGE_BASE = 'https://agtransport.usda.gov/resource/deqi-uken.json'

    
barge_response = requests.get(f"{BARGE_BASE}")
barge_data_json = barge_response.json()
df_t =  pd.DataFrame(barge_data_json)
# df_t[['dist','measure']] = df_t.distance.str.split(' ', expand=True)
# df_new = df_t.drop(columns=['distance','measure'])
# df_new.rename(columns={"dist": "distance"}, inplace=True)

b_df = spark.createDataFrame(df_t)
# b_df.show()
b_df.write.mode("overwrite").format("delta").option("mergeSchema", "True").saveAsTable("Barge")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }
