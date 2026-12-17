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

# Welcome to your new notebook
# Type here in the cell editor to add code!
from pyspark.sql import functions as F

rail = spark.table("rail")
# row = rail.agg({"dateKey": "min"},{"dateKey": "max)"}).collect()[0]

rail.select([F.min("dateKey"), F.max("dateKey")]).show()





# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

plant = spark.table("plant")
# row = rail.agg({"dateKey": "min"},{"dateKey": "max)"}).collect()[0]

plant.select([F.min("dateKey"), F.max("dateKey")]).show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

rail_weekly = spark.table("rail_weekly")
# row = rail.agg({"dateKey": "min"},{"dateKey": "max)"}).collect()[0]

display(rail_weekly.select([F.min("WeekStart"), F.max("WeekStart")]))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import  functions as F

display(F.expr("percentile_approx(500, 0.5, 10000)"))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import SparkSession
from pyspark.sql.functions import percentile_approx

# Initialize Spark session
spark = SparkSession.builder.appName("PercentileApproxExample").getOrCreate()

# Sample DataFrame
data = [(1, 500), (2, 500), (3, 500), (4, 500), (5, 500)]
columns = ["id", "value"]
df = spark.createDataFrame(data, columns)

# Calculate approximate percentiles (25th, 50th, and 75th)
result = df.select(percentile_approx("value", 0.5, 10000).alias("percentiles"))
result.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
