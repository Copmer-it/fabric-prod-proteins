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

# MARKDOWN ********************

# **This IS NOT USED - kept only for historic reasons**

# CELL ********************

from pyspark.sql.types import StructType, StructField, StringType, DecimalType, DateType
from pyspark.sql import functions as F

# Create schema for better read...especially the date-column. That's a huge headache if there's no schema

schema = StructType([
    StructField("DATE", DateType(), True),
    StructField("La Crosse – Minneapolis", DecimalType(18, 3), True),
    StructField("Dubuque – Genoa", DecimalType(18, 3), True),
    StructField("Keithsburg – Savanna", DecimalType(18, 3), True),
    StructField("Meyer Light – Meekers Landing", DecimalType(18, 3), True),
    StructField("Winfield – Canton", DecimalType(18, 3), True),
    StructField("Birds Point – Buffalo Island", DecimalType(18, 3), True),
    StructField("Chicago", DecimalType(18, 3), True),
    StructField("Lockport - Lemont", DecimalType(18, 3), True),
    StructField("Seneca – Joliet", DecimalType(18, 3), True),
    StructField("Chillicothe – Marseilles", DecimalType(18, 3), True),
    StructField("Kingston Mines – Peoria", DecimalType(18, 3), True),
    StructField("Hardin – Havana", DecimalType(18, 3), True),
    StructField("Cape Girardeau –Grafton", DecimalType(18, 3), True),
    StructField("Madison – Silver Grove", DecimalType(18, 3), True),
    StructField("Louisville - Jeffersonville", DecimalType(18, 3), True),
    StructField("Owensboro", DecimalType(18, 3), True),
    StructField("Paducah – Warrick", DecimalType(18, 3), True),
    StructField("Linda – Cairo", DecimalType(18, 3), True),
    StructField("Tiptonville", DecimalType(18, 3), True),
    StructField("Heloise – Caruthersville", DecimalType(18, 3), True),
    StructField("Richardson Landing – Huffman Landing", DecimalType(18, 3), True),
    StructField("Memphis - West Memphis", DecimalType(18, 3), True),
    StructField("Friars Point – Helena", DecimalType(18, 3), True),
    StructField("Desoto Landing – Hurricane Point", DecimalType(18, 3), True),
    StructField("Yellowbend", DecimalType(18, 3), True),
    StructField("Letsworth – Greenville", DecimalType(18, 3), True),
])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": false,
# META   "editable": true
# META }

# CELL ********************

import re

# Function to correct columnnames, clean spaces etc

def clean_column(c):
    c = c.strip()
    c = re.sub(r"[–—−]", "-", c)
    c = re.sub(r"\s*-\s*", "-", c)
    c = re.sub(r"\s+", "_", c)
    c = re.sub(r"[^A-Za-z0-9_-]", "", c)
    
    return c

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import requests
from pathlib import Path
from datetime import datetime

current_time = datetime.now()
current_time_str = current_time.strftime('%Y%m%d')
current_time_year = current_time.strftime('%Y')

url = "https://www.ams.usda.gov/sites/default/files/media/GTRFigure10Table9.xlsx"


# Fabric Lakehouse Files path (works in most Fabric notebooks)
out_path = Path(f"/lakehouse/default/Files/Barge/{current_time_year}/{current_time_str}/GTRFigure10Table9.xlsx") # Path("/lakehouse/default/Files/GTRFigure10Table9.xlsx")
out_path.parent.mkdir(parents=True, exist_ok=True)
read_path = f"Files/Barge/{current_time_year}/{current_time_str}/GTRFigure10Table9.xlsx"

r = requests.get(url, timeout=60)
r.raise_for_status()

out_path.write_bytes(r.content)
print(f"Saved to: {out_path}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Read the downloaded barge-file

# path = "Files/Barge/GTRFigure10Table9.xlsx"

df = (
    spark.read.format("excel")
    .option("nullValue",None)
    .option("header", "true")
    .option("inferSchema", "false")
    .option("dataAddress", "'Per Ton Rates'!A4")
    .schema(schema)
    .load(read_path)
)

df = df.toDF(*[clean_column(c) for c in df.columns])


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Pivot the data so we get records in stead of columns

date_col = "DATE"
value_cols = [c for c in df.columns if c != date_col]

df_long = (
    df.select(
        F.col(date_col),
        F.explode(
            F.create_map(*sum([[F.lit(c), F.col(c)] for c in value_cols], []))
        ).alias("city", "value")
    )
    .where(F.col("value").isNotNull())  # optional
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Save the data in the Lakehouse

df_long.write.mode("overwrite").format("delta").option("mergeSchema", "True").saveAsTable("Barge")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC create table stateCityRiver
# MAGIC (
# MAGIC     state varchar(100),
# MAGIC     city varchar(100),
# MAGIC     river varchar(100),
# MAGIC     stateShort varchar(3)
# MAGIC )


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC INSERT INTO stateCityRiver (state, city, river, stateShort)
# MAGIC VALUES('Iowa','Dubuque-Genoa','Upper Mississippi',''),
# MAGIC ('Iowa','Meyer_Light-Meekers_Landing','Upper Mississippi','IA'),
# MAGIC ('Iowa','Keithsburg-Savanna','Upper Mississippi','IA'),
# MAGIC ('NOTUSED','Tiptonville','Lower Mississippi',''),
# MAGIC ('NOTUSED','Heloise-Caruthersville','Lower Mississippi',''),
# MAGIC ('NOTUSED','Desoto_Landing-Hurricane_Point','Lower Mississippi',''),
# MAGIC ('NOTUSED','Richardson_Landing-Huffman_Landing','Lower Mississippi',''),
# MAGIC ('Indiana','Owensboro','Ohio','IN'),
# MAGIC ('NOTUSED','Yellowbend','Lower Mississippi',''),
# MAGIC ('Illinois','Seneca-Joliet','Illinois','IL'),
# MAGIC ('Iowa','Winfield-Canton','Upper Mississippi','IA'),
# MAGIC ('Missouri','Cape_Girardeau-Grafton','St. Louis','MO'),
# MAGIC ('Illinois','Chillicothe-Marseilles','Illinois','IL'),
# MAGIC ('Illinois','Chicago','Illinois','IL'),
# MAGIC ('Illinois','Hardin-Havana','Illinois','IL'),
# MAGIC ('NOTUSED','Letsworth-Greenville','Lower Mississippi',''),
# MAGIC ('NOTUSED','Memphis-West_Memphis','Lower Mississippi',''),
# MAGIC ('Indiana','Louisville-Jeffersonville','Ohio','IN'),
# MAGIC ('Indiana','Paducah-Warrick','Ohio','IN'),
# MAGIC ('Indiana','Madison-Silver_Grove','Ohio','IN'),
# MAGIC ('NOTUSED','Linda-Cairo','Lower Mississippi',''),
# MAGIC ('Illinois','Lockport-Lemont','Illinois','IL'),
# MAGIC ('NOTUSED','Birds_Point-Buffalo_Island','Upper Mississippi',''),
# MAGIC ('NOTUSED','Friars_Point-Helena','Lower Mississippi',''),
# MAGIC ('Illinois','Kingston_Mines-Peoria','Illinois','IL'),
# MAGIC ('Minnesota','La_Crosse-Minneapolis','Upper Mississippi','MN'),
# MAGIC ('Wisconsin','La_Crosse-Minneapolis','Upper Mississippi','WI')


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

from pyspark.sql import functions as F
from datetime import datetime

start = F.to_date(F.lit("2000-01-01"))
end   = F.to_date(F.lit("2030-12-31"))

cal = (
    spark.range(1)
    .select(F.explode(F.sequence(start, end, F.expr("interval 1 day"))).alias("Date"))
    .withColumn("Year", F.year("Date"))
    .withColumn("Month", F.month("Date"))
    .withColumn("Day", F.dayofmonth("Date"))
    .withColumn("DayOfWeek", F.dayofweek("Date"))  # 1=Sun..7=Sat
    .withColumn("DayName", F.date_format("Date", "EEEE"))
    .withColumn("IsWeekend", F.col("DayOfWeek").isin(1,7))
    .withColumn("MonthName", F.date_format("Date", "MMMM"))
    .withColumn("YearMonth", F.date_format("Date", "yyyy-MM"))
    .withColumn("QuarterNumber", F.quarter("Date"))
    .withColumn("ISOWeek", F.weekofyear("Date"))
    .withColumn("YearQuarter", F.concat(F.to_str("Year") , F.lit("Q"), F.to_str("QuarterNumber")))
    
    
)

# der skal laves en uge for årene

# display(cal.head(20))
# cal.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("calendar")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

from pyspark.sql.types import StructType, StructField, IntegerType
from datetime import datetime
from pyspark.sql.functions import col, udf, weekofyear, date_sub, next_day, date_add, desc

def get_iso_year(dt):
    return dt.isocalendar()[0]


iso_year_udf = udf(get_iso_year, IntegerType())

cal_udf = (
    cal.withColumn("year_iso_calendar", iso_year_udf(col("Date")))
    .withColumn("Week", F.concat(F.to_str("year_iso_calendar"), F.lit("W"), F.to_str("ISOWeek")))
    .withColumn("WeekStart", date_sub(next_day(col("Date"), "Mon"), 7))
    .withColumn("WeekEnd", date_add(col("WeekStart"), 6))
)

#  display(cal_udf.filter(col("Year") == 2025).sort(desc("Date")))
cal_udf.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable("calendar")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC create table states
# MAGIC (
# MAGIC     stateShort varchar(3),
# MAGIC     state varchar(100),
# MAGIC     included int,
# MAGIC     region varchar(30)
# MAGIC )


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC INSERT INTO states (stateShort, state, included,region)
# MAGIC VALUES('AL','Alabama','0',''),
# MAGIC ('AK','Alaska','0',''),
# MAGIC ('AZ','Arizona','0',''),
# MAGIC ('AR','Arkansas','0',''),
# MAGIC ('CA','California','0',''),
# MAGIC ('CO','Colorado','0',''),
# MAGIC ('CT','Connecticut','0',''),
# MAGIC ('DE','Delaware','0',''),
# MAGIC ('FL','Florida','0',''),
# MAGIC ('GA','Georgia','0',''),
# MAGIC ('HI','Hawaii','0',''),
# MAGIC ('ID','Idaho','0',''),
# MAGIC ('IL','Illinois','1','GreatLakes'),
# MAGIC ('IN','Indiana','1','GreatLakes'),
# MAGIC ('IA','Iowa','1','UpperMidwest'),
# MAGIC ('KS','Kansas','1','Central'),
# MAGIC ('KY','Kentucky','0',''),
# MAGIC ('LA','Louisiana','0',''),
# MAGIC ('ME','Maine','0',''),
# MAGIC ('MD','Maryland','0',''),
# MAGIC ('MA','Massachusetts','0',''),
# MAGIC ('MI','Michigan','1','GreatLakes'),
# MAGIC ('MN','Minnesota','1','UpperMidwest'),
# MAGIC ('MS','Mississippi','0',''),
# MAGIC ('MO','Missouri','1','Central'),
# MAGIC ('MT','Montana','0',''),
# MAGIC ('NE','Nebraska','1','Central'),
# MAGIC ('NV','Nevada','0',''),
# MAGIC ('NH','New Hampshire','0',''),
# MAGIC ('NJ','New Jersey','0',''),
# MAGIC ('NM','New Mexico','0',''),
# MAGIC ('NY','New York','0',''),
# MAGIC ('NC','North Carolina','0',''),
# MAGIC ('ND','North Dakota','0',''),
# MAGIC ('OH','Ohio','1','GreatLakes'),
# MAGIC ('OK','Oklahoma','0',''),
# MAGIC ('OR','Oregon','0',''),
# MAGIC ('PA','Pennsylvania','0',''),
# MAGIC ('RI','Rhode Island','0',''),
# MAGIC ('SC','South Carolina','0',''),
# MAGIC ('SD','South Dakota','1','UpperMidwest'),
# MAGIC ('TN','Tennessee','0',''),
# MAGIC ('TX','Texas','0',''),
# MAGIC ('UT','Utah','0',''),
# MAGIC ('VT','Vermont','0',''),
# MAGIC ('VA','Virginia','0',''),
# MAGIC ('WA','Washington','0',''),
# MAGIC ('WV','West Virginia','0',''),
# MAGIC ('WI','Wisconsin','1','UpperMidwest'),
# MAGIC ('WY','Wyoming','0','')


# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }
