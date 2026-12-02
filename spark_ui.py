"""Corre las consultas del proyecto y deja la Spark UI abierta en http://localhost:4040"""
import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = (SparkSession.builder.master("local[4]").appName("DataFrames-UI")
         .config("spark.ui.port", "4040").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
df = spark.read.csv("DATOS/pdi_sales.csv", header=True, inferSchema=True, sep=";") \
          .withColumn("Country", trim("Country")).cache()
df.count()
df.groupBy("Country").agg(sum("Revenue").alias("total")).orderBy(desc("total")).show()
df.filter((col("Country") == "Germany") & (col("Units") > 1)).count()
df.withColumn("Anio", year(to_date("Date", "M/d/yyyy"))).groupBy("Anio").avg("Revenue").show(20)
df.groupBy("Country").count().explain()
print("Spark UI lista en http://localhost:4040 (Jobs, Stages, Storage, SQL)", flush=True)
while True:
    time.sleep(60)
