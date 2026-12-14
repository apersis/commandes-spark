from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window

spark = (SparkSession.builder.appName("explo1").master("spark://spark-master:7077").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
DATA = "/work/data"

s_gps = T.StructType([
    T.StructField("timestamp", T.TimestampType()), T.StructField("livreur_id", T.StringType()),
    T.StructField("lon", T.DoubleType()), T.StructField("lat", T.DoubleType()),
    T.StructField("vitesse_kmh", T.DoubleType()), T.StructField("dans_vehicule", T.BooleanType()),
    T.StructField("charge_kg", T.DoubleType())])

gps = (spark.read.csv(f"{DATA}/vehicules/*/*.csv", header=True, schema=s_gps)
       .withColumn("vehicule_id", F.regexp_extract(F.input_file_name(), r"vehicules/([^/]+)/", 1))
       .withColumn("jour", F.to_date("timestamp")))
gps.cache()
print("gps rows", gps.count())
print("vehicules", gps.select("vehicule_id").distinct().count())
print("livreurs", gps.select("livreur_id").distinct().count())
gps.show(3)

w = Window.partitionBy("vehicule_id", "jour").orderBy("timestamp")
bornes = (gps.withColumn("rn", F.row_number().over(w))
            .withColumn("rn_desc", F.row_number().over(Window.partitionBy("vehicule_id","jour").orderBy(F.col("timestamp").desc())))
            .filter((F.col("rn")==1) | (F.col("rn_desc")==1))
            .withColumn("role", F.when(F.col("rn")==1, "premier").otherwise("dernier"))
            .select("vehicule_id","jour","role","lon","lat"))
bornes.cache()
print("bornes", bornes.count())
print("journees (vehicule,jour)", gps.select("vehicule_id","jour").distinct().count())

cells = (bornes.withColumn("rlon", F.round("lon",2)).withColumn("rlat", F.round("lat",2))
         .groupBy("rlon","rlat").count().orderBy(F.col("count").desc()))
print("nb cellules distinctes:", cells.count())
cells.show(25, False)
