from pyspark.sql import SparkSession, functions as F
spark = (SparkSession.builder.appName("verif-fmt").master("spark://spark-master:7077")
         .config("spark.ui.showConsoleProgress", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
clients = spark.read.parquet("/work/resultats/clients")
ca_total = clients.agg(F.sum("ca")).collect()[0][0]
(clients.groupBy("segment")
 .agg(F.count("*").alias("nb_clients"),
      F.sum("ca").cast("decimal(14,2)").alias("ca"),
      F.round(F.avg("ca"), 2).alias("ca_moyen"))
 .withColumn("part_ca_%", F.round(100 * F.col("ca") / F.lit(ca_total), 1))
 .orderBy("segment").show(truncate=False))
(clients.groupBy("categorie_dominante")
 .agg(F.count("*").alias("nb_clients"), F.sum("ca").cast("decimal(14,2)").alias("ca"))
 .orderBy(F.desc("nb_clients")).show(truncate=False))
