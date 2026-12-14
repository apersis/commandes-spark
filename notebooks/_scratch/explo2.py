from pyspark.sql import SparkSession, functions as F, types as T
spark = (SparkSession.builder.appName("explo2").master("spark://spark-master:7077")
         .config("spark.ui.showConsoleProgress", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
s = T.StructType([T.StructField("commande_id",T.StringType()),T.StructField("client_id",T.StringType()),
    T.StructField("horodatage",T.TimestampType()),T.StructField("evenement",T.StringType()),
    T.StructField("livreur_id",T.StringType()),T.StructField("detail",T.StringType())])
j = spark.read.csv("/work/data/commandes.csv", header=True, schema=s).cache()
print("rows", j.count())
j.groupBy("evenement").count().orderBy(F.desc("count")).show()
print("--- nulls par evenement")
j.groupBy("evenement").agg(
    F.sum(F.col("client_id").isNull().cast("int")).alias("client_null"),
    F.sum(F.col("livreur_id").isNull().cast("int")).alias("livreur_null"),
    F.sum(F.col("detail").isNull().cast("int")).alias("detail_null")).show()
print("--- exemples echec")
j.filter(F.col("evenement")=="echec").select("commande_id","client_id","horodatage","livreur_id","detail").show(5, False)
print("--- motifs echec")
j.filter(F.col("evenement")=="echec").groupBy("detail").count().orderBy(F.desc("count")).show(20, False)
print("--- exemples livree")
j.filter(F.col("evenement")=="livree").show(3, False)
print("--- plusieurs livree par commande ?")
j.filter(F.col("evenement")=="livree").groupBy("commande_id").count().groupBy("count").count().orderBy("count").show()
print("--- commandes distinctes / clients")
print("commande_id distincts:", j.select("commande_id").distinct().count())
print("evt commande:", j.filter(F.col("evenement")=="commande").count())
print("clients:", j.select("client_id").distinct().count())
print("livreurs journal:", j.filter(F.col("livreur_id").isNotNull()).select("livreur_id").distinct().count())
print("plage:", j.agg(F.min("horodatage"), F.max("horodatage")).collect())
