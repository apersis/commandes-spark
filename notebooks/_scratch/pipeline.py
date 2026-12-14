# === CELL 6 ===
schema_produits = T.StructType([
    T.StructField("produit_id", T.StringType()),
    T.StructField("nom", T.StringType()),
    T.StructField("categorie", T.StringType()),
    T.StructField("sous_categorie", T.StringType()),
    T.StructField("prix", T.DoubleType()),
    T.StructField("poids_kg", T.DoubleType()),
])

# Le journal des commandes est brut : on le nomme `journal`, car `commandes`
# designera la table construite en 3.2 (une ligne par commande).
schema_journal = T.StructType([
    T.StructField("commande_id", T.StringType()),
    T.StructField("client_id", T.StringType()),
    T.StructField("horodatage", T.TimestampType()),
    T.StructField("evenement", T.StringType()),
    T.StructField("livreur_id", T.StringType()),
    T.StructField("detail", T.StringType()),
])

schema_communes = T.StructType([
    T.StructField("commune", T.StringType()),
    T.StructField("code_postal", T.StringType()),   # string : un code postal n'est pas un nombre
    T.StructField("lon", T.DoubleType()),
    T.StructField("lat", T.DoubleType()),
])

schema_gps = T.StructType([
    T.StructField("timestamp", T.TimestampType()),
    T.StructField("livreur_id", T.StringType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("vitesse_kmh", T.DoubleType()),
    T.StructField("dans_vehicule", T.BooleanType()),
    T.StructField("charge_kg", T.DoubleType()),
])

produits = spark.read.csv(f"{DATA}/produits.csv", header=True, schema=schema_produits).cache()
journal  = spark.read.csv(f"{DATA}/commandes.csv", header=True, schema=schema_journal).cache()
communes = spark.read.csv(f"{DATA}/communes.csv", header=True, schema=schema_communes).cache()
# tous les vehicules, tous les mois, en une seule lecture
gps = spark.read.csv(f"{DATA}/vehicules/*/*.csv", header=True, schema=schema_gps)

for nom, df in [("produits", produits), ("journal", journal), ("communes", communes), ("gps", gps)]:
    print(f"{nom:10s} {df.count():>9,} lignes")

# === CELL 8 ===
# Le chemin ressemble a file:///work/data/vehicules/V18/2025-10.csv
gps = (gps
       .withColumn("vehicule_id", F.regexp_extract(F.input_file_name(), r"vehicules/([^/]+)/", 1))
       .withColumn("jour", F.to_date("timestamp"))
       .cache())

print(f"{gps.count():,} points GPS")
gps.show(5)

# === CELL 11 ===
resume = journal.agg(
    F.countDistinct("commande_id").alias("commandes"),
    F.countDistinct("client_id").alias("clients"),
    F.countDistinct("livreur_id").alias("livreurs"),
)
resume = resume.withColumn("vehicules", F.lit(gps.select("vehicule_id").distinct().count()))
resume.show()

# === CELL 13 ===
journal.groupBy("evenement").count().orderBy(F.desc("count")).show()

# === CELL 15 ===
chargements = (journal.filter(F.col("evenement") == "chargee")
               .groupBy("commande_id").count().withColumnRenamed("count", "nb_chargee"))

# left join : les commandes jamais chargees comptent pour 0
nb_chargee = (journal.filter(F.col("evenement") == "commande").select("commande_id")
              .join(chargements, "commande_id", "left")
              .fillna({"nb_chargee": 0}))

(nb_chargee.groupBy("nb_chargee").count()
 .orderBy("nb_chargee")
 .withColumnRenamed("count", "nb_commandes")
 .show())

# === CELL 17 ===
w_vie = Window.partitionBy("commande_id").orderBy("horodatage")

precedents = (journal
              .withColumn("precedent", F.lag("evenement").over(w_vie))
              .filter(F.col("evenement") == "chargee"))

(precedents.groupBy("precedent").count()
 .orderBy(F.desc("count"))
 .show())

# === CELL 20 ===
etat = journal.groupBy("commande_id").agg(
    F.max((F.col("evenement") == "livree").cast("int")).alias("a_livree"),
    F.max((F.col("evenement") == "retour").cast("int")).alias("a_retour"),
)

(etat.withColumn("statut",
                 F.when(F.col("a_livree") == 1, "livree")
                  .when(F.col("a_retour") == 1, "abandonnee (retour)")
                  .otherwise("en cours"))
     .groupBy("statut").count()
     .orderBy(F.desc("count"))
     .show())

# === CELL 23 ===
# detail = "P0037x5|P0063x1|..."  ->  une ligne par produit
lignes = (journal.filter(F.col("evenement") == "commande")
          .select("commande_id", "client_id", "horodatage",
                  F.explode(F.split("detail", r"\|")).alias("item"))
          .withColumn("produit_id", F.split("item", "x").getItem(0))
          .withColumn("quantite", F.split("item", "x").getItem(1).cast("int"))
          .drop("item"))

print(f"{lignes.count():,} lignes de commande")
lignes.show(5)

# === CELL 25 ===
lignes = (lignes.join(produits, "produit_id")
          .withColumn("montant", F.round(F.col("quantite") * F.col("prix"), 2))
          .cache())

commandes = (lignes.groupBy("commande_id", "client_id", "horodatage")
             .agg(F.round(F.sum("montant"), 2).alias("montant"),
                  F.round(F.sum(F.col("quantite") * F.col("poids_kg")), 3).alias("poids_kg"),
                  F.count("*").alias("nb_lignes"))
             .cache())

print(f"lignes    : {lignes.count():,}")
print(f"commandes : {commandes.count():,}")
commandes.show(5)

# === CELL 28 ===
w_jour = Window.partitionBy("vehicule_id", "jour")

bornes = (gps
          .withColumn("rang_debut", F.row_number().over(w_jour.orderBy("timestamp")))
          .withColumn("rang_fin",   F.row_number().over(w_jour.orderBy(F.desc("timestamp"))))
          .filter((F.col("rang_debut") == 1) | (F.col("rang_fin") == 1))
          .withColumn("borne", F.when(F.col("rang_debut") == 1, "premier").otherwise("dernier"))
          .select("vehicule_id", "jour", "borne", "lon", "lat")
          .cache())

positions = (bornes
             .withColumn("lon_arr", F.round("lon", 2))
             .withColumn("lat_arr", F.round("lat", 2))
             .groupBy("lon_arr", "lat_arr").count()
             .orderBy(F.desc("count")))

positions.show()
print(f"{positions.count()} positions arrondies distinctes -> {positions.count()} entrepots")

# === CELL 30 ===
# Position de l'entrepot = moyenne des premiers points de la journee ; E1, E2... par longitude croissante.
cellules = (bornes.filter(F.col("borne") == "premier")
            .withColumn("lon_arr", F.round("lon", 2))
            .withColumn("lat_arr", F.round("lat", 2)))

entrepots = (cellules.groupBy("lon_arr", "lat_arr")
             .agg(F.avg("lon").alias("lon"), F.avg("lat").alias("lat"))
             .orderBy("lon"))

entrepots = (entrepots
             .withColumn("entrepot", F.concat(F.lit("E"), F.row_number().over(Window.orderBy("lon"))))
             .select("entrepot", "lon", "lat")
             .cache())

entrepots.show()

# Chaque vehicule est rattache a l'entrepot ou il demarre le plus souvent sa journee.
depart = (cellules.join(entrepots.withColumnRenamed("lon", "e_lon").withColumnRenamed("lat", "e_lat"),
                        (F.round("e_lon", 2) == F.col("lon_arr")) & (F.round("e_lat", 2) == F.col("lat_arr")))
          .groupBy("vehicule_id", "entrepot").count())

vehicule_entrepot = (depart
                     .withColumn("rang", F.row_number().over(
                         Window.partitionBy("vehicule_id").orderBy(F.desc("count"))))
                     .filter(F.col("rang") == 1)
                     .select("vehicule_id", "entrepot")
                     .cache())

(vehicule_entrepot.groupBy("entrepot").count()
 .withColumnRenamed("count", "nb_vehicules")
 .orderBy("entrepot").show())

# === CELL 33 ===
w_livreur = Window.partitionBy("livreur_id", "jour").orderBy("timestamp")

gps = gps.withColumn(
    "changement",
    F.when(F.lag("dans_vehicule").over(w_livreur) & (~F.col("dans_vehicule")), 1).otherwise(0))

(gps.filter((F.col("changement") == 1) & (F.col("livreur_id") == "L001")
            & (F.col("jour") == F.lit("2025-01-06").cast("date")))
    .select("timestamp", "vehicule_id", "lon", "lat", "dans_vehicule", "charge_kg", "changement")
    .orderBy("timestamp")
    .show(50, False))

# === CELL 35 ===
gps = gps.withColumn(
    "numero_livraison",
    F.sum("changement").over(w_livreur.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
gps = gps.cache()

(gps.filter((F.col("livreur_id") == "L001") & (F.col("jour") == F.lit("2025-01-06").cast("date"))
            & (~F.col("dans_vehicule")))
    .groupBy("numero_livraison")
    .agg(F.min("timestamp").alias("debut"),
         F.max("timestamp").alias("fin"),
         F.count("*").alias("minutes_a_pied"))
    .orderBy("numero_livraison")
    .show(50, False))

# === CELL 37 ===
livraisons = (gps.filter(~F.col("dans_vehicule"))
              .groupBy("livreur_id", "jour", "numero_livraison")
              .agg(F.first("vehicule_id").alias("vehicule_id"),
                   F.min("timestamp").alias("debut"),
                   F.max("timestamp").alias("fin"),
                   F.count("*").alias("duree_min"),
                   F.avg("lon").alias("lon"),
                   F.avg("lat").alias("lat"))
              .cache())

print(f"{livraisons.count():,} periodes a pied")
livraisons.orderBy("livreur_id", "jour", "numero_livraison").show(5, False)

# === CELL 39 ===
evenements = (journal.filter(F.col("evenement").isin("livree", "echec"))
              .select(F.col("livreur_id").alias("ev_livreur"),
                      F.to_date("horodatage").alias("ev_jour"),
                      F.col("horodatage").alias("signature"),
                      "evenement", "commande_id", "client_id"))

# 1 minute de marge : les points GPS sont a la minute, les evenements a la seconde
livraisons_ev = (livraisons
                 .join(evenements,
                       (F.col("livreur_id") == F.col("ev_livreur"))
                       & (F.col("jour") == F.col("ev_jour"))
                       & (F.col("signature") >= F.expr("debut - INTERVAL 1 MINUTE"))
                       & (F.col("signature") <= F.expr("fin + INTERVAL 1 MINUTE")),
                       "left")
                 .drop("ev_livreur", "ev_jour")
                 .cache())

print(f"livraisons    : {livraisons.count():,}")
print(f"livraisons_ev : {livraisons_ev.count():,} lignes")
print(f"  dont rattachees a un evenement : {livraisons_ev.filter(F.col('signature').isNotNull()).count():,}")
livraisons_ev.orderBy("livreur_id", "jour", "numero_livraison").show(5, False)

# === CELL 41 ===
rattaches = (livraisons_ev.filter(F.col("signature").isNotNull())
             .select("commande_id", "evenement").distinct())

orphelins = evenements.join(rattaches, ["commande_id", "evenement"], "left_anti")

print(f"{orphelins.count():,} evenements rattaches a aucune livraison")
orphelins.groupBy("evenement").count().orderBy(F.desc("count")).show()
print("total des evenements livree/echec :", f"{evenements.count():,}")

# === CELL 43 ===
# distance de chaque periode a pied a l'entrepot le plus proche
proches = (livraisons_ev.select("livreur_id", "jour", "numero_livraison", "lon", "lat").distinct()
           .crossJoin(entrepots.select(F.col("lon").alias("e_lon"), F.col("lat").alias("e_lat")))
           .withColumn("d", haversine("lon", "lat", "e_lon", "e_lat"))
           .groupBy("livreur_id", "jour", "numero_livraison")
           .agg(F.min("d").alias("dist_entrepot_km")))

nb_ev = (livraisons_ev.groupBy("livreur_id", "jour", "numero_livraison")
         .agg(F.count("signature").alias("nb_evenements")))

livraisons_ev = (livraisons_ev
                 .join(nb_ev, ["livreur_id", "jour", "numero_livraison"])
                 .join(proches, ["livreur_id", "jour", "numero_livraison"])
                 .withColumn("type",
                             F.when(F.col("nb_evenements") > 0, "livraison")
                              .when(F.col("dist_entrepot_km") < 0.3, "entrepot")
                              .otherwise("pause"))
                 .cache())

# une ligne par livraison (et non par evenement) pour ces statistiques
(livraisons_ev.select("livreur_id", "jour", "numero_livraison", "type", "duree_min", "debut").distinct()
 .groupBy("type")
 .agg(F.count("*").alias("nb_livraisons"),
      F.round(F.avg("duree_min"), 1).alias("duree_moy_min"),
      F.round(F.avg(F.hour("debut") + F.minute("debut") / 60.0), 2).alias("heure_moy_debut"))
 .orderBy(F.desc("nb_livraisons"))
 .show())

# === CELL 45 ===
par_livraison = (livraisons_ev.filter(F.col("type") == "livraison")
                 .groupBy("livreur_id", "jour", "numero_livraison")
                 .agg(F.count("signature").alias("nb_evenements"),
                      F.countDistinct("client_id").alias("nb_clients")))

(par_livraison.groupBy("nb_evenements").count()
 .withColumnRenamed("count", "nb_livraisons")
 .orderBy("nb_evenements").show())

print("livraisons concernant au moins 2 clients differents :",
      f"{par_livraison.filter(F.col('nb_clients') >= 2).count():,}")

# === CELL 47 ===
w_ev = Window.partitionBy("livreur_id", "jour", "numero_livraison").orderBy("signature")

livraisons_ev = livraisons_ev.withColumn(
    "duree_ev_min",
    F.when(F.col("signature").isNotNull(),
           (F.unix_timestamp("signature")
            - F.unix_timestamp(F.coalesce(F.lag("signature").over(w_ev), F.col("debut")))) / 60.0))

(livraisons_ev.filter(F.col("signature").isNotNull())
 .groupBy("evenement")
 .agg(F.round(F.avg("duree_ev_min"), 2).alias("duree_moyenne_min"),
      F.count("*").alias("nb"))
 .orderBy(F.desc("nb")).show())

# === CELL 49 ===
par_livreur = (livraisons_ev.filter(F.col("signature").isNotNull())
               .groupBy("livreur_id")
               .agg(F.sum((F.col("evenement") == "livree").cast("int")).alias("signees"),
                    F.sum((F.col("evenement") == "echec").cast("int")).alias("echecs"),
                    F.countDistinct("jour").alias("jours_travailles"))
               .withColumn("signees_par_jour", F.round(F.col("signees") / F.col("jours_travailles"), 2))
               .cache())

par_livreur.orderBy(F.desc("signees_par_jour")).show(10)

# === CELL 52 ===
gps = gps.withColumn(
    "distance_km",
    F.coalesce(haversine(F.lag("lon").over(w_livreur), F.lag("lat").over(w_livreur),
                         F.col("lon"), F.col("lat")), F.lit(0.0))).cache()

gps.select("livreur_id", "jour", "timestamp", "lon", "lat", "vitesse_kmh", "distance_km").show(5)

# === CELL 54 ===
km_vehicule = (gps.groupBy("vehicule_id")
               .agg(F.round(F.sum("distance_km"), 1).alias("km"))
               .orderBy(F.desc("km")).cache())

km_vehicule.show(10)
print(f"total de la flotte : {km_vehicule.agg(F.sum('km')).collect()[0][0]:,.0f} km")

# === CELL 56 ===
(gps.groupBy("livreur_id")
 .agg(F.round(F.sum("distance_km"), 1).alias("km"))
 .orderBy(F.desc("km")).show(10))

# === CELL 58 ===
km_vehicule_jour = (gps.groupBy("vehicule_id", "jour")
                    .agg(F.sum("distance_km").alias("km")))

(km_vehicule_jour.join(vehicule_entrepot, "vehicule_id")
 .groupBy("entrepot")
 .agg(F.count("*").alias("vehicule_jours"),
      F.round(F.avg("km"), 1).alias("km_moyen_par_jour"))
 .orderBy("entrepot").show())

# === CELL 60 ===
km_livraison = (gps.groupBy("livreur_id", "jour", "numero_livraison")
                .agg(F.sum("distance_km").alias("distance_km")))

types = livraisons_ev.select("livreur_id", "jour", "numero_livraison", "type").distinct()

trajets = km_livraison.join(types, ["livreur_id", "jour", "numero_livraison"]).filter(F.col("type") == "livraison")

(trajets.agg(F.count("*").alias("nb"),
             F.round(F.avg("distance_km"), 3).alias("moyenne_km"),
             F.round(F.expr("percentile_approx(distance_km, 0.5)"), 3).alias("mediane_km"))
 .show())

# === CELL 63 ===
(commandes.withColumn("mois", F.date_format("horodatage", "yyyy-MM"))
 .groupBy("mois")
 .agg(F.round(F.sum("montant"), 2).alias("ca"), F.count("*").alias("nb_commandes"))
 .orderBy("mois").show(12))

# === CELL 65 ===
commandes.agg(F.round(F.avg("montant"), 2).alias("panier_moyen"),
              F.count("*").alias("nb_commandes")).show()

# === CELL 67 ===
commandes.agg(F.round(F.expr("percentile_approx(montant, 0.5)"), 2).alias("panier_median")).show()

# === CELL 69 ===
(lignes.groupBy("produit_id", "nom", "categorie")
 .agg(F.round(F.sum("montant"), 2).alias("ca"))
 .orderBy(F.desc("ca")).show(10, False))

# === CELL 71 ===
(lignes.groupBy("produit_id", "nom", "categorie")
 .agg(F.sum("quantite").alias("quantite"))
 .orderBy(F.desc("quantite")).show(10, False))

# === CELL 73 ===
(commandes.groupBy("client_id")
 .agg(F.round(F.sum("montant"), 2).alias("depense"), F.count("*").alias("nb_commandes"))
 .orderBy(F.desc("depense")).show(10))

# === CELL 75 ===
(commandes.groupBy("client_id")
 .agg(F.count("*").alias("nb_commandes"), F.round(F.sum("montant"), 2).alias("depense"))
 .orderBy(F.desc("nb_commandes")).show(10))

# === CELL 78 ===
signatures = (journal.filter(F.col("evenement") == "livree")
              .select("commande_id", F.col("horodatage").alias("signature")))

delais = (commandes.join(signatures, "commande_id")
          .withColumn("delai_jours", F.datediff(F.to_date("signature"), F.to_date("horodatage")))
          .cache())

(delais.groupBy("delai_jours").count()
 .withColumnRenamed("count", "nb_commandes")
 .orderBy("delai_jours").show(20))

# === CELL 80 ===
(commandes.join(signatures, "commande_id", "left")
 .withColumn("mois", F.date_format("horodatage", "yyyy-MM"))
 .withColumn("delai", F.datediff(F.to_date("signature"), F.to_date("horodatage")))
 .groupBy("mois")
 .agg(F.count("*").alias("commandes"),
      F.sum(F.col("delai").isNotNull().cast("int")).alias("livrees"),
      F.sum((F.col("delai") == 1).cast("int")).alias("lendemain"))
 .withColumn("part_lendemain_%", F.round(100 * F.col("lendemain") / F.col("commandes"), 1))
 .orderBy("mois").show(12))

# === CELL 82 ===
suivi = (journal.groupBy("commande_id")
         .agg(F.first("client_id").alias("client_id"),
              F.sum(F.col("evenement").isin("livree", "echec").cast("int")).alias("nb_tentatives"),
              F.sum((F.col("evenement") == "echec").cast("int")).alias("nb_echecs"),
              F.max((F.col("evenement") == "livree").cast("int")).alias("a_livree"),
              F.max((F.col("evenement") == "retour").cast("int")).alias("a_retour"))
         .withColumn("issue", F.when(F.col("a_livree") == 1, "livree")
                               .when(F.col("a_retour") == 1, "retour")
                               .otherwise("en cours"))
         .drop("a_livree", "a_retour")
         .cache())

print(f"{suivi.count():,} commandes suivies")
(suivi.groupBy("nb_tentatives").count()
 .withColumnRenamed("count", "nb_commandes").orderBy("nb_tentatives").show())
suivi.groupBy("issue").count().orderBy(F.desc("count")).show()

# === CELL 84 ===
(journal.filter(F.col("evenement") == "echec")
 .groupBy(F.col("detail").alias("motif")).count()
 .withColumnRenamed("count", "nb_echecs")
 .orderBy(F.desc("nb_echecs")).show())

# === CELL 86 ===
(suivi.groupBy("client_id")
 .agg(F.sum("nb_tentatives").alias("tentatives"), F.sum("nb_echecs").alias("echecs"))
 .filter(F.col("tentatives") >= 10)
 .withColumn("taux_echec_%", F.round(100 * F.col("echecs") / F.col("tentatives"), 1))
 .orderBy(F.desc("taux_echec_%"), F.desc("tentatives")).show(10))

# === CELL 89 ===
clients = (commandes.groupBy("client_id")
           .agg(F.count("*").alias("nb_commandes"),
                F.round(F.sum("montant"), 2).alias("ca"),
                F.round(F.avg("montant"), 2).alias("panier_moyen")))

print(f"{clients.count():,} clients")
clients.show(5)

# === CELL 91 ===
dates = (commandes.groupBy("client_id")
         .agg(F.min(F.to_date("horodatage")).alias("premiere_commande"),
              F.max(F.to_date("horodatage")).alias("derniere_commande")))

clients = clients.join(dates, "client_id")
clients.show(5)

# === CELL 93 ===
positions_clients = (livraisons_ev.filter(F.col("evenement") == "livree")
                     .groupBy("client_id")
                     .agg(F.avg("lon").alias("lon"), F.avg("lat").alias("lat")))

clients = clients.join(positions_clients, "client_id", "left").cache()

print("clients sans position :", clients.filter(F.col("lon").isNull()).count())
clients.show(5)

# === CELL 95 ===
plus_proche = (clients.select("client_id", "lon", "lat").filter(F.col("lon").isNotNull())
               .crossJoin(communes.select(F.col("commune"), F.col("code_postal"),
                                          F.col("lon").alias("c_lon"), F.col("lat").alias("c_lat")))
               .withColumn("d", haversine("lon", "lat", "c_lon", "c_lat"))
               .withColumn("rang", F.row_number().over(Window.partitionBy("client_id").orderBy("d")))
               .filter(F.col("rang") == 1)
               .select("client_id", "commune", "code_postal"))

clients = clients.join(plus_proche, "client_id", "left").cache()
clients.select("client_id", "lon", "lat", "commune", "code_postal").show(5)

# === CELL 97 ===
(commandes.join(clients.select("client_id", "commune", "code_postal"), "client_id")
 .groupBy("commune", "code_postal")
 .agg(F.count("*").alias("nb_commandes"), F.round(F.sum("montant"), 2).alias("ca"))
 .orderBy(F.desc("nb_commandes")).show(10, False))

# === CELL 99 ===
tentatives_client = (suivi.groupBy("client_id")
                     .agg(F.sum("nb_tentatives").alias("tentatives"),
                          F.sum("nb_echecs").alias("echecs")))

clients = (clients.join(tentatives_client, "client_id", "left")
           .withColumn("taux_echec", F.round(F.col("echecs") / F.col("tentatives"), 4)))
clients.select("client_id", "tentatives", "echecs", "taux_echec").show(5)

# === CELL 101 ===
par_categorie = (lignes.groupBy("client_id", "categorie")
                 .agg(F.sum("montant").alias("ca_categorie"))
                 .withColumn("rang", F.row_number().over(
                     Window.partitionBy("client_id").orderBy(F.desc("ca_categorie"))))
                 .filter(F.col("rang") == 1)
                 .select("client_id",
                         F.col("categorie").alias("categorie_dominante"),
                         "ca_categorie"))

clients = (clients.join(par_categorie, "client_id", "left")
           .withColumn("part_dominante", F.round(F.col("ca_categorie") / F.col("ca"), 4))
           .drop("ca_categorie")
           .cache())
clients.select("client_id", "ca", "categorie_dominante", "part_dominante").show(5)

# === CELL 103 ===
unites = lignes.groupBy("client_id").agg(F.round(F.avg("quantite"), 3).alias("unites_par_ligne"))
clients = clients.join(unites, "client_id", "left").cache()
clients.select("client_id", "unites_par_ligne").show(5)

# === CELL 105 ===
clients = clients.withColumn("segment",
                             F.when(F.col("ca") < 1000, "1. moins de 1 000")
                              .when(F.col("ca") < 5000, "2. 1 000 a 5 000")
                              .when(F.col("ca") < 20000, "3. 5 000 a 20 000")
                              .when(F.col("ca") < 50000, "4. 20 000 a 50 000")
                              .otherwise("5. 50 000 et plus")).cache()

ca_total = clients.agg(F.sum("ca")).collect()[0][0]

(clients.groupBy("segment")
 .agg(F.count("*").alias("nb_clients"),
      F.sum("ca").cast("decimal(14,2)").alias("ca"),
      F.round(F.avg("ca"), 2).alias("ca_moyen"))
 .withColumn("part_ca_%", F.round(100 * F.col("ca") / F.lit(ca_total), 1))
 .orderBy("segment").show(truncate=False))

# === CELL 109 ===
(clients.groupBy("categorie_dominante")
 .agg(F.count("*").alias("nb_clients"), F.sum("ca").cast("decimal(14,2)").alias("ca"))
 .orderBy(F.desc("nb_clients")).show(truncate=False))

# === CELL 111 ===
moyenne_unites = clients.agg(F.avg("unites_par_ligne")).collect()[0][0]
print(f"moyenne de unites_par_ligne : {moyenne_unites:.3f}")

(clients.withColumn("rapport_moyenne", F.round(F.col("unites_par_ligne") / F.lit(moyenne_unites), 2))
 .select("client_id", "unites_par_ligne", "rapport_moyenne", "ca", "categorie_dominante", "nb_commandes")
 .orderBy(F.desc("unites_par_ligne")).show(10, False))

# === CELL 107 ===
import matplotlib.pyplot as plt

nouveaux = (clients.groupBy(F.date_format("premiere_commande", "yyyy-MM").alias("mois"))
            .count().withColumnRenamed("count", "nouveaux_clients")
            .orderBy("mois"))
nouveaux.show(12)

pdf = nouveaux.toPandas()
fig, ax = plt.subplots(figsize=(10, 4))
ax.bar(pdf["mois"], pdf["nouveaux_clients"], color="#4C78A8")
ax.set_title("Nouveaux clients par mois (mois de la premiere commande)")
ax.set_xlabel("mois"); ax.set_ylabel("nouveaux clients")
plt.xticks(rotation=45); plt.tight_layout(); plt.show()

# === CELL 114 ===
import seaborn as sns

JOURS = ["Lundi", "Mardi", "Mercredi", "Jeudi", "Vendredi", "Samedi", "Dimanche"]

heat = (commandes
        .withColumn("jour_sem", ((F.dayofweek("horodatage") + 5) % 7) + 1)   # 1 = lundi
        .withColumn("heure", F.hour("horodatage"))
        .groupBy("jour_sem", "heure").count()
        .toPandas())

table = (heat.pivot(index="jour_sem", columns="heure", values="count")
             .reindex(range(1, 8)).fillna(0))
table.index = JOURS

fig, ax = plt.subplots(figsize=(14, 4))
sns.heatmap(table, cmap="YlGnBu", linewidths=.3, ax=ax, cbar_kws={"label": "commandes"})
ax.set_title("Commandes passees : jour de la semaine x heure")
ax.set_xlabel("heure"); ax.set_ylabel("")
plt.tight_layout(); plt.show()

# === CELL 116 ===
import json
import plotly.express as px

with open(f"{DATA}/communes.geojson", encoding="utf-8") as f:
    geo = json.load(f)

par_commune = (livraisons_ev.filter(F.col("evenement") == "livree")
               .join(clients.select("client_id", "commune"), "client_id")
               .groupBy("commune").count()
               .withColumnRenamed("count", "livraisons_signees")
               .toPandas())

fig = px.choropleth_mapbox(
    par_commune, geojson=geo, locations="commune", featureidkey="properties.commune",
    color="livraisons_signees", color_continuous_scale="YlOrRd",
    mapbox_style="carto-positron", zoom=9.2, center={"lat": 48.86, "lon": 2.35},
    opacity=0.75, height=650, title="Livraisons signees par commune")
fig.update_layout(margin={"r": 0, "t": 40, "l": 0, "b": 0})
fig.show()

# === CELL 118 ===
MOIS = ["Jan", "Fev", "Mar", "Avr", "Mai", "Juin", "Juil", "Aout", "Sep", "Oct", "Nov", "Dec"]

vitesse = (gps.filter(F.col("dans_vehicule") & (F.col("vitesse_kmh") > 0))
           .groupBy(F.month("timestamp").alias("mois"), F.hour("timestamp").alias("heure"))
           .agg(F.avg("vitesse_kmh").alias("vitesse"))
           .toPandas())

table_v = (vitesse.pivot(index="heure", columns="mois", values="vitesse")
                  .reindex(columns=range(1, 13)))
table_v.columns = MOIS

fig, ax = plt.subplots(figsize=(10, 7))
sns.heatmap(table_v, cmap="YlOrRd", annot=True, fmt=".0f", linewidths=.3, ax=ax,
            cbar_kws={"label": "km/h"})
ax.set_title("Vitesse moyenne en roulant : heure x mois")
ax.set_xlabel("mois"); ax.set_ylabel("heure")
plt.tight_layout(); plt.show()

# === CELL 120 ===
arbre = (lignes.groupBy("categorie", "sous_categorie")
         .agg(F.round(F.sum("montant"), 2).alias("ca"))
         .toPandas())

fig = px.treemap(arbre, path=[px.Constant("Total"), "categorie", "sous_categorie"],
                 values="ca", color="ca", color_continuous_scale="Blues",
                 title="Chiffre d'affaires : categorie -> sous-categorie", height=650)
fig.update_traces(textinfo="label+value+percent parent")
fig.show()

# === CELL 11.1 ===
tables = {"lignes": lignes, "commandes": commandes, "entrepots": entrepots,
          "vehicule_entrepot": vehicule_entrepot, "livraisons": livraisons,
          "livraisons_ev": livraisons_ev, "suivi": suivi, "clients": clients}

for nom, df in tables.items():
    (df.write.mode("overwrite").parquet(f"{RESULTATS}/{nom}"))
    print(f"{nom:20s} {df.count():>9,} lignes -> {RESULTATS}/{nom}")
