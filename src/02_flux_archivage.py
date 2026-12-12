"""INF6303 - Projet de session - Étape 2 : archiver le flux dans HDFS  [FOURNI, utilise le TODO 1]

Deux requêtes en continu, lancées par le même programme :
  1. ZONE BRUTE    : chaque message Kafka est écrit TEL QUEL (texte JSON + partition
                     + offset), en fichiers JSON, partitionnés par date de réception.
                     On ne perd jamais rien : on pourra toujours tout relire.
  2. ZONE NETTOYÉE : les messages sont lus avec le schéma explicite, nettoyés
                     (fonction nettoyer du module commun, TODO 1), puis écrits en
                     fichiers JSON, partitionnés par date de fin de course.

Lancement (dans le conteneur spark) :  spark-submit 02_flux_archivage.py
Laissez-le tourner pendant tout le projet (Ctrl+C pour l'arrêter).
Grâce aux checkpoints, une relance reprend exactement où l'arrêt avait eu lieu.
Interface Spark : http://localhost:4040
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (CHECKPOINTS, ZONE_BRUTE, ZONE_NETTOYEE, analyser, lire_kafka,
                    nettoyer)

spark = SparkSession.builder.appName("02-archivage").getOrCreate()

brut = lire_kafka(spark, depart="earliest", max_par_lot=300000)

# 1. Zone brute : le message exact, avec sa position dans Kafka
brute = brut.select(
    F.col("key").cast("string").alias("cle"),
    F.col("value").cast("string").alias("json"),
    "partition", "offset",
    F.col("timestamp").alias("ts_kafka"),
    F.to_date("timestamp").alias("date_reception"))

requete_brute = (brute.writeStream
                 .queryName("zone_brute")
                 .format("json")
                 .option("path", ZONE_BRUTE)
                 .option("checkpointLocation", f"{CHECKPOINTS}/zone_brute")
                 .partitionBy("date_reception")
                 .trigger(processingTime="30 seconds")
                 .start())

# 2. Zone nettoyée : colonnes typées, courses valides seulement
nettoyees = (nettoyer(analyser(brut))
             .drop("partition", "offset")
             .withColumn("date", F.to_date("fin")))

requete_nettoyee = (nettoyees.writeStream
                    .queryName("zone_nettoyee")
                    .format("json")
                    .option("path", ZONE_NETTOYEE)
                    .option("checkpointLocation", f"{CHECKPOINTS}/zone_nettoyee")
                    .partitionBy("date")
                    .trigger(processingTime="30 seconds")
                    .start())

print("Archivage en cours. Interface : http://localhost:4040 . Arrêt : Ctrl+C")
spark.streams.awaitAnyTermination()
