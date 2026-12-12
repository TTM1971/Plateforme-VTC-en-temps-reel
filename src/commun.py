"""INF6303 - Projet de session - Fonctions communes à tous les programmes Spark

Ce module est importé par les programmes 02 à 06. Une règle écrite ici
(par exemple le nettoyage) s'applique donc partout de la même façon.

  À COMPLÉTER : TODO 0 (numéro de mandat) et TODO 1 (fonction nettoyer).
  Le reste est FOURNI.
"""
import os

from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType, TimestampType)

# ---------------------------------------------------------------------------
# TODO 0 - Mandat de votre groupe (attribué par le professeur) : "M1" à "M8"
# ---------------------------------------------------------------------------
MANDAT = "M1"   # Équipe 5 - Tension de la demande ; cible : duree (régression)

# Cible du modèle de chaque mandat (voir l'énoncé)
MANDATS = {"M1": "duree", "M2": "total", "M3": "vitesse", "M4": "tarif_km",
           "M5": "longue", "M6": "lente", "M7": "duree", "M8": "longue"}

# ---------------------------------------------------------------------------
# Emplacements
# ---------------------------------------------------------------------------
KAFKA = "kafka:9092"
TOPIC = "courses"
# Les variables d'environnement PROJET_* ne servent qu'à rejouer les analyses en lots hors
# de Docker (fichiers locaux) ; dans Docker, les valeurs par défaut s'appliquent.
HDFS = os.environ.get("PROJET_HDFS", "hdfs://namenode:9000/projet")
ZONE_BRUTE = f"{HDFS}/brute"                 # messages tels que reçus
ZONE_NETTOYEE = f"{HDFS}/nettoyee"           # courses valides, JSON partitionné par date
MODELE = f"{HDFS}/modeles/{MANDAT}"          # modèle MLlib entraîné (étape 05)
CHECKPOINTS = f"{HDFS}/checkpoints"          # un sous-dossier par requête en continu
NORMALE = f"{HDFS}/reference/normale_demande"  # M1 : demande normale (calculée en lots par 04)
ZONES_CSV = os.environ.get("PROJET_ZONES_CSV", "file:///projet/data/zones.csv")  # sans file://, Spark cherche dans HDFS
FICHIER_COURSES = os.environ.get("PROJET_COURSES_CSV", "file:///projet/data/courses_2026-04.csv.gz")
MONGO_URI = "mongodb://inf6303:inf6303@mongo:27017/?authSource=admin"
MONGO_BASE = "projet"
RESULTATS = os.environ.get("PROJET_RESULTATS", "/projet/resultats")

# ---------------------------------------------------------------------------
# Schéma EXPLICITE des messages Kafka (voir 01_producteur.py)
# ---------------------------------------------------------------------------
SCHEMA = StructType([
    StructField("course_id", LongType()),
    StructField("vendeur", IntegerType()),
    StructField("debut", TimestampType()),        # heure locale (Gatineau–Ottawa)
    StructField("fin", TimestampType()),          # temps de l'événement
    StructField("passagers", IntegerType()),
    StructField("distance_km", DoubleType()),
    StructField("zone_depart", IntegerType()),
    StructField("zone_arrivee", IntegerType()),
    StructField("type_paiement", IntegerType()),
    StructField("tarif", DoubleType()),
    StructField("pourboire", DoubleType()),
    StructField("frais", DoubleType()),
    StructField("total", DoubleType()),
    StructField("retarde", BooleanType()),
    StructField("ts_envoi", TimestampType()),     # heure de publication (UTC)
])


SCHEMA_BRUTE = StructType([
    StructField("cle", StringType()),
    StructField("json", StringType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("ts_kafka", TimestampType()),
])


def lire_kafka(spark, depart="earliest", max_par_lot=100000):
    """Flux brut lu dans Kafka (colonnes key, value, partition, offset, timestamp...)."""
    return (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", TOPIC)
            .option("startingOffsets", depart)
            .option("maxOffsetsPerTrigger", max_par_lot)
            .option("failOnDataLoss", "false")
            .load())


def analyser(brut):
    """Transforme le JSON en colonnes typées. Un message illisible donne course_id nul."""
    return (brut
            .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("c"),
                    F.col("partition"), F.col("offset"))
            .select("c.*", "partition", "offset"))


# ---------------------------------------------------------------------------
# TODO 1 - Règles de qualité des données
# ---------------------------------------------------------------------------
# Seuils des règles (établis par l'exploration de la zone brute, programme 04).
# Ils sont regroupés ici pour être cités tels quels dans le rapport.
PERIODE = ("2026-04-01", "2026-05-01")   # le mois étudié : [1er avril, 1er mai)
DUREE_MAX_MIN = 180                       # 99,9 % des courses durent moins de 2 h
DISTANCE_MAX_KM = 100                     # au-delà : valeurs aberrantes (jusqu'à ~9 000 km)
VITESSE_MIN_KMH = 1                       # en dessous : course immobile ou distance nulle
VITESSE_MAX_KMH = 120                     # au-dessus : physiquement impossible en ville


def _duree_min():
    return (F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60.0


def _vitesse_kmh():
    return F.col("distance_km") / (_duree_min() / 60.0)


# Règles de qualité, dans l'ordre où elles sont appliquées : (code, description, fonction qui
# renvoie la condition à REMPLIR pour garder la course ; une fonction, car une colonne Spark
# ne peut être construite qu'une fois la session démarrée). Sert aussi au bilan du programme 07.
REGLES = [
    ("R0", "message lisible et heure de fin présente (fourni)",
     lambda: F.col("course_id").isNotNull() & F.col("fin").isNotNull()),
    ("R1", "heures de prise en charge et de dépose présentes", lambda: F.col("debut").isNotNull()),
    ("R2", "dépose dans le mois étudié (avril 2026)",
     lambda: (F.col("fin") >= F.lit(PERIODE[0]).cast("timestamp")) &
     (F.col("fin") < F.lit(PERIODE[1]).cast("timestamp"))),
    ("R3", f"durée > 0 et <= {DUREE_MAX_MIN} min",
     lambda: (_duree_min() > 0) & (_duree_min() <= DUREE_MAX_MIN)),
    ("R4", f"distance > 0 et <= {DISTANCE_MAX_KM} km",
     lambda: (F.col("distance_km") > 0) & (F.col("distance_km") <= DISTANCE_MAX_KM)),
    ("R5", f"vitesse moyenne entre {VITESSE_MIN_KMH} et {VITESSE_MAX_KMH} km/h",
     lambda: (_vitesse_kmh() >= VITESSE_MIN_KMH) & (_vitesse_kmh() <= VITESSE_MAX_KMH)),
    ("R6", "montants présents et non négatifs",
     lambda: (F.col("tarif") >= 0) & (F.col("pourboire") >= 0) & (F.col("frais") >= 0) &
     (F.col("total") >= 0)),
    ("R7", "zones 1 à 49, vendeur 1 ou 2, paiement 1 à 4",
     lambda: F.col("zone_depart").between(1, 49) & F.col("zone_arrivee").between(1, 49) &
     F.col("vendeur").isin(1, 2) & F.col("type_paiement").between(1, 4)),
]


def nettoyer(courses):
    """Retourne uniquement les courses jugées valides.

    Fourni : les messages illisibles et les courses sans heure de fin sont écartés (R0).
    TODO 1 : règles R1 à R7 (liste REGLES), établies à partir de l'exploration de la zone
    brute (programme 04). Ce sont des conventions de nettoyage adaptées au périmètre de
    l'analyse (une vitesse < 1 km/h peut aussi être une course annulée) : elles écartent
    les courses inexploitables pour la demande et pour le modèle de durée.
    Correction (sans rejet) : passagers = 0 est traité comme une valeur manquante (NULL) ;
    caracteristiques() remplace ensuite les valeurs manquantes par 1.
    Les zones 48 (inconnue) et 49 (hors région) sont CONSERVÉES : ce sont de vraies
    courses ; seul l'indicateur de tension les écarte.
    """
    for _code, _description, condition in REGLES:
        courses = courses.filter(condition())
    # Correction : 0 passager = information manquante
    return courses.withColumn("passagers", F.when(F.col("passagers") > 0, F.col("passagers")))


# ---------------------------------------------------------------------------
# M1 - Demande normale par zone, type de jour et heure  (ajout de l'équipe 5)
#   Couche lots (04) : calculée sur l'historique et enregistrée dans HDFS ;
#   couche vitesse (03) : relue comme table statique et jointe au flux.
# ---------------------------------------------------------------------------
ZONES_REELLES = 47        # 48 = inconnue, 49 = hors région : pas de « normale » locale


def type_jour(colonne_ts):
    """semaine / samedi / dimanche (dayofweek : 1 = dimanche, 7 = samedi)."""
    j = F.dayofweek(colonne_ts)
    return F.when(j == 1, "dimanche").when(j == 7, "samedi").otherwise("semaine")


def calculer_normale(spark, nettoyee, avant="2026-04-24"):
    """Demande normale de chaque zone pour chaque (type de jour, heure).

    Même base de temps que le flux : l'heure de FIN (temps de l'événement), et la zone
    de DÉPART (là où le client a été pris en charge).
    1. nombre de départs par zone, par date et par heure ;
    2. grille complète zones x dates x heures : les heures SANS course comptent pour 0 ;
    3. médiane des comptes horaires sur les jours du même type (robuste aux événements
       exceptionnels de l'historique), puis division par 4 -> fenêtre de 15 minutes.
    """
    (nettoyee.filter(F.col("fin") < avant).dropDuplicates(["course_id"])
     .createOrReplaceTempView("hist_normale"))
    return spark.sql(f"""
        WITH horaire AS (
            SELECT zone_depart AS zone_id, to_date(fin) AS jour, hour(fin) AS heure,
                   COUNT(*) AS n
            FROM hist_normale
            GROUP BY zone_depart, to_date(fin), hour(fin)),
        grille AS (
            SELECT z.zone_id, d.jour, h.heure
            FROM (SELECT explode(sequence(1, {ZONES_REELLES})) AS zone_id) z
            CROSS JOIN (SELECT DISTINCT to_date(fin) AS jour FROM hist_normale) d
            CROSS JOIN (SELECT explode(sequence(0, 23)) AS heure) h),
        complet AS (
            SELECT g.zone_id, g.heure,
                   CASE dayofweek(g.jour) WHEN 1 THEN 'dimanche' WHEN 7 THEN 'samedi'
                        ELSE 'semaine' END AS type_jour,
                   COALESCE(h.n, 0) AS n
            FROM grille g LEFT JOIN horaire h
              ON g.zone_id = h.zone_id AND g.jour = h.jour AND g.heure = h.heure)
        SELECT zone_id, type_jour, heure,
               COUNT(*)                                  AS nb_jours,
               CAST(percentile_approx(n, 0.5, 10000) AS DOUBLE) AS mediane_heure,
               ROUND(AVG(n), 2)                          AS moyenne_heure,
               ROUND(STDDEV(n), 2)                       AS ecart_type_heure,
               ROUND(CAST(percentile_approx(n, 0.5, 10000) AS DOUBLE) / 4.0, 3) AS normale_15min
        FROM complet
        GROUP BY zone_id, type_jour, heure
    """)


# ---------------------------------------------------------------------------
# Caractéristiques du modèle : LES MÊMES à l'entraînement (05) et dans le flux (03)
# ---------------------------------------------------------------------------
# Correction (équipe 5) : l'énoncé définit distance_km comme la distance PARCOURUE. Elle
# n'est connue qu'à la fin de la course : l'utiliser pour prédire la durée « dès la prise
# en charge » serait une fuite d'information. Le programme 05 compare donc trois
# configurations et ne retient qu'une configuration disponible à la prise en charge.
CONFIGURATIONS = {
    # (variables numériques, disponible à la prise en charge ?)
    "distance_parcourue": (["distance_km", "heure", "jour_semaine", "passagers_c"], False),
    "sans_distance": (["heure", "jour_semaine", "passagers_c"], True),
    "distance_estimee": (["distance_estimee_km", "trajet_hors_carte", "heure",
                          "jour_semaine", "passagers_c"], True),
}
ZONES_ONE_HOT = ["zone_depart", "zone_arrivee"]      # encodées en « one-hot » dans 05
CARACTERISTIQUES = CONFIGURATIONS["distance_parcourue"][0] + ZONES_ONE_HOT   # version initiale


def caracteristiques(courses):
    """Ajoute les variables du modèle et la colonne « cible » propre au mandat.

    heure, jour_semaine et passagers_c sont connus à la prise en charge (heure de DÉBUT).
    distance_km est la distance parcourue (connue à la fin) ; la distance estimée entre
    les zones est ajoutée à part par ajouter_distance_estimee().
    """
    duree = (F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60.0
    vitesse = F.col("distance_km") / (duree / 60.0)
    cibles = {
        "duree": duree,                                         # minutes
        "total": F.col("total"),                                # dollars
        "vitesse": vitesse,                                     # km/h
        "tarif_km": F.col("tarif") / F.col("distance_km"),      # dollars par km
        "longue": (duree > 30).cast("double"),                  # 1 = plus de 30 minutes
        "lente": (vitesse < 15).cast("double"),                 # 1 = moins de 15 km/h
    }
    return (courses
            .withColumn("heure", F.hour("debut").cast("double"))
            .withColumn("jour_semaine", F.dayofweek("debut").cast("double"))
            .withColumn("passagers_c", F.coalesce(F.col("passagers"), F.lit(1)).cast("double"))
            .withColumn("duree_min", duree)
            .withColumn("cible", cibles[cible_du_mandat()[0]].cast("double")))


def lire_coordonnees(spark):
    """Latitude et longitude du centre des zones 1 à 47 (48 et 49 n'en ont pas)."""
    return (spark.read.option("header", True).csv(ZONES_CSV)
            .select(F.col("zone_id").cast("int").alias("zone_id"),
                    F.col("latitude").cast("double").alias("lat"),
                    F.col("longitude").cast("double").alias("lon"))
            .filter(F.col("lat").isNotNull() & F.col("lon").isNotNull()))


def ajouter_distance_estimee(courses, coordonnees):
    """Distance à vol d'oiseau (formule de haversine) entre les centres des zones de départ
    et d'arrivée : connue dès la réservation, contrairement à la distance parcourue.

    Zones sans position (48 inconnue, 49 hors région) : distance mise à 0 et indicateur
    trajet_hors_carte = 1, pour que le modèle traite ces trajets à part. Un trajet dans
    une même zone a une distance estimée de 0 (les centres sont confondus).
    """
    dep = F.broadcast(coordonnees.select(F.col("zone_id").alias("d_zone"),
                                         F.col("lat").alias("d_lat"), F.col("lon").alias("d_lon")))
    arr = F.broadcast(coordonnees.select(F.col("zone_id").alias("a_zone"),
                                         F.col("lat").alias("a_lat"), F.col("lon").alias("a_lon")))
    rad = F.radians
    a = (F.pow(F.sin((rad("a_lat") - rad("d_lat")) / 2), 2) +
         F.cos(rad("d_lat")) * F.cos(rad("a_lat")) * F.pow(F.sin((rad("a_lon") - rad("d_lon")) / 2), 2))
    km = 2 * 6371.0 * F.asin(F.sqrt(a))
    return (courses
            .join(dep, F.col("zone_depart") == F.col("d_zone"), "left")
            .join(arr, F.col("zone_arrivee") == F.col("a_zone"), "left")
            .withColumn("trajet_hors_carte",
                        F.when(F.col("d_lat").isNull() | F.col("a_lat").isNull(), 1.0).otherwise(0.0))
            .withColumn("distance_estimee_km", F.round(F.coalesce(km, F.lit(0.0)), 3))
            .drop("d_zone", "d_lat", "d_lon", "a_zone", "a_lat", "a_lon"))


def cible_du_mandat():
    """Retourne (nom de la cible, "regression" ou "classification")."""
    if MANDAT not in MANDATS:
        raise SystemExit("TODO 0 : indiquez le mandat de votre groupe (M1 à M8) "
                         "dans la variable MANDAT de src/commun.py.")
    nom = MANDATS[MANDAT]
    return nom, ("classification" if nom in ("longue", "lente") else "regression")


def lire_brute(spark):
    """Zone brute de HDFS (lecture en lots) : messages tels que reçus."""
    return spark.read.schema(SCHEMA_BRUTE).json(ZONE_BRUTE)


def lire_nettoyee(spark):
    """Zone nettoyée de HDFS (lecture en lots), avec le schéma explicite."""
    return spark.read.schema(SCHEMA).json(ZONE_NETTOYEE)


def lire_zones(spark):
    """Table de référence des 49 zones (jointure flux-statique)."""
    return (spark.read.option("header", True).csv(ZONES_CSV)
            .select(F.col("zone_id").cast("int").alias("zone_id"),
                    F.col("secteur"),
                    F.col("zone")))


# ---------------------------------------------------------------------------
# Écriture dans MongoDB (vue de service) avec foreachBatch
# ---------------------------------------------------------------------------
_client = None


def _mongo():
    global _client
    if _client is None:
        from pymongo import MongoClient
        _client = MongoClient(MONGO_URI)
    return _client[MONGO_BASE]


def ecrire_mongo(collection, colonnes_cle):
    """Fabrique une fonction pour foreachBatch.

    Chaque ligne du micro-lot devient un document MongoDB dont l'identifiant _id est
    construit à partir de colonnes_cle (par exemple le début de fenêtre et la zone).
    L'écriture est une mise à jour avec upsert : si Spark rejoue un micro-lot après
    une panne, le document est REMPLACÉ, jamais compté deux fois (idempotence).
    """
    def ecrire(lot, id_lot):
        from pymongo import UpdateOne
        lignes = lot.collect()                      # résultats agrégés : peu de lignes
        if not lignes:
            return
        operations = []
        for ligne in lignes:
            doc = ligne.asDict()
            doc["_id"] = "|".join(str(doc[c]) for c in colonnes_cle)
            doc["id_lot"] = id_lot
            operations.append(UpdateOne({"_id": doc["_id"]}, {"$set": doc}, upsert=True))
        _mongo()[collection].bulk_write(operations, ordered=False)
    return ecrire


def ajouter_document(collection, document):
    """Ajoute un document isolé (mesures de latence, résultats)."""
    _mongo()[collection].insert_one(document)
