"""INF6303 - Projet de session - Étape 6 : contrôle de bout en bout  [FOURNI]

Compare les volumes à chaque étape du pipeline et produit resultats/controle.json :
  - Kafka         : messages par partition (repérer une partition chaude) ;
  - HDFS          : zone brute et zone nettoyée (taux de rejet du nettoyage, doublons) ;
  - MongoDB       : documents par collection ;
  - Cohérence     : la somme des courses des fenêtres de MongoDB (requête A) est comparée
                    au comptage en lots de la zone nettoyée sur la même période.
                    Après un arrêt et une relance de l'étape 3, les deux nombres doivent
                    rester égaux, aux retards rejetés par le watermark près ;
  - Latence et watermark : synthèse des collections « latence » et « progression ».
  - [équipe 5] Comparaison CLÉ PAR CLÉ de l'indicateur du mandat : chaque document
    (fenêtre, zone) de MongoDB est comparé au même calcul fait en lots sur la zone
    nettoyée (départs, ratio, alerte), ainsi que chaque fenêtre des indicateurs de la ville
    (courses, revenu). Un écart global nul peut cacher des écarts qui se compensent.

Lancement (dans le conteneur spark) :
  spark-submit 06_controle_pipeline.py --depuis 2026-04-24
  spark-submit 06_controle_pipeline.py --depuis 2026-04-30 --jusqua 2026-05-01 --nom c1 --sortie controle_c1.json
  (--depuis/--jusqua : période rejouée en mode demo ; --nom : exécution de 03 à contrôler)
"""
import argparse
import glob
import hashlib
import json
import os
from datetime import datetime

from pymongo import MongoClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (KAFKA, MONGO_BASE, MONGO_URI, NORMALE, RESULTATS, TOPIC, ZONES_REELLES,
                    lire_brute, lire_nettoyee, type_jour)

p = argparse.ArgumentParser()
p.add_argument("--depuis", default="2026-04-24")
# Ajout équipe 5 : contrôler une exécution de 03 lancée avec --nom (collections suffixées)
p.add_argument("--nom", default="principal")
p.add_argument("--sortie", default="controle.json", help="nom du fichier dans resultats/")
p.add_argument("--jusqua", default=None, help="fin (exclue) de la période contrôlée, ex. 2026-05-01")
p.add_argument("--essai", default="", help="description libre de l'essai (panne, retards, etc.)")
args = p.parse_args()
col = lambda c: c if args.nom == "principal" else f"{c}_{args.nom}"

spark = SparkSession.builder.appName("06-controle").getOrCreate()


def version_du_code():
    """Empreinte des programmes de src/ : relie un fichier de résultats à une version du code."""
    h = hashlib.sha256()
    for chemin in sorted(glob.glob(os.path.join(os.path.dirname(os.path.abspath(__file__)), "*.py"))):
        with open(chemin, "rb") as f:
            h.update(f.read())
    return h.hexdigest()[:12]


controle = {"date_du_controle": datetime.now().isoformat(timespec="seconds"),
            "parametres": vars(args), "version_du_code": version_du_code()}

# Kafka : lecture EN LOTS de tout le topic
try:
    kafka = (spark.read.format("kafka")
             .option("kafka.bootstrap.servers", KAFKA).option("subscribe", TOPIC)
             .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
    par_partition = {r["partition"]: r["count"]
                     for r in kafka.groupBy("partition").count().collect()}
    controle["kafka"] = {"messages": sum(par_partition.values()),
                         "messages_par_partition": dict(sorted(par_partition.items()))}
except Exception as erreur:   # Kafka injoignable : les autres contrôles restent utiles
    controle["kafka"] = f"non lu : {erreur}"[:300]

# HDFS
n_brute = lire_brute(spark).count()
nettoyee = lire_nettoyee(spark)
n_nettoyee = nettoyee.count()
n_distinctes = nettoyee.select("course_id").distinct().count()
controle["hdfs"] = {"zone_brute": n_brute, "zone_nettoyee": n_nettoyee,
                    "zone_nettoyee_course_id_distincts": n_distinctes,
                    "taux_rejet_nettoyage_pct": round(100 * (1 - n_nettoyee / max(n_brute, 1)), 2)}

# MongoDB
base = MongoClient(MONGO_URI)[MONGO_BASE]
controle["mongodb"] = {c: base[c].count_documents({}) for c in base.list_collection_names()}

# Cohérence flux / lots sur la période rejouée
def lire_date(texte):
    """2026-04-30 ou 2026-04-30 21:00"""
    return datetime.strptime(texte, "%Y-%m-%d %H:%M" if " " in texte else "%Y-%m-%d")


depuis = lire_date(args.depuis)
filtre_mongo = {"debut": {"$gte": depuis}}
periode = F.col("fin") >= F.lit(depuis)
if args.jusqua:
    filtre_mongo["debut"]["$lt"] = lire_date(args.jusqua)
    periode = periode & (F.col("fin") < F.lit(lire_date(args.jusqua)))
somme_flux = sum(d.get("nb_courses", 0) for d in base[col("indicateurs_15min")].find(filtre_mongo))
compte_lots = (nettoyee.filter(periode)
               .select("course_id").distinct().count())
controle["coherence_depuis_" + args.depuis.split(" ")[0]] = {
    "somme_nb_courses_mongodb": somme_flux,
    "courses_zone_nettoyee": compte_lots,
    "ecart": compte_lots - somme_flux}

# Ajout équipe 5 (M1) : même contrôle pour l'indicateur du mandat (départs par zone).
# Expérience « reprise après panne » : l'écart doit rester nul (aux rejets du watermark près).
if col("indicateur_mandat") in base.list_collection_names():
    somme_mandat = sum(d.get("nb_departs", 0) for d in
                       base[col("indicateur_mandat")].find(filtre_mongo, {"nb_departs": 1}))
    par_lot = {r["_id"]: r["n"] for r in base[col("indicateur_mandat")].aggregate([
        {"$match": filtre_mongo},
        {"$group": {"_id": "$id_lot", "n": {"$sum": 1}}}])}
    controle["coherence_mandat_depuis_" + args.depuis.split(" ")[0]] = {
        "somme_nb_departs_mongodb": somme_mandat,
        "courses_zone_nettoyee": compte_lots,
        "ecart": compte_lots - somme_mandat,
        "documents": base[col("indicateur_mandat")].count_documents(filtre_mongo),
        "fenetres_en_tension": base[col("indicateur_mandat")].count_documents(
            dict(filtre_mongo, en_tension=True)),
        "micro_lots_distincts": len(par_lot)}

# Ajout équipe 5 : comparaison CLÉ PAR CLÉ (fenêtre, zone) entre MongoDB et le même calcul
# en lots. Référence : courses distinctes de la zone nettoyée sur la période contrôlée.
def comparer_cles(reference, collection, colonnes):
    """reference : DataFrame avec _id et les colonnes à comparer ; collection : MongoDB."""
    docs = list(base[col(collection)].find(filtre_mongo, {"_id": 1, **{c: 1 for c in colonnes}}))
    if not docs:
        return None
    flux = spark.createDataFrame([{**{"_id": str(d["_id"])},
                                   **{c + "_flux": (None if d.get(c) is None else float(d[c]))
                                      for c in colonnes}} for d in docs])
    ref = reference.select("_id", *[F.col(c).cast("double").alias(c + "_lots") for c in colonnes])
    j = ref.join(flux, "_id", "full_outer").cache()
    bilan = {"cles_lots": ref.count(), "documents_mongodb": len(docs),
             "cles_absentes_de_mongodb": j.filter(F.col(colonnes[0] + "_flux").isNull()
                                                  & F.col(colonnes[0] + "_lots").isNotNull()).count(),
             "documents_en_trop_dans_mongodb": j.filter(F.col(colonnes[0] + "_lots").isNull()).count()}
    communes = j.filter(F.col(colonnes[0] + "_lots").isNotNull() & F.col(colonnes[0] + "_flux").isNotNull())
    bilan["cles_communes"] = communes.count()
    for c in colonnes:
        diff = F.abs(F.col(c + "_lots") - F.col(c + "_flux"))
        if c == "ratio_normale":   # zones 48 et 49 : ratio NULL en lots (et dans 03 corrigé)
            bilan["divergences_ratio_normale_zones_1_a_47"] = communes.filter(diff > 0.011).count()
        else:
            bilan[f"divergences_{c}"] = communes.filter(
                (diff > 0.011) | (F.col(c + "_lots").isNull() != F.col(c + "_flux").isNull())).count()
    bilan["exemples_de_divergences"] = [r.asDict() for r in j.filter(
        F.col(colonnes[0] + "_lots").isNull() | F.col(colonnes[0] + "_flux").isNull() |
        (F.abs(F.col(colonnes[0] + "_lots") - F.col(colonnes[0] + "_flux")) > 0.011))
        .orderBy("_id").limit(5).collect()]
    return bilan


courses_periode = nettoyee.filter(periode).dropDuplicates(["course_id"])
cle_fenetre = F.date_format(F.window("fin", "15 minutes").start, "yyyy-MM-dd HH:mm:ss")
ville = (courses_periode.groupBy(cle_fenetre.alias("_id"))
         .agg(F.count("*").alias("nb_courses"), F.round(F.sum("total"), 2).alias("revenu_total")))
controle["cle_par_cle_indicateurs_15min"] = comparer_cles(ville, "indicateurs_15min",
                                                          ["nb_courses", "revenu_total"])
try:
    normale = spark.read.parquet(NORMALE).select(
        F.col("zone_id").alias("zone_depart"), "type_jour", F.col("heure").alias("heure_fin"),
        F.col("normale_15min").cast("double").alias("normale_15min"))
    par_zone = (courses_periode.withColumn("type_jour", type_jour("fin"))
                .withColumn("heure_fin", F.hour("fin"))
                .join(F.broadcast(normale), ["zone_depart", "type_jour", "heure_fin"], "left")
                .groupBy(F.window("fin", "15 minutes").alias("f"), "zone_depart", "normale_15min")
                .agg(F.count("*").alias("nb_departs")))
    ratio = F.when(F.col("normale_15min").isNotNull(),
                   F.col("nb_departs") / F.greatest("normale_15min", F.lit(0.5)))
    mandat_lots = par_zone.select(
        F.concat_ws("|", F.date_format("f.start", "yyyy-MM-dd HH:mm:ss"),
                    F.col("zone_depart").cast("string")).alias("_id"),
        "nb_departs", F.round(ratio, 2).alias("ratio_normale"),
        F.coalesce((F.col("zone_depart") <= ZONES_REELLES) & (ratio >= 2.0) & (F.col("nb_departs") >= 10),
                   F.lit(False)).cast("double").alias("en_tension"))
    controle["cle_par_cle_indicateur_mandat"] = comparer_cles(
        mandat_lots, "indicateur_mandat", ["nb_departs", "ratio_normale", "en_tension"])
except Exception as erreur:   # normale absente : on garde les autres contrôles
    controle["cle_par_cle_indicateur_mandat"] = f"non calculé : {erreur}"[:300]

# Latence et watermark
latences = list(base[col("latence")].find({}, {"_id": 0, "mediane_ms": 1, "p95_ms": 1}))
if latences:
    med = sorted(x["mediane_ms"] for x in latences)
    p95 = sorted(x["p95_ms"] for x in latences)
    # Attention : ce sont des statistiques PAR MICRO-LOT (médiane des médianes, médiane des
    # 95e centiles), pas le 95e centile global de toutes les courses. Mesure : de la
    # publication par le producteur à la prise en compte par Spark (ni MongoDB ni affichage).
    controle["latence_ms"] = {"micro_lots": len(latences),
                              "mediane_des_medianes": med[len(med) // 2],
                              "mediane_des_p95": p95[len(p95) // 2],
                              "p95_par_lot_min_max": [p95[0], p95[-1]],
                              "perimetre": "publication Kafka -> traitement Spark (requête latence)"}
controle["rejetees_par_watermark"] = []
for nom in [col("progression")]:
    for r in base[nom].aggregate([
            {"$group": {"_id": {"requete": "$requete", "watermark": "$watermark"},
                        "rejetees": {"$sum": "$rejetees_par_watermark_dernier_lot"},
                        "lots": {"$sum": 1}, "memoire_max": {"$max": "$memoire_etat_octets"},
                        "etat_max": {"$max": "$lignes_en_etat"},
                        "debit_max": {"$max": "$lignes_par_seconde"},
                        "debit_moyen": {"$avg": "$lignes_par_seconde"}}}]):
        controle["rejetees_par_watermark"].append(
            {"collection": nom, "requete": r["_id"]["requete"],
             "watermark": r["_id"]["watermark"],
             # exact si 03 a enregistré chaque lot (écouteur), approché sinon (relevé toutes les 30 s)
             "rejetees": r["rejetees"], "lots_suivis": r["lots"],
             "memoire_etat_max_octets": r["memoire_max"],
             "lignes_en_etat_max": r["etat_max"], "lignes_par_seconde_max": r["debit_max"],
             "lignes_par_seconde_moy": round(r["debit_moyen"] or 0, 1)})

print(json.dumps(controle, indent=2, ensure_ascii=False, default=str))
with open(f"{RESULTATS}/{args.sortie}", "w", encoding="utf-8") as f:
    json.dump(controle, f, indent=2, ensure_ascii=False, default=str)
print(f"Contrôle écrit dans resultats/{args.sortie}")
