"""INF6303 - Projet de session - Étape 4 : analyses en lots sur l'historique  [À COMPLÉTER : TODO 4]

Programme EN LOTS (pas en continu) qui relit les zones de HDFS archivées par l'étape 2.
  1. Exploration de la qualité de la zone brute                     [TODO 4]
  2. Contrôle de la zone nettoyée (volume, doublons, période)       [FOURNI]
  3. Requêtes Spark SQL sur l'historique : une fournie, deux à écrire [TODO 4]
  4. Plan d'exécution (explain) de la requête fournie               [FOURNI]
Résultats : resultats/analyse_lots.json et resultats/plan_requete.txt

Lancement (dans le conteneur spark) :  spark-submit 04_analyse_lots.py
"""
import contextlib
import io
import json

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (DISTANCE_MAX_KM, DUREE_MAX_MIN, NORMALE, PERIODE, RESULTATS, SCHEMA,
                    VITESSE_MAX_KMH, VITESSE_MIN_KMH, calculer_normale, lire_brute,
                    lire_nettoyee, lire_zones, nettoyer)

SEUILS_TENSION = [1.5, 2.0, 3.0]   # seuils comparés (requête 3) ; 2.0 retenu dans 03
MIN_DEPARTS = 10                   # nombre minimal de départs pour parler de tension

spark = SparkSession.builder.appName("04-analyse-lots").getOrCreate()
resultats = {}

# ---------------------------------------------------------------------------
# 1. TODO 4 - Exploration de la qualité des données de la zone brute
#    Repérez et quantifiez les anomalies ; vos constats fondent les règles du TODO 1.
#    Ajoutez vos résultats au dictionnaire, par exemple resultats["qualite"] = {...}
# ---------------------------------------------------------------------------
brute = (lire_brute(spark)
         .select(F.from_json("json", SCHEMA).alias("c")).select("c.*"))
resultats["zone_brute_messages"] = brute.count()

# Mesures dérivées utilisées par les règles
duree = (F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60.0
vitesse = F.col("distance_km") / (duree / 60.0)
hors_periode = (F.col("fin") < F.lit(PERIODE[0]).cast("timestamp")) | \
               (F.col("fin") >= F.lit(PERIODE[1]).cast("timestamp"))


def compter(condition):
    return F.sum(F.when(condition, 1).otherwise(0))


# Une seule passe sur les données : chaque anomalie est comptée séparément
# (une même course peut présenter plusieurs anomalies)
anomalies = brute.agg(
    compter(F.col("course_id").isNull()).alias("message_illisible"),
    compter(F.col("debut").isNull() | F.col("fin").isNull()).alias("heure_manquante"),
    compter(hors_periode).alias("fin_hors_avril_2026"),
    compter(duree < 0).alias("duree_negative"),
    compter(duree == 0).alias("duree_nulle"),
    compter(duree > DUREE_MAX_MIN).alias(f"duree_sup_{DUREE_MAX_MIN}_min"),
    compter(duree > 24 * 60).alias("duree_sup_24_h"),
    compter(F.col("distance_km") == 0).alias("distance_nulle"),
    compter(F.col("distance_km") < 0).alias("distance_negative"),
    compter(F.col("distance_km") > DISTANCE_MAX_KM).alias(f"distance_sup_{DISTANCE_MAX_KM}_km"),
    compter((duree > 0) & (vitesse < VITESSE_MIN_KMH)).alias(f"vitesse_inf_{VITESSE_MIN_KMH}_kmh"),
    compter((duree > 0) & (vitesse > VITESSE_MAX_KMH)).alias(f"vitesse_sup_{VITESSE_MAX_KMH}_kmh"),
    compter(F.col("tarif") < 0).alias("tarif_negatif"),
    compter(F.col("total") < 0).alias("total_negatif"),
    compter(F.col("pourboire") < 0).alias("pourboire_negatif"),
    compter(F.abs(F.col("total") - F.col("tarif") - F.col("pourboire") - F.col("frais")) > 0.05)
        .alias("total_incoherent"),
    compter(F.col("passagers").isNull()).alias("passagers_manquant"),
    compter(F.col("passagers") == 0).alias("passagers_zero"),
    compter(F.col("zone_depart") == 48).alias("depart_zone_inconnue_48"),
    compter(F.col("zone_depart") == 49).alias("depart_hors_region_49"),
    compter(F.col("zone_arrivee") == 48).alias("arrivee_zone_inconnue_48"),
    compter(F.col("zone_arrivee") == 49).alias("arrivee_hors_region_49"),
    compter(~F.col("zone_depart").between(1, 49) | ~F.col("zone_arrivee").between(1, 49))
        .alias("zone_invalide"),
    compter(~F.col("vendeur").isin(1, 2)).alias("vendeur_invalide"),
    compter(~F.col("type_paiement").between(1, 4)).alias("paiement_invalide"),
    compter(F.col("retarde")).alias("messages_retardes_injectes"),
).first().asDict()

n_brute = resultats["zone_brute_messages"]
n_ids = brute.select("course_id").distinct().count()
anomalies["course_id_en_double"] = n_brute - n_ids
# Volume retenu en appliquant les règles du TODO 1 à la zone brute
n_valides = nettoyer(brute).count()
resultats["qualite"] = {
    "messages": n_brute,
    "anomalies": anomalies,
    "anomalies_pct": {k: round(100 * v / max(n_brute, 1), 3) for k, v in anomalies.items()},
    "retenues_par_les_regles": n_valides,
    "rejetees_par_les_regles": n_brute - n_valides,
    "taux_rejet_pct": round(100 * (n_brute - n_valides) / max(n_brute, 1), 2),
    "quantiles_duree_min": dict(zip(["p01", "p50", "p99", "p999"],
        [round(x, 2) for x in brute.filter(duree > 0).select(duree.alias("d"))
         .approxQuantile("d", [0.01, 0.5, 0.99, 0.999], 0.001)])),
}
print("Qualité de la zone brute :", json.dumps(resultats["qualite"], indent=2, ensure_ascii=False))


# ---------------------------------------------------------------------------
# 2. Contrôle de la zone nettoyée  [FOURNI]
# ---------------------------------------------------------------------------
nettoyee = lire_nettoyee(spark)
n = nettoyee.count()
n_uniques = nettoyee.select("course_id").distinct().count()
periode = nettoyee.agg(F.min("fin").alias("min"), F.max("fin").alias("max")).first()
resultats["zone_nettoyee"] = {"courses": n, "course_id_distincts": n_uniques,
                              "doublons": n - n_uniques,
                              "premiere_fin": str(periode["min"]),
                              "derniere_fin": str(periode["max"])}
print("Zone nettoyée :", resultats["zone_nettoyee"])

# Une course publiée deux fois (producteur relancé) ne doit compter qu'une fois
nettoyee = nettoyee.dropDuplicates(["course_id"])
nettoyee.createOrReplaceTempView("courses")
lire_zones(spark).createOrReplaceTempView("zones")

# ---------------------------------------------------------------------------
# 3. Requêtes Spark SQL
# ---------------------------------------------------------------------------
# Requête 1 [FOURNIE] : les 10 zones de départ qui rapportent le plus
requete1 = spark.sql("""
    SELECT z.secteur, z.zone,
           COUNT(*)                  AS nb_courses,
           ROUND(SUM(c.total), 0)    AS revenu_total,
           ROUND(AVG(c.pourboire),2) AS pourboire_moy
    FROM courses c JOIN zones z ON c.zone_depart = z.zone_id
    GROUP BY z.secteur, z.zone
    ORDER BY revenu_total DESC
    LIMIT 10
""")
requete1.show(truncate=False)
resultats["requete1_top10_zones"] = [r.asDict() for r in requete1.collect()]

# TODO 4 - Requête 2 (mandat M1) : quelle est la demande NORMALE de chaque zone, selon le
# type de jour et l'heure ? Où et quand la demande est-elle la plus forte et la plus
# variable ? La table complète est enregistrée dans HDFS : 03 la joint au flux pour
# détecter les zones en tension (la couche lots alimente la couche vitesse).
normale = calculer_normale(spark, nettoyee)
normale.write.mode("overwrite").parquet(NORMALE)
normale = spark.read.parquet(NORMALE)
normale.createOrReplaceTempView("normale")
requete2 = spark.sql("""
    SELECT z.secteur, z.zone, n.type_jour, n.heure, n.nb_jours,
           n.mediane_heure, n.moyenne_heure, n.ecart_type_heure,
           ROUND(n.ecart_type_heure / NULLIF(n.moyenne_heure, 0), 2) AS coef_variation
    FROM normale n JOIN zones z ON n.zone_id = z.zone_id
    ORDER BY n.mediane_heure DESC
    LIMIT 15
""")
requete2.show(truncate=False)
resultats["requete2_normale_top15"] = [r.asDict() for r in requete2.collect()]
resultats["requete2_normale_resume"] = spark.sql("""
    SELECT type_jour, COUNT(*) AS cellules, ROUND(SUM(mediane_heure), 0) AS courses_heure_ville,
           SUM(CASE WHEN mediane_heure = 0 THEN 1 ELSE 0 END) AS cellules_sans_demande
    FROM normale GROUP BY type_jour ORDER BY type_jour
""").collect()
resultats["requete2_normale_resume"] = [r.asDict() for r in resultats["requete2_normale_resume"]]

# TODO 4 - Requête 3 (mandat M1) : dans l'historique, combien de fenêtres de 15 minutes
# auraient déclenché une alerte de tension selon le seuil choisi, et quels ont été les
# épisodes les plus forts ? Sert à CHOISIR le seuil de l'indicateur en continu.
spark.sql("""
    SELECT window(fin, '15 minutes').start AS debut, zone_depart AS zone_id,
           CASE dayofweek(fin) WHEN 1 THEN 'dimanche' WHEN 7 THEN 'samedi'
                ELSE 'semaine' END AS type_jour,
           hour(fin) AS heure, COUNT(*) AS nb_departs
    FROM courses
    WHERE fin < '2026-04-24' AND zone_depart <= 47
    GROUP BY window(fin, '15 minutes'), zone_depart, dayofweek(fin), hour(fin)
""").createOrReplaceTempView("departs_15min")
spark.sql("""
    SELECT d.debut, z.secteur, z.zone, d.nb_departs, n.normale_15min,
           ROUND(d.nb_departs / GREATEST(n.normale_15min, 0.5), 2) AS ratio
    FROM departs_15min d
    JOIN normale n ON d.zone_id = n.zone_id AND d.type_jour = n.type_jour AND d.heure = n.heure
    JOIN zones z ON d.zone_id = z.zone_id
""").createOrReplaceTempView("tension_hist")
spark.table("tension_hist").cache()
n_fenetres = spark.table("tension_hist").count()
alertes = []
for s in SEUILS_TENSION:
    r = spark.sql(f"""
        SELECT COUNT(*) AS fenetres_en_tension, COUNT(DISTINCT zone) AS zones_touchees
        FROM tension_hist WHERE ratio >= {s} AND nb_departs >= {MIN_DEPARTS}""").first()
    alertes.append({"seuil": s, "min_departs": MIN_DEPARTS,
                    "fenetres_en_tension": r["fenetres_en_tension"],
                    "pct_des_fenetres": round(100 * r["fenetres_en_tension"] / max(n_fenetres, 1), 3),
                    "zones_touchees": r["zones_touchees"]})
requete3 = spark.sql(f"""
    SELECT debut, secteur, zone, nb_departs, normale_15min, ratio
    FROM tension_hist WHERE nb_departs >= {MIN_DEPARTS}
    ORDER BY ratio DESC LIMIT 15
""")
requete3.show(truncate=False)
print("Alertes selon le seuil :", alertes)
resultats["requete3_alertes_par_seuil"] = {"fenetres_observees": n_fenetres, "seuils": alertes}
resultats["requete3_episodes_top15"] = [r.asDict() for r in requete3.collect()]


# ---------------------------------------------------------------------------
# 4. Plan d'exécution de la requête 1  [FOURNI]
# ---------------------------------------------------------------------------
tampon = io.StringIO()
with contextlib.redirect_stdout(tampon):
    requete1.explain("formatted")
with open(f"{RESULTATS}/plan_requete.txt", "w", encoding="utf-8") as f:
    f.write(tampon.getvalue())

# Plan de la requête du mandat (calcul de la normale) : jointures, CROSS JOIN, agrégations
tampon = io.StringIO()
with contextlib.redirect_stdout(tampon):
    calculer_normale(spark, lire_nettoyee(spark)).explain("formatted")
with open(f"{RESULTATS}/plan_requete_normale.txt", "w", encoding="utf-8") as f:
    f.write(tampon.getvalue())

with open(f"{RESULTATS}/analyse_lots.json", "w", encoding="utf-8") as f:
    json.dump(resultats, f, indent=2, ensure_ascii=False, default=str)
print("Résultats écrits dans resultats/analyse_lots.json et resultats/plan_requete.txt")
