"""INF6303 - Projet de session - Étape 7 : analyses complémentaires en lots  [ajout équipe 5]

Répond aux points de vérification soulevés après la première version du rapport :
  1. Réconciliation des volumes : fichier source -> messages publiés -> zone brute -> zone nettoyée.
  2. Nettoyage séquentiel : combien de courses chaque règle (R0 à R7) élimine réellement,
     dans l'ordre d'application (une course anormale de plusieurs façons n'est comptée
     qu'une fois, par la première règle qui l'écarte).
  3. Effet du nettoyage sur les grandeurs analysées (volumes, revenus, durées, zones).
  4. Seuil de tension : seuils 1,5 / 2 / 3 croisés avec un minimum de 5 / 10 / 15 départs ;
     durée des épisodes d'alerte et répartition par secteur (historique, 1er au 23 avril).
  5. Demande normale : médiane horaire divisée par 4 (version retenue) ou médiane propre à
     chaque quart d'heure. Les deux sont calculées sur le 1er au 16 avril et comparées sur
     le 17 au 23 avril (erreur par rapport aux départs observés, alertes produites).
  6. Instantané de l'indicateur, recalculé en lots, pour la fenêtre du 25 avril à 22 h 45
     (pic de l'Aréna de Kanata), avec la position des zones : sert à la carte du rapport.
Résultats : resultats/analyses_complementaires.json

Lancement (dans le conteneur spark) :  spark-submit --driver-memory 2g 07_analyses_complementaires.py
"""
import json
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (FICHIER_COURSES, REGLES, RESULTATS, SCHEMA, ZONES_REELLES, lire_brute,
                    lire_nettoyee, lire_zones, nettoyer, type_jour)

spark = SparkSession.builder.appName("07-analyses-complementaires").getOrCreate()
res = {"date_execution": datetime.now().isoformat(timespec="seconds")}
HISTORIQUE_FIN = "2026-04-24"


def ecrire():
    with open(f"{RESULTATS}/analyses_complementaires.json", "w", encoding="utf-8") as f:
        json.dump(res, f, indent=2, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
# 1. Réconciliation des volumes
# ---------------------------------------------------------------------------
source = spark.read.option("header", True).csv(FICHIER_COURSES).select(F.to_timestamp("fin").alias("fin"))
brute = lire_brute(spark).select(F.from_json("json", SCHEMA).alias("c")).select("c.*")
historique_brut = brute.filter(F.col("fin") < HISTORIQUE_FIN)
nettoyee = lire_nettoyee(spark).dropDuplicates(["course_id"])
s = source.agg(
    F.count("*").alias("lignes_fichier"),
    F.sum(F.when(F.col("fin").isNull(), 1).otherwise(0)).alias("fin_illisible"),
    F.sum(F.when(F.col("fin") < "2026-04-01", 1).otherwise(0)).alias("fin_avant_avril"),
    F.sum(F.when(F.col("fin") >= "2026-05-01", 1).otherwise(0)).alias("fin_apres_avril"),
    F.sum(F.when((F.col("fin") >= "2026-04-01") & (F.col("fin") < HISTORIQUE_FIN), 1).otherwise(0))
     .alias("fin_1er_au_23_avril"),
    F.sum(F.when((F.col("fin") >= HISTORIQUE_FIN) & (F.col("fin") < "2026-05-01"), 1).otherwise(0))
     .alias("fin_24_au_30_avril")).first().asDict()
s["publiables_avril"] = s["fin_1er_au_23_avril"] + s["fin_24_au_30_avril"]
s["zone_brute_historique_course_id_distincts"] = historique_brut.select("course_id").distinct().count()
s["zone_nettoyee_historique"] = nettoyee.filter(F.col("fin") < HISTORIQUE_FIN).count()
s["zone_nettoyee_24_au_30_avril"] = nettoyee.filter(F.col("fin") >= HISTORIQUE_FIN).count()
res["reconciliation_volumes"] = s
print("Réconciliation :", s)
ecrire()

# ---------------------------------------------------------------------------
# 2. Nettoyage séquentiel (historique : zone brute du 1er au 23 avril)
# ---------------------------------------------------------------------------
etapes, courant = [], historique_brut.dropDuplicates(["course_id"]).cache()
entrees = courant.count()
etapes.append({"etape": "zone brute (historique)", "entrees": entrees, "rejets": None,
               "restantes": entrees})
for code, description, condition in REGLES:
    suivant = courant.filter(condition()).cache()
    n = suivant.count()
    etapes.append({"etape": code, "regle": description, "entrees": entrees,
                   "rejets": entrees - n, "restantes": n})
    courant, entrees = suivant, n
res["nettoyage_sequentiel"] = {"etapes": etapes,
                               "controle_nettoyer": nettoyer(historique_brut).count()}
print("Nettoyage séquentiel :", etapes)
ecrire()

# ---------------------------------------------------------------------------
# 3. Effet du nettoyage sur les grandeurs analysées (historique)
# ---------------------------------------------------------------------------
duree = (F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60.0


def profil(df):
    r = df.agg(F.count("*").alias("courses"), F.round(F.sum("total"), 0).alias("revenu_total"),
               F.countDistinct("zone_depart").alias("zones_de_depart")).first().asDict()
    q = (df.select(duree.alias("d"), F.col("distance_km").alias("k"))
         .filter(F.col("d").isNotNull() & F.col("k").isNotNull()))
    r["duree_min_quartiles"] = [round(x, 2) for x in q.approxQuantile("d", [0.25, 0.5, 0.75], 0.001)]
    r["distance_km_quartiles"] = [round(x, 2) for x in q.approxQuantile("k", [0.25, 0.5, 0.75], 0.001)]
    return r


avant = historique_brut.filter(F.col("course_id").isNotNull())
apres = nettoyee.filter(F.col("fin") < HISTORIQUE_FIN)
parts = lambda df: {r["secteur"]: r["n"] for r in df.join(
    F.broadcast(lire_zones(spark)), F.col("zone_depart") == F.col("zone_id"))
    .groupBy("secteur").agg(F.count("*").alias("n")).collect()}
p_avant, p_apres = parts(avant), parts(apres)
t_avant, t_apres = sum(p_avant.values()), sum(p_apres.values())
res["effet_du_nettoyage"] = {
    "avant": profil(avant), "apres": profil(apres),
    "part_des_departs_par_secteur_pct": {k: {"avant": round(100 * p_avant[k] / t_avant, 2),
                                             "apres": round(100 * p_apres.get(k, 0) / t_apres, 2)}
                                         for k in sorted(p_avant)}}
print("Effet du nettoyage :", res["effet_du_nettoyage"])
ecrire()

# ---------------------------------------------------------------------------
# 4. Seuil de tension et minimum de départs (historique, normale de 04)
# ---------------------------------------------------------------------------
def normale_horaire(hist):
    """Même calcul que commun.calculer_normale, sur une période donnée (en DataFrame)."""
    jours = hist.select(F.to_date("fin").alias("jour")).distinct()
    grille = (spark.range(1, ZONES_REELLES + 1).select(F.col("id").cast("int").alias("zone_id"))
              .crossJoin(jours).crossJoin(spark.range(0, 24).select(F.col("id").cast("int").alias("heure"))))
    horaire = (hist.groupBy(F.col("zone_depart").alias("zone_id"), F.to_date("fin").alias("jour"),
                            F.hour("fin").alias("heure")).agg(F.count("*").alias("n")))
    return (grille.join(horaire, ["zone_id", "jour", "heure"], "left").fillna(0, ["n"])
            .withColumn("type_jour", type_jour(F.col("jour").cast("timestamp")))
            .groupBy("zone_id", "type_jour", "heure")
            .agg(F.count("*").alias("nb_jours"),
                 (F.percentile_approx("n", 0.5, 10000).cast("double") / 4.0).alias("normale_15min")))


def normale_quart_heure(hist):
    """Variante : médiane propre à chaque quart d'heure (96 créneaux par jour)."""
    jours = hist.select(F.to_date("fin").alias("jour")).distinct()
    grille = (spark.range(1, ZONES_REELLES + 1).select(F.col("id").cast("int").alias("zone_id"))
              .crossJoin(jours).crossJoin(spark.range(0, 96).select(F.col("id").cast("int").alias("quart"))))
    quart = (hist.groupBy(F.col("zone_depart").alias("zone_id"), F.to_date("fin").alias("jour"),
                          (F.hour("fin") * 4 + F.floor(F.minute("fin") / 15)).cast("int").alias("quart"))
             .agg(F.count("*").alias("n")))
    return (grille.join(quart, ["zone_id", "jour", "quart"], "left").fillna(0, ["n"])
            .withColumn("type_jour", type_jour(F.col("jour").cast("timestamp")))
            .groupBy("zone_id", "type_jour", "quart")
            .agg(F.count("*").alias("nb_jours"),
                 F.percentile_approx("n", 0.5, 10000).cast("double").alias("normale_15min")))


def departs_15min(periode_df):
    """Départs observés par zone (1 à 47) et fenêtre de 15 minutes, fenêtres VIDES comprises."""
    jours = periode_df.select(F.to_date("fin").alias("jour")).distinct()
    grille = (spark.range(1, ZONES_REELLES + 1).select(F.col("id").cast("int").alias("zone_id"))
              .crossJoin(jours).crossJoin(spark.range(0, 96).select(F.col("id").cast("int").alias("quart"))))
    obs = (periode_df.groupBy(F.col("zone_depart").alias("zone_id"), F.to_date("fin").alias("jour"),
                              (F.hour("fin") * 4 + F.floor(F.minute("fin") / 15)).cast("int").alias("quart"))
           .agg(F.count("*").alias("nb_departs")))
    return (grille.join(obs, ["zone_id", "jour", "quart"], "left").fillna(0, ["nb_departs"])
            .withColumn("type_jour", type_jour(F.col("jour").cast("timestamp")))
            .withColumn("heure", (F.col("quart") / 4).cast("int")))


hist = nettoyee.filter(F.col("fin") < HISTORIQUE_FIN).cache()
obs_hist = departs_15min(hist)
tension = (obs_hist.join(normale_horaire(hist), ["zone_id", "type_jour", "heure"])
           .withColumn("ratio", F.col("nb_departs") / F.greatest("normale_15min", F.lit(0.5)))
           .join(F.broadcast(lire_zones(spark)), "zone_id").cache())
n_fenetres = tension.count()
n_jours = hist.select(F.to_date("fin")).distinct().count()
grille_seuils = []
for seuil in (1.5, 2.0, 3.0):
    for minimum in (5, 10, 15):
        r = (tension.filter((F.col("ratio") >= seuil) & (F.col("nb_departs") >= minimum))
             .agg(F.count("*").alias("n"), F.countDistinct("zone_id").alias("z")).first())
        grille_seuils.append({"seuil": seuil, "min_departs": minimum, "fenetres_en_tension": r["n"],
                              "alertes_par_jour": round(r["n"] / n_jours, 1), "zones_touchees": r["z"]})
print("Seuils x minimum :", grille_seuils)

# Épisodes (seuil 2, minimum 10) : fenêtres consécutives en tension dans une même zone
alertes = (tension.filter((F.col("ratio") >= 2.0) & (F.col("nb_departs") >= 10))
           .withColumn("t", F.unix_timestamp(F.to_timestamp(F.col("jour"))) / 900 + F.col("quart")))
from pyspark.sql.window import Window   # noqa: E402
w = Window.partitionBy("zone_id").orderBy("t")
episodes = (alertes.withColumn("nouveau", F.when(F.col("t") - F.lag("t").over(w) == 1, 0).otherwise(1))
            .withColumn("episode", F.sum("nouveau").over(w))
            .groupBy("zone_id", "zone", "secteur", "episode")
            .agg(F.count("*").alias("fenetres"), F.sum("nb_departs").alias("departs"),
                 F.max("ratio").alias("ratio_max"), F.min("jour").alias("jour")))
duree_ep = episodes.groupBy("fenetres").count().orderBy("fenetres").collect()
par_secteur = (alertes.groupBy("secteur").agg(F.count("*").alias("fenetres"))
               .orderBy(F.desc("fenetres")).collect())
top_zones = (alertes.groupBy("zone").agg(F.count("*").alias("fenetres"))
             .orderBy(F.desc("fenetres")).limit(8).collect())
res["seuil_de_tension"] = {
    "periode": "1er au 23 avril (historique)", "fenetres_zone_observees": n_fenetres, "jours": n_jours,
    "seuils_x_minimum": grille_seuils,
    "episodes_seuil2_min10": {"nombre": episodes.count(),
                              "repartition_par_duree_en_fenetres": {r["fenetres"]: r["count"] for r in duree_ep},
                              "plus_longs": [dict(r.asDict(), jour=str(r["jour"]), ratio_max=round(r["ratio_max"], 1))
                                             for r in episodes.orderBy(F.desc("fenetres")).limit(5).collect()]},
    "fenetres_par_secteur_seuil2_min10": {r["secteur"]: r["fenetres"] for r in par_secteur},
    "zones_les_plus_alertees_seuil2_min10": {r["zone"]: r["fenetres"] for r in top_zones}}
ecrire()

# ---------------------------------------------------------------------------
# 5. Normale horaire / 4 ou normale par quart d'heure (apprise du 1er au 16, testée du 17 au 23)
# ---------------------------------------------------------------------------
appr = hist.filter(F.col("fin") < "2026-04-17")
eval_ = departs_15min(hist.filter(F.col("fin") >= "2026-04-17"))
comparaison = {}
for nom, normale, cle in (("mediane_horaire_div4", normale_horaire(appr), ["zone_id", "type_jour", "heure"]),
                          ("mediane_quart_heure", normale_quart_heure(appr), ["zone_id", "type_jour", "quart"])):
    j = (eval_.join(normale, cle, "left")
         .withColumn("ecart", F.col("nb_departs") - F.col("normale_15min"))
         .withColumn("ratio", F.col("nb_departs") / F.greatest("normale_15min", F.lit(0.5))))
    r = j.agg(F.count("*").alias("fenetres"),
              F.round(F.avg(F.abs("ecart")), 3).alias("erreur_abs_moy"),
              F.round(F.avg("ecart"), 3).alias("biais_observe_moins_normale"),
              F.round(F.sum(F.when((F.col("ratio") >= 2) & (F.col("nb_departs") >= 10), 1).otherwise(0)), 0)
               .alias("alertes_seuil2_min10"),
              F.min("nb_jours").alias("jours_min_par_cellule")).first().asDict()
    r["cellules_de_reference"] = normale.count()
    pointe = j.filter(F.col("heure").isin(7, 8, 16, 17, 18) & (F.col("type_jour") == "semaine"))
    r["erreur_abs_moy_pointe_semaine"] = round(pointe.agg(F.avg(F.abs("ecart"))).first()[0], 3)
    comparaison[nom] = r
    print(nom, r)
res["normale_horaire_ou_quart_heure"] = {
    "apprentissage": "1er au 16 avril", "evaluation": "17 au 23 avril (zones 1 à 47, fenêtres vides comprises)",
    "resultats": comparaison}
ecrire()

# ---------------------------------------------------------------------------
# 6. Instantané d'une fenêtre (normale de l'historique, comme le flux)
# ---------------------------------------------------------------------------
from commun import calculer_normale, lire_coordonnees   # noqa: E402
FENETRE = "2026-04-25 22:45:00"
normale_hist = calculer_normale(spark, nettoyee).select(
    "zone_id", "type_jour", "heure", F.col("normale_15min").cast("double").alias("normale_15min"))
fenetre = (nettoyee.filter((F.col("fin") >= FENETRE) &
                           (F.col("fin") < F.lit(FENETRE).cast("timestamp") + F.expr("INTERVAL 15 MINUTES")))
           .groupBy(F.col("zone_depart").alias("zone_id")).agg(F.count("*").alias("nb_departs")))
instant = (spark.range(1, ZONES_REELLES + 1).select(F.col("id").cast("int").alias("zone_id"))
           .join(fenetre, "zone_id", "left").fillna(0, ["nb_departs"])
           .withColumn("type_jour", type_jour(F.lit(FENETRE).cast("timestamp")))
           .withColumn("heure", F.hour(F.lit(FENETRE).cast("timestamp")))
           .join(normale_hist, ["zone_id", "type_jour", "heure"], "left")
           .withColumn("ratio", F.round(F.col("nb_departs") / F.greatest("normale_15min", F.lit(0.5)), 2))
           .withColumn("en_tension", (F.col("ratio") >= 2) & (F.col("nb_departs") >= 10))
           .join(lire_coordonnees(spark), "zone_id").join(lire_zones(spark), "zone_id")
           .orderBy("zone_id"))
res["instantane_fenetre"] = {"debut": FENETRE, "zones": [r.asDict() for r in instant.collect()]}
ecrire()
print("Résultats écrits dans resultats/analyses_complementaires.json")
