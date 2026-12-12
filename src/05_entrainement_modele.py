"""INF6303 - Projet de session - Étape 5 : entraîner le modèle MLlib  [TODO 5, version corrigée]

Mandat M1 : prédire la DURÉE de la course (minutes, régression) dès la prise en charge.

Protocole (correction de l'équipe 5) : trois périodes disjointes, dans l'ordre du temps.
  - entraînement : courses terminées du 1er au 9 avril ;
  - validation   : du 10 au 16 avril  -> comparaison des modèles et CHOIX du meilleur ;
  - test         : du 17 au 23 avril  -> évaluation finale, une seule fois, du modèle choisi,
                   réentraîné sur le 1er au 16 avril.
  Les références (moyenne, médiane par paire de zones) sont calculées sur l'entraînement.

Caractéristiques : trois configurations (commun.CONFIGURATIONS).
  - distance_parcourue : version initiale ; distance_km n'est connue qu'à la fin de la
                         course (fuite d'information) -> gardée comme point de comparaison ;
  - sans_distance      : heure, jour, passagers, zones ;
  - distance_estimee   : + distance à vol d'oiseau entre les centres des zones.
  Seules les configurations disponibles à la prise en charge peuvent être retenues.

Résultats : resultats/modele.json ; le modèle retenu est enregistré dans HDFS (MODELE)
et appliqué au flux par l'étape 3 (option --modele).

Lancement (dans le conteneur spark) :  spark-submit --driver-memory 3g 05_entrainement_modele.py
"""
import argparse
import json
import time
from datetime import datetime

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from commun import (CONFIGURATIONS, MANDAT, MODELE, RESULTATS, ZONES_ONE_HOT,
                    ajouter_distance_estimee, caracteristiques, cible_du_mandat,
                    lire_coordonnees, lire_nettoyee, lire_zones, type_jour)

p = argparse.ArgumentParser()
p.add_argument("--arbres", type=int, default=40,
               help="itérations du GBT et nombre d'arbres de la forêt")
p.add_argument("--echantillon", type=float, default=1.0,
               help="fraction de l'entraînement utilisée (essais rapides : 0.1)")
p.add_argument("--configurations", default=",".join(CONFIGURATIONS),
               help="configurations de caractéristiques comparées")
ARGS = p.parse_args()

spark = SparkSession.builder.appName("05-modele").getOrCreate()
CIBLE, TYPE = cible_du_mandat()
if TYPE != "regression":
    raise SystemExit("Cette version de 05 traite le mandat M1 (régression de la durée).")
print(f"Mandat {MANDAT} : cible « {CIBLE} » ({TYPE})")

PERIODES = {"entrainement": ("2026-04-01", "2026-04-10"),
            "validation": ("2026-04-10", "2026-04-17"),
            "test": ("2026-04-17", "2026-04-24"),
            "semaine_demo": ("2026-04-24", "2026-05-01")}

donnees = (ajouter_distance_estimee(
               caracteristiques(lire_nettoyee(spark).dropDuplicates(["course_id"])),
               lire_coordonnees(spark))
           .filter((F.col("duree_min") > 0) & (F.col("duree_min") <= 180))
           .filter(F.col("cible").isNotNull() & ~F.isnan("cible")))


def periode(nom):
    debut, fin = PERIODES[nom]
    return donnees.filter((F.col("fin") >= debut) & (F.col("fin") < fin))


entrainement = periode("entrainement")
if ARGS.echantillon < 1:
    entrainement = entrainement.sample(fraction=ARGS.echantillon, seed=6303)
validation, test = periode("validation"), periode("test")
entrainement_final = entrainement.unionByName(validation)   # 1er au 16 avril
for df in (entrainement, validation, test, entrainement_final):
    df.cache()
tailles = {"entrainement": entrainement.count(), "validation": validation.count(),
           "test": test.count()}
tailles["entrainement_final"] = tailles["entrainement"] + tailles["validation"]
print("Tailles :", tailles)

ev = {m: RegressionEvaluator(labelCol="cible", predictionCol="prediction", metricName=m)
      for m in ("mae", "rmse", "r2")}


def mesurer(predictions):
    return {m: round(ev[m].evaluate(predictions), 4) for m in ev}


def estimateurs():
    return {
        "regression_lineaire": LinearRegression(labelCol="cible", featuresCol="features",
                                                regParam=0.1),
        "foret_aleatoire": RandomForestRegressor(labelCol="cible", featuresCol="features",
                                                 numTrees=ARGS.arbres, maxDepth=10,
                                                 subsamplingRate=0.5, seed=6303),
        "gbt": GBTRegressor(labelCol="cible", featuresCol="features", maxIter=ARGS.arbres,
                            maxDepth=6, stepSize=0.1, subsamplingRate=0.8, seed=6303),
    }


HYPERPARAMETRES = {"regression_lineaire": {"regParam": 0.1},
                   "foret_aleatoire": {"numTrees": ARGS.arbres, "maxDepth": 10,
                                       "subsamplingRate": 0.5},
                   "gbt": {"maxIter": ARGS.arbres, "maxDepth": 6, "stepSize": 0.1,
                           "subsamplingRate": 0.8}}


def pipeline(config, nom_modele):
    numeriques = CONFIGURATIONS[config][0]
    encodeur = OneHotEncoder(inputCols=ZONES_ONE_HOT,
                             outputCols=[c + "_oh" for c in ZONES_ONE_HOT], handleInvalid="keep")
    assembleur = VectorAssembler(inputCols=numeriques + [c + "_oh" for c in ZONES_ONE_HOT],
                                 outputCol="features", handleInvalid="skip")
    return Pipeline(stages=[encodeur, assembleur, estimateurs()[nom_modele]])


def importance(modele_ajuste, config):
    final = modele_ajuste.stages[-1]
    if not hasattr(final, "featureImportances"):
        return None
    imp = final.featureImportances.toArray()
    numeriques = CONFIGURATIONS[config][0]
    res = {c: round(float(imp[i]), 3) for i, c in enumerate(numeriques)}
    res["zones (one-hot)"] = round(float(imp[len(numeriques):].sum()), 3)
    return res


def references(apprentissage, evaluation):
    """Références hors MLlib, calculées sur la période d'apprentissage seulement."""
    moyenne = apprentissage.agg(F.avg("cible")).first()[0]
    mediane_paire = (apprentissage.groupBy(*ZONES_ONE_HOT)
                     .agg(F.percentile_approx("cible", 0.5, 1000).alias("prediction_paire")))
    mediane_globale = apprentissage.agg(F.percentile_approx("cible", 0.5, 1000)).first()[0]
    pred_paire = (evaluation.join(mediane_paire, ZONES_ONE_HOT, "left")
                  .withColumn("prediction", F.coalesce("prediction_paire",
                                                       F.lit(float(mediane_globale))).cast("double")))
    return [dict(modele="reference_moyenne", configuration="aucune",
                 **mesurer(evaluation.withColumn("prediction", F.lit(moyenne)))),
            dict(modele="reference_mediane_paire_zones", configuration="zones",
                 **mesurer(pred_paire))]


resultats = {
    "mandat": MANDAT, "cible": CIBLE, "type": TYPE, "metrique_principale": "mae",
    "date_execution": datetime.now().isoformat(timespec="seconds"),
    "protocole": {"periodes_fin_de_course": PERIODES, "tailles": tailles,
                  "selection": "MAE de validation, parmi les configurations disponibles à la prise en charge",
                  "evaluation_finale": "modèle retenu réentraîné du 1er au 16 avril, évalué une fois sur le test",
                  "graine": 6303, "echantillon": ARGS.echantillon},
    "configurations": {c: {"variables": v[0] + ZONES_ONE_HOT, "disponible_prise_en_charge": v[1]}
                       for c, v in CONFIGURATIONS.items()},
    "hyperparametres": HYPERPARAMETRES,
    "validation": references(entrainement, validation),
}

# 1. Comparaison sur la validation
for config in ARGS.configurations.split(","):
    for nom_modele in estimateurs():
        t0 = time.time()
        ajuste = pipeline(config, nom_modele).fit(entrainement)
        duree_s = round(time.time() - t0, 1)
        m = dict(modele=nom_modele, configuration=config,
                 disponible_prise_en_charge=CONFIGURATIONS[config][1],
                 **mesurer(ajuste.transform(validation)), duree_entrainement_s=duree_s,
                 importance=importance(ajuste, config))
        print(m)
        resultats["validation"].append(m)
        with open(f"{RESULTATS}/modele.json", "w", encoding="utf-8") as f:   # sauvegarde au fil de l'eau
            json.dump(resultats, f, indent=2, ensure_ascii=False)

candidats = [m for m in resultats["validation"] if m.get("disponible_prise_en_charge")]
choix = min(candidats, key=lambda m: m["mae"])
resultats["choix"] = {"modele": choix["modele"], "configuration": choix["configuration"],
                      "mae_validation": choix["mae"]}
print("Modèle retenu :", resultats["choix"])

# 2. Évaluation finale, une seule fois, sur le test (17 au 23 avril)
t0 = time.time()
final = pipeline(choix["configuration"], choix["modele"]).fit(entrainement_final)
duree_final = round(time.time() - t0, 1)
pred_test = final.transform(test).cache()
resultats["test"] = references(entrainement_final, test) + [dict(
    modele=choix["modele"], configuration=choix["configuration"], retenu=True,
    **mesurer(pred_test), duree_entrainement_s=duree_final,
    importance=importance(final, choix["configuration"]))]
# Point de comparaison (non sélectionnable) : même algorithme avec la distance parcourue
if choix["configuration"] != "distance_parcourue":
    comparaison = pipeline("distance_parcourue", choix["modele"]).fit(entrainement_final)
    resultats["test"].append(dict(modele=choix["modele"], configuration="distance_parcourue",
                                  retenu=False, **mesurer(comparaison.transform(test))))
print("Test :", resultats["test"])

final.write().overwrite().save(MODELE)
resultats["modele_enregistre"] = {"modele": choix["modele"], "configuration": choix["configuration"],
                                  "emplacement": MODELE}

# 3. Où le modèle se trompe-t-il ? (test ; biais > 0 : le modèle surestime la durée)
zones = lire_zones(spark).select(F.col("zone_id").alias("zone_depart"), "secteur")
pred_test = (pred_test.join(F.broadcast(zones), "zone_depart", "left")
             .withColumn("ecart", F.col("prediction") - F.col("cible"))
             .withColumn("type_jour", type_jour("debut"))
             .withColumn("periode", F.when((F.col("type_jour") == "semaine") &
                                           (F.col("heure").between(7, 8) | F.col("heure").between(16, 18)),
                                           "pointe (semaine 7-9 h, 16-19 h)").otherwise("hors pointe"))
             .withColumn("classe_trajet",
                         F.when(F.col("trajet_hors_carte") == 1, "zone 48 ou 49")
                          .when(F.col("distance_estimee_km") == 0, "même zone")
                          .when(F.col("distance_estimee_km") < 3, "moins de 3 km")
                          .when(F.col("distance_estimee_km") < 8, "3 à 8 km")
                          .otherwise("8 km et plus")))


def erreur_par(colonne):
    return [r.asDict() for r in (pred_test.groupBy(colonne)
            .agg(F.count("*").alias("courses"),
                 F.round(F.avg(F.abs("ecart")), 2).alias("mae"),
                 F.round(F.avg("ecart"), 2).alias("biais"),
                 F.round(F.avg("cible"), 2).alias("duree_moy"))
            .orderBy(colonne).collect())]


resultats["erreur_par_heure"] = erreur_par("heure")
resultats["erreur_par_type_jour"] = erreur_par("type_jour")
resultats["erreur_par_periode"] = erreur_par("periode")
resultats["erreur_par_classe_trajet"] = erreur_par("classe_trajet")
resultats["erreur_par_secteur"] = erreur_par("secteur")

# 4. Semaine de démonstration (24 au 30 avril), évaluée en lots si la zone nettoyée la
#    contient : mêmes courses que celles que le flux voit (aux rejets du watermark près).
demo = periode("semaine_demo")
if demo.limit(1).count():
    par_jour = (final.transform(demo).withColumn("jour", F.to_date("fin"))
                .withColumn("ecart", F.col("prediction") - F.col("cible"))
                .groupBy("jour").agg(F.count("*").alias("courses"),
                                     F.round(F.avg(F.abs("ecart")), 2).alias("mae"),
                                     F.round(F.avg("ecart"), 2).alias("biais"))
                .orderBy("jour"))
    resultats["semaine_demo_par_jour"] = [dict(r.asDict(), jour=str(r["jour"])) for r in par_jour.collect()]

with open(f"{RESULTATS}/modele.json", "w", encoding="utf-8") as f:
    json.dump(resultats, f, indent=2, ensure_ascii=False, default=str)
print(f"Modèle enregistré : {resultats['modele_enregistre']} ; résultats : resultats/modele.json")
