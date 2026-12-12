"""INF6303 - Projet de session - Étape 3 : indicateurs en continu  [À COMPLÉTER : TODO 2 et TODO 3]

Lit le topic « courses », nettoie les courses (TODO 1), calcule des indicateurs sur
des fenêtres de 15 minutes en TEMPS DE L'ÉVÉNEMENT (heure de fin de course), et les
publie dans MongoDB (base « projet »), où le tableau de bord les lit.

Requêtes en continu :
  A. indicateurs_15min : courses, revenu, distance et durée par fenêtre    [FOURNI]
  B. indicateur_mandat : indicateur propre au mandat du groupe (jointure) [TODO 2]
  C. erreur_modele     : qualité du modèle MLlib appliqué au flux           [TODO 3, après l'étape 05]
  D. latence           : latence de bout en bout, par micro-lot             [FOURNI]
Pour CHAQUE micro-lot de chaque requête, un écouteur (StreamingQueryListener) enregistre
dans la collection « progression » les lignes reçues, les lignes rejetées par le watermark,
la taille et la mémoire de l'état, et la durée du lot (identifiant déterministe :
requête | exécution | numéro de lot, donc aucune mesure comptée deux fois).

Lancement (dans le conteneur spark), AVANT de lancer le producteur en mode demo :
  spark-submit 03_flux_indicateurs.py                         # requêtes A, B, D
  spark-submit 03_flux_indicateurs.py --modele                # ajoute C (modèle entraîné requis)
  spark-submit 03_flux_indicateurs.py --watermark "5 minutes" --nom essai_wm5
Options :
  --depart    latest (défaut : seulement les nouveaux messages) ou earliest (tout le topic)
  --watermark durée du watermark (défaut : 20 minutes)
  --nom       nom de l'exécution (défaut : principal). Un autre nom repart de zéro avec
              ses propres checkpoints et des collections suffixées (_<nom>),
              sans toucher à celles du tableau de bord.
Interface Spark : http://localhost:4041 (si 02 tourne déjà sur 4040)
"""
import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pyspark.sql.streaming import StreamingQueryListener

from commun import (CHECKPOINTS, MODELE, NORMALE, ZONES_REELLES, _mongo, ajouter_distance_estimee,
                    ajouter_document, analyser, calculer_normale, caracteristiques,
                    ecrire_mongo, lire_coordonnees, lire_kafka, lire_nettoyee, lire_zones,
                    nettoyer, type_jour)

p = argparse.ArgumentParser()
p.add_argument("--depart", default="latest", choices=["latest", "earliest"])
p.add_argument("--watermark", default="20 minutes")
p.add_argument("--modele", action="store_true")
p.add_argument("--nom", default="principal")
args = p.parse_args()

spark = SparkSession.builder.appName("03-indicateurs").getOrCreate()
FENETRE = "15 minutes"
brut = lire_kafka(spark, depart=args.depart, max_par_lot=50000)
courses = nettoyer(analyser(brut))


def nom_collection(collection):
    """Collections du tableau de bord pour l'exécution « principal » ; sinon suffixées
    (par exemple indicateurs_15min_essai_wm5), pour comparer deux exécutions."""
    return collection if args.nom == "principal" else f"{collection}_{args.nom}"


def lancer(df, nom, collection, cle):
    """Démarre une requête en continu qui écrit dans MongoDB, avec son checkpoint."""
    return (df.writeStream
            .queryName(nom)
            .outputMode("update")
            .foreachBatch(ecrire_mongo(nom_collection(collection), cle))
            .option("checkpointLocation", f"{CHECKPOINTS}/{args.nom}_{nom}")
            .trigger(processingTime="5 seconds")
            .start())


# ---------------------------------------------------------------------------
# Suivi de CHAQUE micro-lot  (correction équipe 5 : l'ancienne version lisait lastProgress
# toutes les 30 s et ne voyait qu'une partie des lots, d'où des rejets sous-estimés)
# ---------------------------------------------------------------------------
class SuiviDesLots(StreamingQueryListener):
    def onQueryStarted(self, event):
        pass

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass

    def onQueryProgress(self, event):
        prog = event.progress
        operateurs = prog.stateOperators or []
        doc = {"ts": datetime.now(timezone.utc), "requete": prog.name, "watermark": args.watermark,
               "id_execution": str(prog.runId), "id_lot": prog.batchId,
               "lignes_recues": prog.numInputRows,
               "rejetees_par_watermark_dernier_lot": sum(o.numRowsDroppedByWatermark for o in operateurs),
               "lignes_en_etat": sum(o.numRowsTotal for o in operateurs),
               "memoire_etat_octets": sum(o.memoryUsedBytes for o in operateurs),
               "lignes_par_seconde": prog.processedRowsPerSecond,
               "duree_lot_ms": (prog.durationMs or {}).get("triggerExecution")}
        try:   # le suivi ne doit jamais arrêter le traitement
            _mongo()[nom_collection("progression")].replace_one(
                {"_id": f"{prog.name}|{prog.runId}|{prog.batchId}"}, doc, upsert=True)
        except Exception as erreur:
            print("Suivi des lots : écriture impossible :", erreur)


spark.streams.addListener(SuiviDesLots())   # avant le démarrage des requêtes


# ---------------------------------------------------------------------------
# A. Indicateurs de la ville par fenêtre de 15 minutes  [FOURNI]
# ---------------------------------------------------------------------------
indicateurs = (courses
    .withWatermark("fin", args.watermark)
    .groupBy(F.window("fin", FENETRE).alias("f"))
    .agg(F.count("*").alias("nb_courses"),
         F.round(F.sum("total"), 2).alias("revenu_total"),
         F.round(F.avg("distance_km"), 2).alias("distance_moy_km"),
         F.round(F.avg((F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60), 1)
          .alias("duree_moy_min"))
    .select(F.col("f.start").alias("debut"), F.col("f.end").alias("fin_fenetre"),
            "nb_courses", "revenu_total", "distance_moy_km", "duree_moy_min"))
lancer(indicateurs, "indicateurs", "indicateurs_15min", ["debut"])


# ---------------------------------------------------------------------------
# B. TODO 2 - Indicateur en continu propre au mandat du groupe (voir l'énoncé)
# ---------------------------------------------------------------------------
# Colonnes qui identifient une ligne de l'indicateur (début de fenêtre + clés métier),
# par exemple ["debut", "zone_id"]. Elles forment l'identifiant _id dans MongoDB.
CLE_INDICATEUR = ["debut", "zone_id"]   # TODO 2 : une ligne par fenêtre et par zone

SEUIL_TENSION = 2.0     # départs >= 2 x la normale (choisi avec la requête 3 de 04)
MIN_DEPARTS = 10        # en dessous, l'écart à la normale n'est pas significatif
PLANCHER_NORMALE = 0.5  # évite la division par 0 dans les créneaux presque sans demande


def lire_normale(spark):
    """Demande normale calculée en lots par 04 (HDFS) ; à défaut, recalculée ici."""
    try:
        return spark.read.parquet(NORMALE)
    except Exception:
        print("Normale absente de HDFS (lancez 04) : calcul à partir de la zone nettoyée.")
        return calculer_normale(spark, lire_nettoyee(spark)).cache()


def indicateur_du_mandat(courses, zones):
    """TODO 2 - M1 Tension de la demande.

    Pour chaque fenêtre de 15 minutes (temps de l'événement : fin de course) et chaque
    zone de départ : nombre de départs, demande normale du même créneau (zone, type de
    jour, heure ; calculée en lots), ratio départs / normale, et alerte « en_tension ».
    Deux jointures flux-statique, faites AVANT l'agrégation : la table des zones (nom,
    secteur) et la table de la normale. Les fenêtres fixes de 15 minutes étant alignées
    sur l'heure, l'heure civile de fin d'une course est la même que celle du début de sa
    fenêtre : la jointure sur l'heure de fin donne donc la normale du bon créneau.

    Ce que mesure l'indicateur : des courses TERMINÉES, regroupées par zone de prise en
    charge. C'est une estimation indirecte de la demande, décalée de la durée de la course,
    et qui ne voit pas les demandes non servies.
    Zones 48 et 49 : pas de normale (valeur NULL, distincte d'une normale nulle des zones 1
    à 47) ; leur ratio est NULL et elles ne peuvent pas être en tension.
    """
    normale = (lire_normale(spark)
               .select(F.col("zone_id").alias("n_zone"), F.col("type_jour").alias("n_type"),
                       F.col("heure").alias("n_heure"),
                       # DOUBLE : pymongo ne sait pas écrire le type decimal de Spark
                       F.col("normale_15min").cast("double").alias("normale_15min")))
    enrichies = (courses
        .withWatermark("fin", args.watermark)
        .withColumn("type_jour", type_jour("fin"))
        .withColumn("heure_fin", F.hour("fin"))
        .join(F.broadcast(zones.withColumnRenamed("zone_id", "z_id")),
              F.col("zone_depart") == F.col("z_id"), "left")
        .join(F.broadcast(normale),
              (F.col("zone_depart") == F.col("n_zone")) &
              (F.col("type_jour") == F.col("n_type")) &
              (F.col("heure_fin") == F.col("n_heure")), "left"))
    par_zone = (enrichies
        .groupBy(F.window("fin", FENETRE).alias("f"),
                 F.col("zone_depart").alias("zone_id"), "zone", "secteur", "type_jour",
                 "normale_15min")
        .agg(F.count("*").alias("nb_departs"),
             F.round(F.sum("total"), 2).alias("revenu"),
             F.round(F.avg((F.unix_timestamp("fin") - F.unix_timestamp("debut")) / 60), 1)
              .alias("duree_moy_min")))
    # normale NULL (zones 48 et 49) -> ratio NULL ; normale 0 (zone réelle, créneau creux)
    # -> plancher de 0,5 course pour éviter la division par 0
    ratio = F.when(F.col("normale_15min").isNotNull(),
                   F.col("nb_departs") / F.greatest(F.col("normale_15min"), F.lit(PLANCHER_NORMALE)))
    return (par_zone
        .select(F.col("f.start").alias("debut"), F.col("f.end").alias("fin_fenetre"),
                "zone_id", "zone", "secteur", "type_jour", "nb_departs", "revenu",
                "duree_moy_min", "normale_15min",
                F.round(ratio, 2).cast("double").alias("ratio_normale"),
                F.coalesce((F.col("zone_id") <= ZONES_REELLES) & (ratio >= SEUIL_TENSION) &
                           (F.col("nb_departs") >= MIN_DEPARTS), F.lit(False)).alias("en_tension")))


indicateur = indicateur_du_mandat(courses, lire_zones(spark))
if indicateur is not None:
    lancer(indicateur, "indicateur_mandat", "indicateur_mandat", CLE_INDICATEUR)
else:
    print("TODO 2 non fait : la requête « indicateur_mandat » n'est pas lancée.")


# ---------------------------------------------------------------------------
# C. TODO 3 - Appliquer le modèle MLlib au flux
# ---------------------------------------------------------------------------
def erreur_du_modele(courses, modele):
    """À COMPLÉTER. Le modèle entraîné à l'étape 05 prédit la cible du mandat pour
    chaque course du flux. Par fenêtre de 15 minutes, retournez au minimum :
    debut, nb_courses, cible_reelle_moy, prediction_moy, et
      - erreur_abs_moy  (mandats de régression) ;
      - exactitude      (mandats de classification).
    TODO 3 - M1 : régression de la durée (min). On ajoute aussi la RMSE et l'erreur
    moyenne signée (biais : > 0 si le modèle surestime la durée).
    """
    # Le flux fourni publie les courses une fois TERMINÉES : la prédiction n'utilise que des
    # variables connues à la prise en charge (voir 05), puis elle est comparée à la durée
    # réelle. C'est une évaluation a posteriori de ce qu'aurait prédit le modèle au départ.
    entrees = ajouter_distance_estimee(caracteristiques(courses), lire_coordonnees(spark))
    predites = (modele.transform(entrees)
                .withColumn("ecart", F.col("prediction") - F.col("cible")))
    return (predites
        .withWatermark("fin", args.watermark)
        .groupBy(F.window("fin", FENETRE).alias("f"))
        .agg(F.count("*").alias("nb_courses"),
             F.round(F.avg("cible"), 2).alias("cible_reelle_moy"),
             F.round(F.avg("prediction"), 2).alias("prediction_moy"),
             F.round(F.avg(F.abs("ecart")), 2).alias("erreur_abs_moy"),
             F.round(F.sqrt(F.avg(F.col("ecart") * F.col("ecart"))), 2).alias("rmse"),
             F.round(F.avg("ecart"), 2).alias("biais"))
        .select(F.col("f.start").alias("debut"), F.col("f.end").alias("fin_fenetre"),
                "nb_courses", "cible_reelle_moy", "prediction_moy", "erreur_abs_moy",
                "rmse", "biais"))


if args.modele:
    from pyspark.ml import PipelineModel
    erreur = erreur_du_modele(courses, PipelineModel.load(MODELE))
    if erreur is not None:
        lancer(erreur, "erreur_modele", "erreur_modele", ["debut"])
    else:
        print("TODO 3 non fait : la requête « erreur_modele » n'est pas lancée.")


# ---------------------------------------------------------------------------
# D. Latence de bout en bout, par micro-lot  [FOURNI]
#    latence = heure d'écriture par Spark - heure de publication par le producteur
# ---------------------------------------------------------------------------
def mesurer_latence(lot, id_lot):
    mesures = (lot.select(((F.unix_millis(F.current_timestamp()) - F.unix_millis("ts_envoi")))
                          .alias("ms"), "retarde"))
    nb = mesures.count()
    if nb == 0:
        return
    q50, q95 = mesures.approxQuantile("ms", [0.5, 0.95], 0.01)
    retardes = mesures.filter("retarde").count()
    ajouter_document(nom_collection("latence"), {"ts": datetime.now(timezone.utc), "id_lot": id_lot,
                                 "nb_messages": nb, "retardes_injectes": retardes,
                                 "mediane_ms": q50, "p95_ms": q95})


(analyser(brut).writeStream
    .queryName("latence")
    .foreachBatch(mesurer_latence)
    .option("checkpointLocation", f"{CHECKPOINTS}/{args.nom}_latence")
    .trigger(processingTime="5 seconds")
    .start())

print(f"Indicateurs en cours (watermark : {args.watermark}). Arrêt : Ctrl+C")
spark.streams.awaitAnyTermination()   # lève l'erreur si une requête s'arrête sur une exception
