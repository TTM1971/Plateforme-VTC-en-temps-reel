"""INF6303 - Projet de session - Étape 8 : chronométrer une reprise après panne  [ajout équipe 5]

À lancer EN MÊME TEMPS que le producteur (mode demo), pendant un essai de panne de 03.
Toutes les 2 secondes, le programme relève dans MongoDB :
  - l'heure du dernier micro-lot écrit par 03 (collection latence_<nom>) ;
  - la fin de la dernière fenêtre écrite (indicateurs_15min_<nom>), en temps des courses ;
et la compare à la position du producteur en temps des courses :
  position = début des courses + (temps écoulé depuis le lancement) x accélération.
Le RETARD est l'écart entre les deux, en minutes de courses.

Il en déduit, sans intervention manuelle :
  - début de la panne        : dernier micro-lot avant une interruption de plus de 15 s ;
  - reprise                  : premier micro-lot après l'interruption ;
  - fin du rattrapage        : premier relevé, après la reprise, où le retard repasse sous
                               --seuil minutes (30 par défaut) ;
  - durée d'interruption, temps de rattrapage, temps total de récupération, retard maximal.
Résultat : resultats/reprise_<nom>.json (relevés horodatés et synthèse).

Lancement (dans le conteneur spark, en même temps que le producteur) :
  docker compose exec spark python3 08_mesurer_reprise.py --nom c1 --acceleration 120 \
      --debut-courses "2026-04-30 00:00" --duree 14
"""
import argparse
import json
import time
from datetime import datetime, timedelta, timezone

from pymongo import DESCENDING, MongoClient

from commun import MONGO_BASE, MONGO_URI, RESULTATS

p = argparse.ArgumentParser()
p.add_argument("--nom", required=True)
p.add_argument("--acceleration", type=float, default=120.0)
p.add_argument("--debut-courses", default="2026-04-30 00:00")
p.add_argument("--duree", type=float, default=14.0, help="durée d'observation, en minutes réelles")
p.add_argument("--seuil", type=float, default=30.0, help="retard acceptable, en minutes de courses")
p.add_argument("--interruption", type=float, default=15.0, help="secondes sans micro-lot = panne")
args = p.parse_args()

base = MongoClient(MONGO_URI, serverSelectionTimeoutMS=1500)[MONGO_BASE]
suffixe = "" if args.nom == "principal" else f"_{args.nom}"
debut_courses = datetime.strptime(args.debut_courses, "%Y-%m-%d %H:%M")
t0 = time.time()
releves = []
print(f"Observation de « {args.nom} » pendant {args.duree} min ; Ctrl+C pour arrêter plus tôt.")
try:
    while time.time() - t0 < args.duree * 60:
        ecoule = time.time() - t0
        position = debut_courses + timedelta(seconds=ecoule * args.acceleration)
        try:   # pendant une panne de MongoDB (essai c4), les lectures échouent : relevé vide
            lot = base[f"latence{suffixe}"].find_one({}, {"ts": 1}, sort=[("ts", DESCENDING)])
            fen = base[f"indicateurs_15min{suffixe}"].find_one({}, {"debut": 1},
                                                               sort=[("debut", DESCENDING)])
        except Exception:
            lot = fen = None
        fin_fenetre = fen["debut"] + timedelta(minutes=15) if fen else None
        retard = (position - fin_fenetre).total_seconds() / 60 if fin_fenetre else None
        releves.append({"t_s": round(ecoule, 1), "position_producteur": position,
                        "dernier_lot": lot["ts"].replace(tzinfo=timezone.utc).timestamp() if lot else None,
                        "fin_derniere_fenetre": fin_fenetre,
                        "retard_min": None if retard is None else round(retard, 1)})
        if len(releves) % 15 == 1:
            print(f"  t = {ecoule:5.0f} s ; producteur à {position:%H:%M} ; retard {releves[-1]['retard_min']} min")
        time.sleep(2)
except KeyboardInterrupt:
    pass

# Synthèse : interruption = plus grand écart entre deux micro-lots consécutifs observés
lots = sorted({r["dernier_lot"] for r in releves if r["dernier_lot"]})
synthese = {"essai": args.nom, "acceleration": args.acceleration, "seuil_retard_min": args.seuil,
            "observation_s": round(time.time() - t0), "releves": len(releves)}
ecarts = [(b - a, a, b) for a, b in zip(lots, lots[1:])]
panne = max(ecarts, default=None)
if panne and panne[0] > args.interruption:
    ecart, debut_panne, reprise = panne
    debut_rel = debut_panne - t0 if debut_panne > t0 else 0
    reprise_rel = reprise - t0
    apres = [r for r in releves if r["t_s"] >= reprise_rel and r["retard_min"] is not None]
    retour = next((r for r in apres if r["retard_min"] < args.seuil), None)
    synthese.update({
        "debut_panne_s": round(debut_rel, 1), "reprise_s": round(reprise_rel, 1),
        "duree_interruption_s": round(ecart, 1),
        "retard_max_min": max((r["retard_min"] for r in releves if r["retard_min"] is not None), default=None),
        "fin_rattrapage_s": retour["t_s"] if retour else None,
        "temps_rattrapage_s": round(retour["t_s"] - reprise_rel, 1) if retour else None,
        "temps_total_recuperation_s": round(retour["t_s"] - debut_rel, 1) if retour else None})
else:
    synthese["remarque"] = "aucune interruption de plus de %.0f s observée (essai témoin ?)" % args.interruption
print(json.dumps(synthese, indent=2, ensure_ascii=False))
with open(f"{RESULTATS}/reprise_{args.nom}.json", "w", encoding="utf-8") as f:
    json.dump({"synthese": synthese, "releves": releves}, f, indent=2, ensure_ascii=False, default=str)
print(f"Écrit dans resultats/reprise_{args.nom}.json")
