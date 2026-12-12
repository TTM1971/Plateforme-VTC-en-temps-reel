"""INF6303 - Projet de session - Étape 1 : producteur Kafka  [FOURNI]

Lit le fichier des courses d'avril 2026 (data/courses_2026-04.csv.gz), le trie par heure de FIN de course
(le temps de l'événement : une course est publiée quand elle se termine), puis
publie chaque course dans le topic Kafka « courses », au format JSON.

Deux modes :
  historique : publie le plus vite possible les courses d'une période.
               Sert à remplir l'historique (zone brute et zone nettoyée de HDFS).
  demo       : rejoue les courses d'une période en « temps réel accéléré ».
               Avec --acceleration 60, une heure de courses passe en une minute.
               Option --retard-pct : un pourcentage de courses est envoyé en retard.

Exemples (dans le conteneur outils) :
  python 01_producteur.py --mode historique --du 2026-04-01 --au 2026-04-24
  python 01_producteur.py --mode demo --du 2026-04-24 --au 2026-05-01 --acceleration 60 --retard-pct 2

Message publié (valeur, JSON) :
  {"course_id": 123, "vendeur": 2, "debut": "2026-04-24T08:01:12", "fin": "2026-04-24T08:17:40",
   "passagers": 1, "distance_km": 5.1, "zone_depart": 26, "zone_arrivee": 3,
   "type_paiement": 1, "tarif": 17.7, "pourboire": 2.8, "frais": 0.9, "total": 21.4,
   "retarde": false, "ts_envoi": "2026-12-09T14:05:01.123+00:00"}
Les données ne sont PAS nettoyées : les anomalies du fichier sont conservées.
Le champ « retarde » vaut true seulement pour les retards injectés par l'option --retard-pct.
"""
import argparse
import json
import math
import time
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

FICHIER = "/projet/data/courses_2026-04.csv.gz"
SERVEUR = "kafka:9092"
ENTIERS = {"course_id", "vendeur", "passagers", "zone_depart", "zone_arrivee", "type_paiement"}


def arguments():
    p = argparse.ArgumentParser(description="Producteur Kafka des courses de taxis")
    p.add_argument("--mode", choices=["historique", "demo"], required=True)
    p.add_argument("--du", required=True, help="date de début incluse, ex. 2026-04-01")
    p.add_argument("--au", required=True, help="date de fin exclue, ex. 2026-04-24")
    p.add_argument("--topic", default="courses")
    p.add_argument("--partitions", type=int, default=6,
                   help="nombre de partitions si le topic doit être créé")
    p.add_argument("--cle", choices=["zone_depart", "course_id", "aucune"], default="zone_depart",
                   help="clé des messages Kafka (à justifier dans le rapport)")
    p.add_argument("--acceleration", type=float, default=60.0, help="mode demo seulement")
    p.add_argument("--retard-pct", type=float, default=0.0,
                   help="mode demo : pourcentage de courses envoyées en retard")
    p.add_argument("--retard-max", type=float, default=15.0,
                   help="retard maximal injecté, en minutes de temps de l'événement")
    p.add_argument("--max", type=int, default=0, help="nombre maximal de messages (0 = tous)")
    p.add_argument("--graine", type=int, default=6303)
    return p.parse_args()


def creer_topic(nom, partitions):
    admin = AdminClient({"bootstrap.servers": SERVEUR})
    if nom in admin.list_topics(timeout=10).topics:
        n = len(admin.list_topics(timeout=10).topics[nom].partitions)
        print(f"Topic « {nom} » déjà présent ({n} partitions).")
        return
    futur = admin.create_topics([NewTopic(nom, num_partitions=partitions, replication_factor=1)])
    futur[nom].result()
    print(f"Topic « {nom} » créé avec {partitions} partitions.")


def charger(args):
    """Lit le fichier, garde la période demandée et trie par heure d'envoi."""
    table = pd.read_csv(FICHIER, parse_dates=["debut", "fin"])
    n_total = len(table)
    garde = (table["fin"] >= args.du) & (table["fin"] < args.au)
    table = table[garde].reset_index(drop=True)

    # Retards injectés (mode demo) : la course garde sa vraie heure de fin,
    # mais elle est ENVOYÉE plus tard.
    rng = np.random.default_rng(args.graine)
    fin = table["fin"].to_numpy().astype("datetime64[us]").astype(np.int64)
    retarde = np.zeros(len(table), dtype=bool)
    envoi = fin.copy()
    if args.mode == "demo" and args.retard_pct > 0:
        retarde = rng.random(len(table)) < args.retard_pct / 100
        delai = rng.uniform(1, args.retard_max, len(table)) * 60 * 1_000_000
        envoi = np.where(retarde, fin + delai.astype(np.int64), fin)
    ordre = np.argsort(envoi, kind="stable")
    table = table.iloc[ordre].reset_index(drop=True)
    table["retarde"] = retarde[ordre]
    print(f"{n_total:,} courses dans le fichier ; {len(table):,} retenues pour "
          f"[{args.du}, {args.au}) ; {int(retarde.sum()):,} envoyées en retard.".replace(",", " "))
    return table, envoi[ordre]


def nettoyer_valeur(cle, v):
    """Convertit une valeur Arrow en valeur JSON (sans rien corriger d'autre)."""
    if v is None or v is pd.NaT:
        return None
    if isinstance(v, (pd.Timestamp, datetime)):
        return v.strftime("%Y-%m-%dT%H:%M:%S")
    if isinstance(v, (np.bool_, bool)):
        return bool(v)
    if isinstance(v, np.integer):
        return int(v)
    if isinstance(v, np.floating):
        v = float(v)
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return None
        if cle in ENTIERS and v.is_integer():
            return int(v)
        return round(v, 2)
    return v


def main():
    args = arguments()
    creer_topic(args.topic, args.partitions)
    table, envoi = charger(args)

    producteur = Producer({"bootstrap.servers": SERVEUR, "linger.ms": 20,
                           "compression.type": "lz4",
                           "queue.buffering.max.messages": 500000})
    t0_mur = time.monotonic()
    t0_evt = envoi[0] if len(envoi) else 0
    envoyes, dernier_affichage = 0, time.monotonic()

    colonnes = list(table.columns)
    for debut_lot in range(0, len(table), 20000):
        lot = [dict(zip(colonnes, ligne)) for ligne in
               table.iloc[debut_lot:debut_lot + 20000].itertuples(index=False, name=None)]
        for i, ligne in enumerate(lot):
            if args.mode == "demo":   # attendre l'heure « accélérée » de l'événement
                cible = (envoi[debut_lot + i] - t0_evt) / 1_000_000 / args.acceleration
                attente = cible - (time.monotonic() - t0_mur)
                if attente > 0:
                    time.sleep(attente)
            message = {k: nettoyer_valeur(k, v) for k, v in ligne.items()}
            message["ts_envoi"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
            cle = None if args.cle == "aucune" else str(message[args.cle])
            while True:
                try:
                    producteur.produce(args.topic, key=cle, value=json.dumps(message))
                    break
                except BufferError:          # file d'attente pleine : laisser Kafka respirer
                    producteur.poll(0.5)
            producteur.poll(0)
            envoyes += 1
            if args.max and envoyes >= args.max:
                break
            if time.monotonic() - dernier_affichage > 5:
                duree = time.monotonic() - t0_mur
                print(f"  {envoyes:,} messages ; {envoyes / duree:,.0f} messages/s ; "
                      f"heure des courses : {message['fin']}".replace(",", " "))
                dernier_affichage = time.monotonic()
        if args.max and envoyes >= args.max:
            break

    producteur.flush()
    duree = time.monotonic() - t0_mur
    print(f"Terminé : {envoyes:,} messages en {duree:,.1f} s "
          f"({envoyes / max(duree, 1e-9):,.0f} messages/s).".replace(",", " "))


if __name__ == "__main__":
    main()
