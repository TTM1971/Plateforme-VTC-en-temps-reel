"""INF6303 - Projet de session - Étape 0 : vérifier les données fournies  [FOURNI]

Les données sont FOURNIES dans le dossier data/ (aucun téléchargement, aucune génération) :
  - courses_2026-04.csv.gz : les courses d'avril 2026 d'une plateforme de VTC de la
    région de Gatineau–Ottawa (environ 2 millions de lignes, données simulées) ;
  - zones.csv              : les 49 zones (numéro, secteur, nom, coordonnées) ;
  - MANIFESTE.json         : nombre de lignes et somme SHA-256 de chaque fichier.
Ce programme recalcule les sommes SHA-256, compte les lignes et compare au manifeste.

Lancement :  docker compose exec outils python 00_verifier_donnees.py
"""
import gzip
import hashlib
import json
import sys

DOSSIER = "/projet/data"


def sha256(chemin):
    h = hashlib.sha256()
    with open(chemin, "rb") as f:
        for bloc in iter(lambda: f.read(1 << 20), b""):
            h.update(bloc)
    return h.hexdigest()


def compter_lignes(chemin):
    ouvrir = gzip.open if chemin.endswith(".gz") else open
    with ouvrir(chemin, "rt", encoding="utf-8") as f:
        return sum(1 for _ in f) - 1          # moins l'en-tête


with open(f"{DOSSIER}/MANIFESTE.json", encoding="utf-8") as f:
    manifeste = json.load(f)

tout_va_bien = True
for nom, attendu in manifeste["fichiers"].items():
    chemin = f"{DOSSIER}/{nom}"
    try:
        empreinte, lignes = sha256(chemin), compter_lignes(chemin)
    except FileNotFoundError:
        print(f"MANQUANT : {nom}")
        tout_va_bien = False
        continue
    ok = empreinte == attendu["sha256"] and lignes == attendu["lignes"]
    tout_va_bien &= ok
    print(f"{'OK      ' if ok else 'DIFFÉRENT'} {nom:28s} {lignes:>12,} lignes".replace(",", " "))

if not tout_va_bien:
    sys.exit("Les données ne correspondent pas au manifeste : recopiez le dossier data/ d'origine.")
print("Données conformes au manifeste.")
