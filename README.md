# INF6303 – Projet de session : une plateforme de VTC en temps réel

**Remise finale de l'équipe 5 – mandat M1 : tension de la demande** (UQO, automne 2026).

## 0. État de la remise

- Le mandat **M1** est configuré (`MANDAT = "M1"` dans `src/commun.py`) : indicateur de tension par zone et par fenêtre de 15 minutes, modèle de la **durée** des courses (régression), expérience approfondie de **reprise après panne**.
- **Tous les TODO sont faits** (0 à 6). Aucun programme n'est à compléter ou à modifier avant l'exécution.
- Les **données ne sont pas dans l'archive**, comme le demande l'énoncé : recopiez le dossier `data/` d'origine du professeur (`courses_2026-04.csv.gz`, `zones.csv`, `MANIFESTE.json`) à la racine du projet.
- Toutes les commandes se lancent **depuis la racine de l'archive décompressée** (le dossier qui contient `compose.yaml`).
- Chaque expérience écrit dans ses propres collections MongoDB et ses propres checkpoints (option `--nom`). Rejouer plusieurs fois la même journée crée des **doublons dans Kafka et dans HDFS** : les programmes 04 à 07 comptent les `course_id` distincts, mais le flux compte les messages. Pour une démonstration propre, partez d'un environnement neuf.
- Le rapport (PDF) présente les résultats ; les fichiers de `resultats/` en sont la source.

## 1. Contenu

```
├── compose.yaml                   # services Docker (Kafka, HDFS, Spark, MongoDB, outils, tableau)
├── docker/, conf/, hadoop-config/ # images et configuration (fournies)
├── src/
│   ├── commun.py                  # mandat, schéma, règles de qualité R0 à R7, normale, caractéristiques du modèle
│   ├── 00_verifier_donnees.py     # contrôle des données fournies (manifeste)
│   ├── 01_producteur.py           # publication des courses dans Kafka (historique ou démonstration)
│   ├── 02_flux_archivage.py       # Kafka -> HDFS (zone brute, zone nettoyée)
│   ├── 03_flux_indicateurs.py     # Kafka -> fenêtres de 15 min -> MongoDB : ville, tension M1, modèle, latence
│   ├── 04_analyse_lots.py         # qualité, requêtes Spark SQL, normale de la demande, plans d'exécution
│   ├── 05_entrainement_modele.py  # modèles MLlib de la durée : entraînement, validation, test
│   ├── 06_controle_pipeline.py    # contrôle de bout en bout, dont la comparaison clé par clé flux / lots
│   ├── 07_analyses_complementaires.py  # réconciliation des volumes, nettoyage séquentiel, seuils, normales
│   └── 08_mesurer_reprise.py      # chronométrage d'une reprise après panne
├── tableau/app.py                 # tableau de bord Streamlit (http://localhost:8501)
├── resultats/                     # résultats JSON et plans d'exécution cités dans le rapport
├── INF6303_Equipe5_M1_Rapport_final.pdf, INF6303_Equipe5_M1_Presentation.pdf, video_secours_2min.mp4
└── data/                          # À AJOUTER : données du professeur (non remises)
```

## 2. Prérequis et versions

| Élément | Exigence |
|---|---|
| Docker Desktop | version récente, démarré ; **8 Go de mémoire au minimum** (Settings › Resources) |
| Espace disque | 15 Go libres |
| Internet | au premier lancement seulement (images Docker, connecteur Kafka) |

| Service | Image ou paquet | Rôle |
|---|---|---|
| kafka | `apache/kafka:4.3.0` (KRaft, 1 broker) | ingestion |
| namenode, datanode | `apache/hadoop:3.4.3` | HDFS : zones brute et nettoyée, normale, modèle, checkpoints |
| mongo | `mongo:8.0.30-noble` | vue de service du tableau de bord |
| spark | `apache/spark:4.2.1-python3` + numpy, pymongo ; connecteur `spark-sql-kafka-0-10_2.13:4.2.1` | Structured Streaming, Spark SQL, MLlib |
| outils | `python:3.11-slim` + pandas, confluent-kafka | vérification des données et producteur |
| tableau | `python:3.11-slim` + streamlit 1.40.2, pymongo, pandas, plotly | tableau de bord |

## 3. Données

- `courses_2026-04.csv.gz` : 2 060 876 courses (données simulées par le professeur). Le temps de l'événement est l'heure de **fin** de course, en heure locale.
- `zones.csv` : 49 zones (secteur, nom, latitude, longitude) ; 48 = zone inconnue, 49 = hors région, sans position.
- `distance_km` est la distance **parcourue** : elle n'est connue qu'à la fin de la course, et le modèle retenu ne l'utilise pas (voir l'étape 6).

## 4. Procédures

Ouvrez PowerShell à la racine du projet. Prévoyez trois terminaux pour la démonstration (archivage, indicateurs, producteur).

| Procédure | Objectif | Section |
|---|---|---|
| Installation | construire et démarrer les services | 4.1 |
| Vérification | contrôler les données | 4.2 |
| Chargement historique | alimenter Kafka et HDFS (1er au 23 avril) | 4.3 |
| Nettoyage | reconstruire la zone nettoyée en rejouant Kafka | 4.4 |
| Analyses en lots | normale de la demande, requêtes SQL, analyses complémentaires | 4.5 |
| Apprentissage | entraîner, valider, tester et enregistrer le modèle | 4.6 |
| Démonstration | indicateurs en continu et tableau de bord (24 au 30 avril) | 4.7 |
| Reprise après panne | configurations C0 à C5 | 4.8 |
| Watermark | pertes de courses en retard selon le watermark | 4.9 |
| Débit et latence | rejeux accélérés | 4.10 |
| Arrêt et reprise | conserver ou réinitialiser l'environnement | 4.11 |

### 4.1 Installation (5 à 10 minutes la première fois)
```powershell
docker compose up -d --build
docker compose ps          # tous les services doivent être « running »
```
Interfaces : HDFS <http://localhost:9870> · Spark <http://localhost:4040> (puis 4041, 4042) · tableau de bord <http://localhost:8501>.

### 4.2 Vérification des données
```powershell
docker compose exec outils python 00_verifier_donnees.py
```

### 4.3 Chargement de l'historique
```powershell
# terminal 1 (laisser tourner)
docker compose exec spark spark-submit 02_flux_archivage.py
# terminal 2 (une seule fois : chaque lancement republie les mêmes courses)
docker compose exec outils python 01_producteur.py --mode historique --du 2026-04-01 --au 2026-04-24
docker compose exec namenode hdfs dfs -du -h /projet
```

### 4.4 Nettoyage (rejeu de Kafka avec les règles de `commun.py`)
```powershell
# terminal 1 : Ctrl+C, puis
docker compose exec namenode hdfs dfs -rm -r -f /projet/nettoyee /projet/checkpoints/zone_nettoyee
docker compose exec spark spark-submit 02_flux_archivage.py
```

### 4.5 Analyses en lots (04 écrit la normale dans HDFS : à lancer avant 03)
```powershell
docker compose exec spark spark-submit 04_analyse_lots.py
docker compose exec spark spark-submit --driver-memory 2g 07_analyses_complementaires.py
```

### 4.6 Apprentissage
```powershell
docker compose exec spark spark-submit --driver-memory 3g 05_entrainement_modele.py
```
Si la mémoire manque, arrêtez l'archivage (terminal 1) le temps de l'entraînement.

### 4.7 Démonstration
```powershell
# terminal 2 : indicateurs en continu, AVANT le producteur
docker compose exec spark spark-submit 03_flux_indicateurs.py --modele
# terminal 3 : dernière semaine d'avril, une heure de courses par minute, 2 % de retards
docker compose exec outils python 01_producteur.py --mode demo --du 2026-04-24 --au 2026-05-01 --acceleration 60 --retard-pct 2
# après la fin du producteur
docker compose exec spark spark-submit 06_controle_pipeline.py --depuis 2026-04-24 --jusqua 2026-05-01
```

### 4.8 Reprise après panne (rejeu du 30 avril à ×120, 2 % de retards)
```powershell
docker compose exec spark spark-submit 03_flux_indicateurs.py --nom c1
docker compose exec spark python3 08_mesurer_reprise.py --nom c1 --acceleration 120 --debut-courses "2026-04-30 00:00" --duree 14
docker compose exec outils python 01_producteur.py --mode demo --du 2026-04-30 --au 2026-05-01 --acceleration 120 --retard-pct 2
# environ 6 min plus tard : panne, puis relance (voir le tableau), puis après la fin du producteur :
docker compose exec spark spark-submit 06_controle_pipeline.py --nom c1 --depuis 2026-04-30 --jusqua 2026-05-01 --sortie controle_c1.json --essai "arrêt propre 1 min"
```
| Essai | Panne | Relance |
|---|---|---|
| c0 | aucune (témoin) | — |
| c1 / c2 | Ctrl+C dans le terminal de 03 | après 1 min / 5 min, même commande |
| c3 | `docker compose restart spark` | relancer 02, puis 03 |
| c4 | `docker compose stop mongo` | `docker compose start mongo` après 1 min ; relancer 03 s'il s'est arrêté |
| c5 | Ctrl+C, puis `docker compose exec namenode hdfs dfs -rm -r -f "/projet/checkpoints/c5_*"` | même commande |

### 4.9 Watermark (retards de 1 à 60 minutes)
```powershell
docker compose exec spark spark-submit 03_flux_indicateurs.py --nom wm2b --watermark "2 minutes"
docker compose exec outils python 01_producteur.py --mode demo --du 2026-04-30 --au 2026-05-01 --acceleration 120 --retard-pct 5 --retard-max 60
docker compose exec spark spark-submit 06_controle_pipeline.py --nom wm2b --depuis 2026-04-30 --jusqua 2026-05-01 --sortie controle_wm2b.json
```
Même chose avec 5, 10, 20 et 60 minutes (`wm5b`, `wm10b`, `wm20b`, `wm60b`).

### 4.10 Débit et latence
```powershell
docker compose exec spark spark-submit 03_flux_indicateurs.py --nom lat240
docker compose exec outils python 01_producteur.py --mode demo --du 2026-04-30 --au 2026-05-01 --acceleration 240 --retard-pct 2
docker compose exec spark spark-submit 06_controle_pipeline.py --nom lat240 --depuis 2026-04-30 --jusqua 2026-05-01 --sortie controle_lat240.json
```
Même chose avec `--acceleration 1000` (`lat1000`).

### 4.11 Arrêt, reprise, réinitialisation
```powershell
docker compose stop          # arrêter ; HDFS, Kafka et MongoDB sont conservés
docker compose start         # reprendre
```
**Commande destructive**, à n'utiliser que pour repartir volontairement de zéro (elle efface Kafka, HDFS et MongoDB ; il faut ensuite refaire 4.3 à 4.6) :
```powershell
docker compose down -v
```

## 5. Résultats attendus

| Étape | Résultat attendu | Fichier |
|---|---|---|
| 4.2 Vérification | deux fichiers « OK » | — |
| 4.3 Chargement historique | 1 570 915 messages (courses terminées du 1er au 23 avril) | `analyse_lots.json`, `analyses_complementaires.json` |
| 4.4 Nettoyage | 1 543 017 courses, 0 doublon (taux de rejet 1,78 %) | idem |
| 4.5 Normale | 3 384 cellules (47 zones × 3 types de jour × 24 heures) ; 709 fenêtres en tension dans l'historique au seuil 2 | `analyse_lots.json` |
| 4.6 Apprentissage | modèle retenu : GBT, distance estimée ; test : MAE ≈ 3,65 min, R² ≈ 0,87 ; modèle dans `/projet/modeles/M1` | `modele.json` |
| 4.7 Démonstration | 479 589 courses comptées, écart nul avec les lots, 0 divergence clé par clé | `controle.json`, `controle_cle_demo.json` |
| 4.8 Pannes C1 à C4 | écart nul ; C5 : environ 11 000 courses perdues | `controle_c*.json` |

## 6. Dépannage

| Symptôme | Solution |
|---|---|
| `spark-submit` manque de mémoire | augmentez la mémoire de Docker ; au plus deux programmes Spark à la fois |
| l'archivage n'écrit rien | vérifiez que le producteur a publié (`docker compose logs kafka`) et que HDFS tourne |
| le tableau de bord reste « en attente » | lancez 03 **avant** le producteur ; « MongoDB injoignable » : `docker compose ps` |
| erreur de checkpoint après une modification d'une requête | changez `--nom`, ou effacez le dossier `/projet/checkpoints/...` correspondant |
| HDFS en « safe mode » | attendez 30 secondes et relancez |

## 7. Remise

Archive `.zip` : rapport (PDF), diapositives (PDF), vidéo de secours, ce `README.md`, `compose.yaml`, `src/`, `tableau/app.py`, `resultats/`, et les dossiers `docker/`, `conf/`, `hadoop-config/`. Ni `data/`, ni volumes Docker, ni checkpoints.

## 8. Équipe

**Équipe 5 – Mandat M1 : tension de la demande** (cible du modèle : `duree`, régression ; expérience approfondie : reprise après panne). Présentation : 9 décembre 2026.

Le travail a été réalisé en commun : chaque membre a participé à la construction du pipeline, à l'entraînement des modèles et à la discussion des résultats.

| Membre | Contributions |
|---|---|
| SADJUE KWENDJI Carbrel Leroux | construction du pipeline, entraînement des modèles, discussion des résultats |
| Fohom Kammeugne, Ghislain Brice | construction du pipeline, entraînement des modèles, discussion des résultats |
| Mabey Insa, Rachidatou | construction du pipeline, entraînement des modèles, discussion des résultats |
| Ngatchou Nzogang, Hervane | construction du pipeline, entraînement des modèles, discussion des résultats |
| Tambat, Tresor Megane | construction du pipeline, entraînement des modèles, discussion des résultats |

### Ce que l'équipe a ajouté ou modifié

| Fichier | Ajout ou modification |
|---|---|
| `src/commun.py` | `MANDAT = "M1"` ; règles R1 à R7 dans la liste ordonnée `REGLES` ; `type_jour`, `calculer_normale` ; configurations de caractéristiques et `ajouter_distance_estimee` (haversine entre centres de zones) ; **correction** : `ZONES_CSV` préfixé par `file://` (sinon Spark cherchait le fichier dans HDFS) ; emplacements modifiables par variables `PROJET_*` (sans effet dans Docker) |
| `src/03_flux_indicateurs.py` | indicateur de tension (jointures flux-statique avec les zones et la normale) ; zones 48 et 49 sans normale, donc sans ratio ; erreur du modèle sur le flux ; suivi de **chaque** micro-lot par un écouteur Spark (remplace le relevé fourni, toutes les 30 s) |
| `src/04_analyse_lots.py` | profil des anomalies ; requêtes 2 (normale) et 3 (seuil) ; second plan d'exécution |
| `src/05_entrainement_modele.py` | protocole entraînement / validation / test ; trois configurations de variables ; références, régression linéaire, forêt aléatoire, GBT ; erreurs par segment |
| `src/06_controle_pipeline.py` | options `--nom`, `--sortie`, `--jusqua`, `--essai` ; cohérence de l'indicateur du mandat ; comparaison **clé par clé** ; métadonnées ; Kafka facultatif |
| `src/07_analyses_complementaires.py`, `src/08_mesurer_reprise.py` | nouveaux (voir la section 1) |
| `tableau/app.py` | cinq visualisations ajoutées aux deux fournies ; fond OpenStreetMap (sans clé) ; état provisoire ou définitif des fenêtres ; message si MongoDB est injoignable |

Le producteur, l'archivage, le schéma, l'écriture idempotente dans MongoDB, les requêtes A et D de 03, les visualisations 1 et 2, Docker et la configuration sont ceux de la trousse.

## 9. Historique d'exécution

1. **Novembre et 1er décembre 2026** : procédure complète dans l'environnement Docker de l'équipe (historique publié une seule fois), puis démonstration, pannes C1 à C5, deux séries sur le watermark et deux rejeux de débit. Ces exécutions ont produit `analyse_lots.json`, les plans, `controle*.json` et `modele_v1_distance_parcourue.json`. Le modèle de la démonstration était alors la version 1, qui utilisait la distance parcourue.
2. **8 décembre 2026 (révision)** : la distance parcourue n'étant connue qu'à la fin de la course, le modèle a été refait (05), avec une sélection sur une période de validation distincte du test. Le programme 07 a ajouté les analyses complémentaires, et 03, 06 et 08 ont été complétés.
