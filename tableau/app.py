"""INF6303 - Projet de session - Tableau de bord  [À COMPLÉTER : TODO 6]

Lit la vue de service (MongoDB, base « projet ») et se rafraîchit toutes les 5 secondes.
Ouvert automatiquement par Docker : http://localhost:8501
Après une modification de ce fichier, rechargez simplement la page du navigateur.

Collections écrites par l'étape 3 :
  indicateurs_15min : debut, fin_fenetre, nb_courses, revenu_total, distance_moy_km, duree_moy_min
  indicateur_mandat : (TODO 2) indicateur propre au mandat du groupe (colonne debut + vos colonnes)
  erreur_modele     : (TODO 3) debut, nb_courses, cible_reelle_moy, prediction_moy,
                      erreur_abs_moy (régression) ou exactitude (classification)
  latence           : ts, nb_messages, mediane_ms, p95_ms
  progression       : ts, requete, watermark, rejetees_par_watermark_dernier_lot

Exigence : au moins QUATRE visualisations, chacune répondant à une question d'affaires.
Deux sont fournies ; ajoutez-en au moins deux (TODO 6).
"""
from datetime import datetime

import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo import DESCENDING, MongoClient
from pymongo.errors import PyMongoError

WATERMARK_MIN = 20          # watermark de l'étape 3 (temps de l'événement)
SEUIL, MIN_DEPARTS = 2.0, 10

st.set_page_config(page_title="VTC Gatineau–Ottawa en temps réel", layout="wide")
st.title("VTC Gatineau–Ottawa en temps réel")
st.caption("INF6303 - Projet de session - courses d'avril 2026 rejouées en temps réel accéléré")


@st.cache_resource
def base():
    return MongoClient("mongodb://inf6303:inf6303@mongo:27017/?authSource=admin",
                       serverSelectionTimeoutMS=3000)["projet"]


def lire(collection, tri="debut", limite=200):
    """Documents les plus récents ; tableau vide si la collection n'existe pas encore."""
    docs = list(base()[collection].find({}, {"_id": 0}).sort(tri, DESCENDING).limit(limite))
    return pd.DataFrame(docs)


def etat_fenetre(debut, derniere):
    """Une fenêtre est définitive quand le watermark l'a dépassée : son heure de fin plus le
    watermark est antérieure à l'heure des courses les plus récentes (fin de la dernière
    fenêtre reçue). Avant, des courses en retard peuvent encore s'y ajouter."""
    fin_fenetre = pd.Timestamp(debut) + pd.Timedelta(minutes=15)
    temps_evenement = pd.Timestamp(derniere) + pd.Timedelta(minutes=15)
    if fin_fenetre > temps_evenement - pd.Timedelta(minutes=15):
        return "en cours"
    if fin_fenetre + pd.Timedelta(minutes=WATERMARK_MIN) > temps_evenement:
        return f"provisoire (des courses en retard de moins de {WATERMARK_MIN} min peuvent s'ajouter)"
    return "définitive"


@st.fragment(run_every="5s")
def tableau_de_bord():
    try:
        ind = lire("indicateurs_15min")
        lat = lire("latence", tri="ts", limite=50)
    except PyMongoError:
        st.error("MongoDB est injoignable : vérifiez que le service « mongo » tourne "
                 "(docker compose ps). Nouvel essai dans 5 secondes.")
        return
    st.caption(f"Actualisé à {datetime.now():%H:%M:%S} · temps des courses rejouées : "
               "heure de FIN de course, fenêtres de 15 minutes")
    if ind.empty:
        st.info("En attente des premiers résultats : lancez l'étape 3, puis le producteur en mode demo.")
        return
    ind = ind.sort_values("debut")
    derniere = ind.iloc[-1]

    # Visualisation 1 [FOURNIE] : indicateurs clés de la dernière fenêtre
    st.subheader(f"Dernière fenêtre : {derniere['debut']:%Y-%m-%d %H:%M}")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Courses (15 min)", f"{int(derniere['nb_courses']):,}".replace(",", " "))
    c2.metric("Revenu (15 min)", f"{derniere['revenu_total']:,.0f} $".replace(",", " "))
    c3.metric("Durée moyenne", f"{derniere['duree_moy_min']} min")
    if not lat.empty:
        c4.metric("Latence médiane", f"{lat['mediane_ms'].median() / 1000:.1f} s")

    # Visualisation 2 [FOURNIE] : courses par fenêtre de 15 minutes
    st.plotly_chart(px.line(ind, x="debut", y="nb_courses", markers=True,
                            title="Courses terminées par fenêtre de 15 minutes",
                            labels={"debut": "Début de la fenêtre", "nb_courses": "Courses"}),
                    use_container_width=True)

    # TODO 6 - Visualisations du mandat M1 (tension de la demande), du modèle et du pipeline
    mandat = lire_dernieres_fenetres("indicateur_mandat", heures=6)
    if mandat.empty:
        st.info("Indicateur du mandat : en attente (requête « indicateur_mandat » de l'étape 3).")
    else:
        visualisations_tension(mandat)
    visualisation_modele(lire("erreur_modele", limite=96))
    visualisation_pipeline(lat, lire("progression", tri="ts", limite=300))


# ---------------------------------------------------------------------------
# TODO 6 - Fonctions des visualisations supplémentaires
# ---------------------------------------------------------------------------
# Coordonnées des zones 1 à 47 (data/zones.csv ; 48 et 49 n'ont pas de position)
COORDS = {1: (45.43, -75.7033), 2: (45.4386, -75.7078), 3: (45.4402, -75.72), 4: (45.4356, -75.7279),
          5: (45.43, -75.7459), 6: (45.4197, -75.7346), 7: (45.4222, -75.72), 8: (45.4177, -75.7025),
          9: (45.48, -75.6339), 10: (45.4908, -75.6317), 11: (45.5075, -75.6431),
          12: (45.4892, -75.6575), 13: (45.4865, -75.6755), 14: (45.4749, -75.6699),
          15: (45.4612, -75.6654), 16: (45.4698, -75.6474), 17: (45.4673, -75.6285),
          18: (45.4, -75.8154), 19: (45.4102, -75.8353), 20: (45.413, -75.8655),
          21: (45.3869, -75.8656), 22: (45.379, -75.8303), 23: (45.57, -75.4307),
          24: (45.5819, -75.4598), 25: (45.55, -75.4665), 26: (45.42, -75.6814),
          27: (45.423, -75.6907), 28: (45.4333, -75.695), 29: (45.4248, -75.7019),
          30: (45.42, -75.7157), 31: (45.4119, -75.7066), 32: (45.408, -75.695),
          33: (45.4094, -75.6799), 34: (45.44, -75.5618), 35: (45.4562, -75.5767),
          36: (45.4704, -75.6149), 37: (45.44, -75.6306), 38: (45.4229, -75.604),
          39: (45.4028, -75.5595), 40: (45.36, -75.7642), 41: (45.3986, -75.7562),
          42: (45.3745, -75.8047), 43: (45.3811, -75.8622), 44: (45.3369, -75.8683),
          45: (45.3178, -75.8137), 46: (45.3323, -75.7685), 47: (45.322, -75.668)}


def lire_dernieres_fenetres(collection, heures=6):
    """Toutes les zones des dernières fenêtres (une fenêtre = jusqu'à 49 documents)."""
    dernier = base()[collection].find_one({}, {"debut": 1}, sort=[("debut", DESCENDING)])
    if not dernier:
        return pd.DataFrame()
    depuis = dernier["debut"] - pd.Timedelta(hours=heures)
    return pd.DataFrame(list(base()[collection].find({"debut": {"$gte": depuis}}, {"_id": 0})))


def visualisations_tension(mandat):
    mandat = mandat[mandat["zone_id"] <= 47].sort_values("debut")
    # Les fenêtres les plus récentes sont encore incomplètes (courses en cours) : on montre
    # la dernière fenêtre COMPLÈTE, c'est-à-dire l'avant-dernière reçue.
    fenetres = sorted(mandat["debut"].unique())
    courante = fenetres[-2] if len(fenetres) > 1 else fenetres[-1]
    instant = mandat[mandat["debut"] == courante].copy()
    alertes = instant[instant["en_tension"]].sort_values("ratio_normale", ascending=False)

    # Visualisation 3 : où envoyer des chauffeurs MAINTENANT ? (carte des zones)
    st.subheader(f"Tension de la demande - fenêtre de {pd.Timestamp(courante):%Y-%m-%d %H:%M}")
    st.caption(f"Fenêtre {etat_fenetre(courante, fenetres[-1])}. Indicateur : courses TERMINÉES "
               "dans la fenêtre, comptées dans leur zone de prise en charge (estimation indirecte "
               "de la demande, qui ne voit pas les clients non servis). Normale : médiane "
               "historique (1er au 23 avril) des départs du même créneau (zone, type de jour, "
               f"heure), divisée par 4. Alerte : au moins {SEUIL:g} fois la normale ET au moins "
               f"{MIN_DEPARTS} départs. Zones 48 (inconnue) et 49 (hors région) exclues.")
    c1, c2, c3 = st.columns(3)
    c1.metric("Zones en tension", len(alertes))
    c2.metric("Départs dans ces zones", int(alertes["nb_departs"].sum()))
    c3.metric("Ratio maximal", f"{instant['ratio_normale'].max():.1f} x la normale")
    instant["lat"] = instant["zone_id"].map(lambda z: COORDS[z][0])
    instant["lon"] = instant["zone_id"].map(lambda z: COORDS[z][1])
    instant["etat"] = instant["en_tension"].map({True: "En tension", False: "Normale"})
    gauche, droite = st.columns([3, 2])
    carte = px.scatter_mapbox(
        instant, lat="lat", lon="lon", size="nb_departs", color="etat", size_max=40,
        color_discrete_map={"En tension": "#d62728", "Normale": "#1f77b4"},
        hover_name="zone", hover_data={"secteur": True, "nb_departs": True,
                                       "normale_15min": True, "ratio_normale": True,
                                       "lat": False, "lon": False, "etat": False},
        zoom=9.6, center={"lat": 45.42, "lon": -75.71}, height=430,
        title="Où envoyer des chauffeurs ? Départs par zone (taille) et zones en tension (rouge)")
    carte.update_layout(mapbox_style="open-street-map",  # sans clé d'API (carto exige une clé)
                         margin={"l": 0, "r": 0, "t": 40, "b": 0})
    gauche.plotly_chart(carte, use_container_width=True)
    droite.markdown(f"**Alertes actives** (départs ≥ {SEUIL:g} x la normale et ≥ {MIN_DEPARTS} départs)")
    if alertes.empty:
        droite.success("Aucune zone en tension dans cette fenêtre.")
    else:
        droite.dataframe(alertes[["zone", "secteur", "nb_departs", "normale_15min", "ratio_normale"]]
                         .rename(columns={"nb_departs": "départs (15 min)",
                                          "normale_15min": "normale (départs)",
                                          "ratio_normale": "ratio (x la normale)"}),
                         hide_index=True, use_container_width=True)
        droite.caption("Zones à examiner en priorité. Le nombre de chauffeurs à envoyer dépend "
                       "de l'offre disponible, que ce tableau de bord ne connaît pas.")

    # Visualisation 4 : la tension est-elle passagère ou persistante ? (ratio dans le temps)
    pires = (mandat[mandat["en_tension"]].groupby("zone")["ratio_normale"].max()
             .sort_values(ascending=False).head(5).index)
    if len(pires):
        suivi = mandat[mandat["zone"].isin(pires)]
        fig = px.line(suivi, x="debut", y="ratio_normale", color="zone", markers=True,
                      log_y=True, title="Les zones les plus tendues des 6 dernières heures : "
                                        "la tension dure-t-elle ? (échelle logarithmique)",
                      labels={"debut": "Début de la fenêtre", "ratio_normale": "Départs / normale"})
        fig.add_hline(y=2, line_dash="dash", line_color="red", annotation_text="seuil d'alerte (2 x)")
        st.plotly_chart(fig, use_container_width=True)

    # Visualisation 5 : quels secteurs concentrent la demande, comparée à leur normale ?
    secteurs = (mandat.groupby(["debut", "secteur"])
                .agg(departs=("nb_departs", "sum"), normale=("normale_15min", "sum")).reset_index())
    secteurs["ratio"] = (secteurs["departs"] / secteurs["normale"].clip(lower=0.5)).round(2)
    fig = px.density_heatmap(secteurs, x="debut", y="secteur", z="ratio", histfunc="avg",
                             nbinsx=len(secteurs["debut"].unique()), color_continuous_scale="RdBu_r",
                             range_color=[0, 2],
                             title="Demande de chaque secteur par rapport à sa normale "
                                   "(rouge : au-dessus, bleu : en dessous)",
                             labels={"debut": "Début de la fenêtre", "ratio": "ratio"})
    st.plotly_chart(fig, use_container_width=True)


def visualisation_modele(err):
    # Visualisation 6 : peut-on se fier à la durée annoncée au client ?
    if err.empty:
        st.info("Modèle : en attente (lancez l'étape 3 avec --modele).")
        return
    err = err.sort_values("debut")
    st.subheader("Durée prédite à la prise en charge (modèle MLlib appliqué au flux)")
    st.caption("Le flux publie les courses une fois terminées : la prédiction n'utilise que ce qui "
               "est connu au départ (zones, distance estimée entre zones, heure, jour, passagers) ; "
               "elle est ensuite comparée à la durée réelle.")
    c1, c2 = st.columns(2)
    c1.metric("Erreur absolue moyenne (dernière heure)",
              f"{err.tail(4)['erreur_abs_moy'].mean():.1f} min")
    c2.metric("Biais (dernière heure)", f"{err.tail(4)['biais'].mean():+.1f} min",
              help="> 0 : le modèle surestime la durée ; < 0 : il la sous-estime")
    long = err.melt(id_vars="debut", value_vars=["cible_reelle_moy", "prediction_moy"],
                    var_name="série", value_name="minutes")
    long["série"] = long["série"].map({"cible_reelle_moy": "durée réelle",
                                       "prediction_moy": "durée prédite"})
    fig = px.line(long, x="debut", y="minutes", color="série",
                  title="Durée moyenne réelle et prédite par fenêtre de 15 minutes",
                  labels={"debut": "Début de la fenêtre"})
    fig.add_bar(x=err["debut"], y=err["erreur_abs_moy"], name="erreur absolue moyenne",
                opacity=0.35)
    st.plotly_chart(fig, use_container_width=True)


def visualisation_pipeline(lat, prog):
    # Visualisation 7 : le pipeline suit-il le flux ? (latence et retards rejetés)
    if lat.empty:
        return
    st.subheader("Santé du pipeline")
    lat = lat.sort_values("ts")
    fig = px.line(lat, x="ts", y=["mediane_ms", "p95_ms"],
                  title="Latence par micro-lot : publication Kafka -> traitement Spark "
                        "(médiane et 95e centile de chaque lot)",
                  labels={"ts": "Heure", "value": "millisecondes", "variable": "mesure"})
    gauche, droite = st.columns(2)
    gauche.plotly_chart(fig, use_container_width=True)
    if not prog.empty and "rejetees_par_watermark_dernier_lot" in prog:
        rej = (prog.groupby("requete")["rejetees_par_watermark_dernier_lot"].sum()
               .reset_index(name="rejetées"))
        if rej["rejetées"].sum() == 0:
            droite.metric(f"Courses rejetées par le watermark ({prog['watermark'].iloc[0]})", 0,
                          help="Aucune course en retard n'a dépassé le watermark")
            return
        droite.plotly_chart(px.bar(rej, x="requete", y="rejetées",
                                   title=f"Courses en retard rejetées par le watermark "
                                         f"({prog['watermark'].iloc[0]})",
                                   labels={"requete": "requête"}), use_container_width=True)


tableau_de_bord()
