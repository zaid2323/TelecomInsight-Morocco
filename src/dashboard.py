"""Restitution des tables Parquet et du suivi du flux avec Streamlit."""
from datetime import datetime
import json
import time

import plotly.graph_objects as go
import streamlit as st
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from .config import CHECKPOINTS, DATA, RESULTS
from .spark_session import create_spark

BLUE = "#174885"
TEAL = "#00869a"
PLUM = "#77549b"
COLORS = [BLUE, TEAL, PLUM, "#a45c23", "#526881"]
STREAM_ROOT = DATA / "streaming"
TECH = {"adsl": "ADSL", "mobile": "Internet mobile", "ftth": "Fibre FTTH",
        "liaisons_louees": "Liaisons louées", "autres_offres": "Autres offres"}


@st.cache_resource(show_spinner=False)
def spark_session():
    spark = create_spark()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def revision(path):
    return max((file.stat().st_mtime_ns for file in path.glob("part-*.parquet")), default=0)


@st.cache_data(show_spinner=False, max_entries=64)
def table(path, version, start=None, end=None, dimension=None, selection=None):
    frame = spark_session().read.parquet(path)
    if start is not None:
        frame = frame.where(F.col("date").between(F.lit(start).cast("date"), F.lit(end).cast("date")))
    if dimension is not None:
        frame = frame.where(F.col(dimension).isin(*selection))
    return [row.asDict() for row in frame.orderBy("date").collect()]


def read_json(path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def sql(name, start=None, end=None, dimension=None, selection=None):
    path = RESULTS / "sql" / name
    version = revision(path)
    if not version:
        st.info("Préparez les données et les tables SQL avec les commandes du README.")
        st.stop()
    return table(str(path), version, start, end, dimension, selection)


def fmt(value, decimals=0, suffix=""):
    if value is None:
        return "—"
    return f"{value:,.{decimals}f}".replace(",", "\u202f").replace(".", ",") + suffix


def quarter(day):
    if isinstance(day, str):
        day = datetime.fromisoformat(day).date()
    return f"T{(day.month - 1) // 3 + 1} {day.year}"


def header(title, caption):
    st.title(title)
    st.caption(caption)


def period(rows, with_year=False):
    dates = [row["date"] for row in rows]
    if with_year:
        year_control, left, right = st.columns(3)
        years = sorted({date.year for date in dates}, reverse=True)
        year = year_control.selectbox("Année", [None, *years], key="annee",
                                      format_func=lambda value: str(value) if value else "Toutes les années")
        if year:
            dates = [date for date in dates if date.year == year]
    else:
        left, right = st.columns(2)
    if st.session_state.get("debut") not in dates:
        st.session_state.pop("debut", None)
    with left:
        start = st.selectbox("Du trimestre", dates, format_func=quarter, key="debut")
    available = [date for date in dates if date >= start]
    if st.session_state.get("fin") not in available:
        st.session_state.pop("fin", None)
    with right:
        end = st.selectbox("Au trimestre", available, index=len(available) - 1,
                           format_func=quarter, key="fin")
    return start, end


def figure(ylabel):
    fig = go.Figure()
    fig.update_layout(
        template="plotly_white", height=330, margin=dict(l=12, r=15, t=18, b=10),
        font=dict(color="#122843", size=13), hovermode="x unified",
        legend=dict(orientation="h", y=-0.22, x=0, yanchor="top"),
        yaxis=dict(title=ylabel, gridcolor="#e4ebf3", zerolinecolor="#cbd6e4"),
        xaxis=dict(showgrid=False),
    )
    return fig


def lines(rows, series, ylabel, key):
    fig = figure(ylabel)
    fig.update_xaxes(tickformat="%m/%Y", hoverformat="%d/%m/%Y")
    for index, (field, title) in enumerate(series):
        fig.add_scatter(x=[r["date"] for r in rows], y=[r[field] for r in rows],
                        mode="lines+markers" if len(rows) <= 18 else "lines",
                        marker=dict(size=5), name=title,
                        line=dict(color=COLORS[index % len(COLORS)], width=2.6,
                                  dash="dash" if field == "naive" else "solid"),
                        connectgaps=False)
    st.plotly_chart(fig, width="stretch", key=key, config={"displaylogo": False})


def grouped(rows, field, title, labels, ylabel, key):
    st.subheader(title)
    fig = figure(ylabel)
    fig.update_xaxes(tickformat="%m/%Y", hoverformat="%d/%m/%Y")
    for index, (value, label) in enumerate(labels.items()):
        group = [r for r in rows if r["groupe"] == value]
        if group:
            fig.add_scatter(x=[r["date"] for r in group], y=[r[field] for r in group],
                            mode="lines+markers", marker=dict(size=4), name=label,
                            line=dict(color=COLORS[index % len(COLORS)], width=2.5),
                            connectgaps=False)
    st.plotly_chart(fig, width="stretch", key=key, config={"displaylogo": False})


def metric_grid(items):
    for column, (label, value) in zip(st.columns(len(items)), items):
        column.metric(label, value, border=True)


def marche():
    header("Vue globale du marché", "Parc Internet au Maroc · Données trimestrielles de l’ANRT")
    universe = sql("kpi")
    start, end = period(universe, with_year=True)
    rows = sql("kpi", start, end)
    last = rows[-1]
    st.subheader(f"Indicateurs · {quarter(last['date'])}")
    metric_grid([
        ("Abonnements Internet", fmt(last["abonnements"])),
        ("Taux de pénétration", fmt(last["penetration_pct"], 2, " %")),
        ("Croissance trimestrielle", fmt(last["croissance_trim_pct"], 2, " %")),
        ("Croissance annuelle", fmt(last["croissance_ann_pct"], 2, " %")),
    ])
    left, right = st.columns(2)
    with left, st.container(border=True):
        st.subheader("Évolution du parc")
        lines(rows, [("abonnements", "Parc global")], "Abonnements", "parc")
    with right, st.container(border=True):
        st.subheader("Taux de pénétration")
        lines(rows, [("penetration_pct", "Pénétration")], "%", "penetration")
    with st.container(border=True):
        st.subheader(f"Abonnements par technologie · {quarter(end)}")
        tech = sql("technologies", end, end)
        available = [(TECH[r["indicateur"]], r["abonnements"]) for r in tech if r["abonnements"] is not None]
        if not available:
            st.info("Aucun parc technologique renseigné pour ce trimestre.")
        else:
            fig = figure("Abonnements")
            names, values = zip(*sorted(available, key=lambda item: item[1], reverse=True))
            fig.add_bar(x=list(names), y=list(values), marker_color=TEAL)
            st.plotly_chart(fig, width="stretch", key="repartition", config={"displaylogo": False})


def concurrence():
    header("Concurrence et technologies", "Parts de marché, rangs et évolution du parc par technologie")
    start, end = period(sql("kpi"))
    ops_tab, tech_tab = st.tabs(["Opérateurs", "Technologies"])
    with ops_tab:
        names = ["Maroc Telecom", "Orange", "Inwi"]
        chosen = st.multiselect("Opérateurs", names, default=names)
        if not chosen:
            st.info("Sélectionnez au moins un opérateur.")
        else:
            rows = sql("operateurs", start, end, "operateur", tuple(chosen))
            latest = sorted([r for r in rows if r["date"] == end],
                            key=lambda r: r["rang"] if r["rang"] is not None else 99)
            st.subheader(f"Classement · {quarter(end)}")
            st.dataframe([{"Rang": r["rang"], "Opérateur": r["operateur"],
                           "Abonnements": fmt(r["abonnements"]), "Part": fmt(r["part_marche_pct"], 2, " %"),
                           "Croissance trimestrielle": fmt(r["croissance_trim_pct"], 2, " %")}
                          for r in latest], hide_index=True, width="stretch")
            for row in rows:
                row["groupe"] = row["operateur"]
            labels = {name: name for name in names if name in chosen}
            left, right = st.columns(2)
            with left, st.container(border=True):
                grouped(rows, "part_marche_pct", "Parts de marché", labels, "%", "parts")
            with right, st.container(border=True):
                grouped(rows, "abonnements", "Parc des opérateurs", labels, "Abonnements", "parcs")
            st.caption("Les rangs et les parts sont calculés sur le marché national.")
    with tech_tab:
        chosen = st.multiselect("Technologies", list(TECH), default=["mobile", "adsl", "ftth"],
                                format_func=TECH.__getitem__)
        growth = st.radio("Période de croissance", ["Trimestrielle", "Annuelle"], horizontal=True)
        if not chosen:
            st.info("Sélectionnez au moins une technologie.")
        else:
            rows = sql("technologies", start, end, "indicateur", tuple(chosen))
            for row in rows:
                row["groupe"] = row["indicateur"]
            labels = {code: TECH[code] for code in TECH if code in chosen}
            left, right = st.columns(2)
            with left, st.container(border=True):
                grouped(rows, "abonnements", "Parc par technologie", labels, "Abonnements", "tech")
            with right, st.container(border=True):
                field = "croissance_trim_pct" if growth == "Trimestrielle" else "croissance_ann_pct"
                grouped(rows, field, "Croissance par technologie", labels, "%", "techcroissance")


@st.cache_data(show_spinner=False, max_entries=32)
def stream_snapshot(path, batch):
    frame = spark_session().read.parquet(path)
    stats = frame.agg(F.count("*").alias("lignes"), F.count_if(~F.col("valide")).alias("invalides"),
                      F.countDistinct("fichier").alias("fichiers"),
                      F.max(F.when(F.col("valide"), F.col("date"))).alias("date")).first().asDict()
    arrivals = frame.groupBy("fichier").agg(
        F.max(F.when(F.col("valide"), F.col("date"))).alias("date"),
        F.count("*").alias("lignes"), F.count_if(~F.col("valide")).alias("invalides"),
    ).orderBy(F.desc("date")).collect()
    stats["arrivees"] = [r.asDict() for r in arrivals]
    latest = frame.where(F.col("valide") & (F.col("date") == stats["date"])
                         & F.col("code").isin("Q", "R", "D", "H", "K"))
    stats["indicateurs"] = {r.code: r.valeur for r in latest.select("code", "valeur").collect()}
    return stats


@st.fragment(run_every=5)
def streaming_panel():
    st.subheader("Flux historique simulé")
    runs = sorted((p for p in STREAM_ROOT.glob("*") if p.is_dir()),
                  key=lambda path: path.stat().st_mtime_ns, reverse=True)
    if not runs:
        st.info("Aucune simulation. Lancez le consommateur puis le producteur depuis le terminal.")
        return
    run = st.selectbox("Simulation", [p.name for p in runs], key="stream_run")
    base = STREAM_ROOT / run
    activity = read_json(base / "activite.json") or {}
    now = time.time()
    active = activity.get("actif") is True and 0 <= now - activity.get("epoch", 0) < 20
    st.caption("Consommateur actif · actualisation toutes les 5 s" if active
               else "Consommateur arrêté ou état indisponible · derniers résultats persistés")
    commits = CHECKPOINTS / run / "commits"
    batch = max((int(f.name) for f in commits.glob("*") if f.name.isdecimal()), default=-1)
    path = base / "parquet"
    if batch < 0 or not revision(path):
        st.info("En attente d’un premier micro-batch validé.")
        return
    snapshot = stream_snapshot(str(path), batch)
    metric_grid([
        ("Fichiers traités", fmt(snapshot["fichiers"])),
        ("Lignes traitées", fmt(snapshot["lignes"])),
        ("Micro-batches", fmt(batch + 1)),
        ("Dernier trimestre", quarter(snapshot["date"]) if snapshot["date"] else "—"),
    ])
    labels = {"Q": "Parc Internet", "R": "Pénétration", "D": "ADSL", "H": "Mobile", "K": "FTTH"}
    items = [(label, fmt(snapshot["indicateurs"][code], 2, " %") if code == "R"
              else fmt(snapshot["indicateurs"][code]))
             for code, label in labels.items() if code in snapshot["indicateurs"]]
    if items:
        st.subheader("Indicateurs du dernier trimestre reçu")
        metric_grid(items)
    st.subheader("Historique des arrivées")
    st.dataframe([{"Trimestre": quarter(r["date"]) if r["date"] else "—", "Fichier": r["fichier"],
                   "Lignes": r["lignes"], "Invalides": r["invalides"]} for r in snapshot["arrivees"]],
                 hide_index=True, width="stretch")


def suivi():
    header("Streaming et prévision", "État du flux et évaluation de la prévision à un trimestre")
    live, ml = st.tabs(["Structured Streaming", "Machine Learning"])
    with live:
        try:
            streaming_panel()
        except (OSError, AnalysisException):
            st.warning("La sortie du flux est momentanément indisponible.")
    with ml:
        metrics = read_json(RESULTS / "ml" / "metriques.json")
        config = read_json(RESULTS / "ml" / "configuration.json")
        forecast = read_json(RESULTS / "ml" / "prevision.json")
        path = RESULTS / "ml" / "predictions"
        if not metrics or not config or not revision(path):
            st.info("Aucun résultat MLlib disponible. Lancez python -m src.train_model.")
            return
        st.subheader("Évaluation de la régression ridge")
        test = config["test"]
        st.caption(f"Jeu de test · {test['n']} trimestres, du {quarter(test['debut'])} au {quarter(test['fin'])}")
        st.dataframe([
            {"Méthode": label, "MAE": fmt(metrics[key]["mae"]), "RMSE": fmt(metrics[key]["rmse"]),
             "R²": fmt(metrics[key]["r2"], 3)}
            for key, label in [("regression", "Régression MLlib"), ("naive", "Dernier trimestre connu")]
        ], hide_index=True, width="stretch")
        with st.container(border=True):
            st.subheader("Parc observé et prédit")
            lines(table(str(path), revision(path)),
                  [("abonnements", "Observé"), ("prediction", "Régression"), ("naive", "Naïve")],
                  "Abonnements", "predictions")
        if forecast and forecast.get("estimation") is not None:
            st.subheader(f"Prévision · {quarter(forecast['date'])}")
            metric_grid([
                ("Abonnements estimés", fmt(forecast["estimation"])),
                ("Dernier parc observé", fmt(forecast["derniere_observation"])),
                ("Croissance estimée", fmt(forecast["croissance_estimee_pct"], 2, " %")),
            ])
        else:
            st.info("Prévision du prochain trimestre indisponible.")
        st.caption("Les erreurs portent sur une fenêtre de test. La prévision ponctuelle ne comprend pas "
                   "d’intervalle d’incertitude.")

