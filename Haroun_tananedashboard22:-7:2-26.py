"""
Dashboard KPI - Pipeline ETL CheckItAI
Suivi de la precision, rapidite et volume du pipeline d'extraction.
"""
import streamlit as st
import pandas as pd
import json
import os
import re
import glob
from datetime import datetime

st.set_page_config(page_title="CheckItAI - Dashboard KPI", layout="wide")

PROJECT_DIR = "/Users/mac3/desktop/aiengineer/pj12"
AIRFLOW_HOME = os.path.expanduser("~/airflow_checkitai")
RAW_DIR = os.path.join(PROJECT_DIR, "data/raw")
PROCESSED_DIR = os.path.join(PROJECT_DIR, "data/processed")

st.title("Dashboard KPI — Pipeline ETL CheckItAI")
st.caption("Detection de fake news multimodales — suivi de l'extraction, transformation et chargement")


# ---------------------------------------------------------
# KPI 1 : Volume de donnees par source
# ---------------------------------------------------------
st.header("1. Volume de donnees par source")

def count_json(filepath):
    if os.path.exists(filepath):
        with open(filepath, "r", encoding="utf-8") as f:
            return len(json.load(f))
    return 0

volumes = {
    "NewsAPI": count_json(os.path.join(RAW_DIR, "newsapi_dag.json")),
    "RSS": count_json(os.path.join(RAW_DIR, "rss_dag.json")),
    "Fakeddit (Kaggle)": count_json(os.path.join(RAW_DIR, "fakeddit_sample.json")),
}

col1, col2, col3 = st.columns(3)
col1.metric("NewsAPI", volumes["NewsAPI"])
col2.metric("RSS", volumes["RSS"])
col3.metric("Fakeddit (Kaggle)", volumes["Fakeddit (Kaggle)"])

df_volumes = pd.DataFrame(list(volumes.items()), columns=["Source", "Volume"])
st.bar_chart(df_volumes.set_index("Source"))


# ---------------------------------------------------------
# KPI 2 : Taux de validation (precision)
# ---------------------------------------------------------
st.header("2. Taux de validation des donnees")

total_brut = sum(volumes.values())
total_valide = count_json(os.path.join(PROCESSED_DIR, "dataset_final_dag.json"))
taux_validation = (total_valide / total_brut * 100) if total_brut > 0 else 0

col1, col2, col3 = st.columns(3)
col1.metric("Entrees brutes", total_brut)
col2.metric("Entrees valides", total_valide)
col3.metric("Taux de validation", f"{taux_validation:.1f}%")

st.progress(min(taux_validation / 100, 1.0))


# ---------------------------------------------------------
# KPI 3 : Temps d'execution par tache (rapidite)
# ---------------------------------------------------------
st.header("3. Temps d'execution par tache (dernier run)")

def get_latest_run_dir():
    pattern = os.path.join(AIRFLOW_HOME, "logs", "dag_id=checkitai_etl_pipeline", "run_id=*")
    runs = sorted(glob.glob(pattern), key=os.path.getmtime)
    return runs[-1] if runs else None

def parse_task_duration(task_log_path):
    ts_pattern = re.compile(r"\[(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+)")
    timestamps = []
    log_files = glob.glob(os.path.join(task_log_path, "attempt=*.log"))
    if not log_files:
        return None
    with open(log_files[0], "r", encoding="utf-8", errors="ignore") as f:
        for line in f:
            match = ts_pattern.match(line)
            if match:
                timestamps.append(datetime.fromisoformat(match.group(1)))
    if len(timestamps) >= 2:
        return (timestamps[-1] - timestamps[0]).total_seconds()
    return None

latest_run = get_latest_run_dir()
durations = {}

if latest_run:
    task_dirs = glob.glob(os.path.join(latest_run, "task_id=*"))
    for task_dir in task_dirs:
        task_name = os.path.basename(task_dir).replace("task_id=", "")
        duration = parse_task_duration(task_dir)
        if duration is not None:
            durations[task_name] = round(duration, 2)

if durations:
    df_durations = pd.DataFrame(list(durations.items()), columns=["Tache", "Duree (s)"])
    st.bar_chart(df_durations.set_index("Tache"))
    st.dataframe(df_durations, use_container_width=True)
    st.metric("Duree totale du pipeline", f"{sum(durations.values()):.2f} s")
else:
    st.warning("Aucune donnee de duree trouvee. Lance d'abord un DAG run reussi.")


# ---------------------------------------------------------
# Recapitulatif
# ---------------------------------------------------------
st.header("Recapitulatif")
st.write(f"Dernier run analyse : `{os.path.basename(latest_run) if latest_run else 'aucun'}`")
st.write(f"Fichier source : `{os.path.join(PROCESSED_DIR, 'dataset_final_dag.json')}`")


# ---------------------------------------------------------
# KPI 4 : Repartition des labels (fake / real / non labellise)
# ---------------------------------------------------------
st.header("4. Repartition des labels (fake news vs real)")

def load_final_dataset():
    path = os.path.join(PROCESSED_DIR, "dataset_final_dag.json")
    if not os.path.exists(path):
        path = os.path.join(PROCESSED_DIR, "dataset_final.json")
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    return []

final_data = load_final_dataset()

if final_data:
    df_labels = pd.DataFrame(final_data)
    df_labels["label"] = df_labels["label"].fillna("non_labellise")

    label_counts = df_labels["label"].value_counts()
    label_pct = (label_counts / label_counts.sum() * 100).round(1)

    col1, col2, col3 = st.columns(3)
    col1.metric("Fake", int(label_counts.get("fake", 0)), f"{label_pct.get('fake', 0)}%")
    col2.metric("Real", int(label_counts.get("real", 0)), f"{label_pct.get('real', 0)}%")
    col3.metric("Non labellise", int(label_counts.get("non_labellise", 0)), f"{label_pct.get('non_labellise', 0)}%")

    import plotly.express as px
    fig = px.pie(
        values=label_counts.values,
        names=label_counts.index,
        title="Repartition des labels sur l'ensemble du dataset final",
        color=label_counts.index,
        color_discrete_map={"fake": "#e74c3c", "real": "#2ecc71", "non_labellise": "#95a5a6"}
    )
    st.plotly_chart(fig, use_container_width=True)

    # Repartition par source
    st.subheader("Repartition des labels par source")
    df_labels["source_type"] = df_labels["source"].apply(
        lambda s: "Fakeddit/Reddit" if isinstance(s, str) and "reddit" in s.lower()
        else ("NewsAPI" if isinstance(s, str) and s not in ["Le Monde", "France Info"] else s)
    )
    cross_tab = pd.crosstab(df_labels["source_type"], df_labels["label"])
    st.dataframe(cross_tab, use_container_width=True)
else:
    st.warning("Aucun dataset final trouve. Lance d'abord le pipeline complet.")
