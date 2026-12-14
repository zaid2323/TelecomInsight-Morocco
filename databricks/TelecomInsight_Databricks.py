# Databricks notebook source
# MAGIC %md
# MAGIC # TelecomInsight Morocco sur Databricks
# MAGIC Ce parcours utilise le même code Spark que le projet local. Renseigner les deux paramètres avant le traitement.

# COMMAND ----------
# MAGIC %pip install openpyxl

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("projet", "")
dbutils.widgets.text("dossier_volume", "")
dbutils.widgets.text("simulation", "soutenance")

# COMMAND ----------

import os
import sys
from pathlib import Path

projet = Path(dbutils.widgets.get("projet").rstrip("/"))
volume = Path(dbutils.widgets.get("dossier_volume").rstrip("/"))
simulation = dbutils.widgets.get("simulation").strip()
source = volume / "source" / "parc_internet.xlsx"
sortie = volume / "telecominsight"

if not (projet / "src" / "preprocessing.py").is_file():
    raise ValueError("Renseigner le chemin Workspace du projet qui contient src/.")
if volume.parts[:2] != ("/", "Volumes") or len(volume.parts) < 5:
    raise ValueError("Renseigner /Volumes/catalogue/schema/volume[/dossier].")
if not source.is_file():
    raise FileNotFoundError(str(source))
if not simulation.isascii() or not simulation.replace("-", "").replace("_", "").isalnum():
    raise ValueError("Nom de simulation invalide")

os.environ["TELECOMINSIGHT_STORAGE"] = str(sortie)
sys.path.insert(0, str(projet))

from src.analytics import analyse
from src.config import DATA, MODELS
from src.preprocessing import prepare
from src.streaming import consume
from src.train_model import train

# COMMAND ----------

profil = prepare(spark, source=source)
dernier_kpi = analyse(spark)
display(profil)
display(dernier_kpi)

# COMMAND ----------

# Deux dépôts successifs sur le volume, sans remplacer les fichiers déjà présents.
entree = DATA / "streaming" / simulation / "input"
dbutils.fs.mkdirs(str(entree))
for fichier in sorted((DATA / "quarterly").glob("internet_????_T?.csv"))[:2]:
    destination = entree / fichier.name
    if not destination.exists():
        if not dbutils.fs.cp(str(fichier), str(destination)):
            raise IOError(f"Copie échouée : {fichier}")
    display(consume(spark, simulation, timeout=180))

# COMMAND ----------

from pyspark.ml import PipelineModel

configuration, metriques, prevision = train(spark)
display(configuration)
display(metriques)
display(prevision)
assert PipelineModel.load(str(MODELS / "parc_internet")).stages[-1].getLabelCol() == "abonnements"

