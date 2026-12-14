"""Chemins du projet et schéma commun aux traitements."""
from pathlib import Path
import json
import os

from pyspark.sql.types import (
    DateType, DoubleType, IntegerType, StringType, StructField, StructType,
)

ROOT = Path(__file__).resolve().parents[1]
STORAGE = Path(os.environ.get("TELECOMINSIGHT_STORAGE", ROOT))
DATA = STORAGE / "data"
RESULTS = STORAGE / "results"
MODELS = STORAGE / "models"
CHECKPOINTS = STORAGE / "checkpoints"
SCHEMA = StructType([
    StructField("date", DateType()),
    StructField("annee", IntegerType()),
    StructField("trimestre", IntegerType()),
    StructField("indice", IntegerType()),
    StructField("code", StringType()),
    StructField("indicateur", StringType()),
    StructField("categorie", StringType()),
    StructField("operateur", StringType()),
    StructField("valeur", DoubleType()),
    StructField("unite", StringType()),
])


def save_json(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(content, ensure_ascii=False, indent=2, default=str) + "\n",
                    encoding="utf-8")

