"""Extraction Excel, normalisation Spark et contrôle de qualité."""
import csv
import re
from itertools import groupby

from openpyxl import load_workbook
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from .config import DATA, RESULTS, ROOT, SCHEMA, save_json
from .spark_session import create_spark

CODES = tuple("ABCDEFGHIJKLMNOPQR")
IAM, ORANGE, INWI = "Maroc Telecom", "Orange", "Inwi"
OPERATEURS = dict(zip("ABCEFGNOP", (IAM, ORANGE, INWI) * 3))
INDICATEURS = (
    "adsl", "adsl", "adsl", "adsl", "mobile", "mobile", "mobile", "mobile",
    "mobile_data_only", "mobile_voix_data", "ftth", "liaisons_louees",
    "autres_offres", "internet", "internet", "internet", "internet", "penetration",
)


def extract_excel(source=ROOT / "parc_internet.xlsx"):
    book = load_workbook(source, read_only=True, data_only=True)
    try:
        sheet = book[book.sheetnames[0]]
        rows = list(sheet.values)
        header_index = next(i for i, row in enumerate(rows) if row[1:19] == CODES)
        labels = {row[0]: row[1].strip() for row in rows[:header_index] if row[0] in CODES}
        observations = [row[:19] for row in rows[header_index + 1:] if any(row[:19])]
        if any(not re.fullmatch(r"T[1-4]-\d{4}", str(row[0])) for row in observations):
            raise ValueError("Période Excel non reconnue")
        dictionary = []
        for code, indicator in zip(CODES, INDICATEURS):
            operator = OPERATEURS.get(code)
            unit = "pourcentage" if code == "R" else "abonnements"
            factor = 100 if code == "R" else 1 if code == "K" else 1000
            dictionary.append(dict(
                code=code, libelle_source=labels[code], indicateur=indicator,
                categorie="taux" if code == "R" else "operateur" if operator
                else "marche" if code == "Q" else "offre" if code in "IJ" else "technologie",
                operateur=operator, unite=unit, facteur=factor,
                unite_source={1: "abonnements (inféré)", 100: "ratio Excel",
                              1000: "milliers d'abonnements"}[factor],
            ))
        raw = DATA / "raw" / "internet.csv"
        raw.parent.mkdir(parents=True, exist_ok=True)
        with raw.open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(("periode", *CODES))
            writer.writerows(observations)
        save_json(RESULTS / "dictionnaire.json", dictionary)
        return raw, dictionary, dict(
            feuilles=book.sheetnames, dimensions=sheet.calculate_dimension(),
            ligne_entete=header_index + 1, lignes_donnees=len(observations),
            colonnes_donnees=19,
        )
    finally:
        book.close()


def prepare(spark, source=ROOT / "parc_internet.xlsx"):
    raw, _, profile = extract_excel(source)
    raw_schema = StructType([StructField(key, StringType()) for key in ("periode", *CODES)])
    wide = spark.read.csv(str(raw), header=True, schema=raw_schema)
    duplicates = wide.groupBy("periode").count().where("count > 1").count()
    if duplicates:
        raise ValueError(f"{duplicates} périodes dupliquées dans le fichier")
    meta = spark.read.option("multiLine", True).json(str(RESULTS / "dictionnaire.json"))
    long = (wide.unpivot("periode", list(CODES), "code", "brut")
            .join(F.broadcast(meta), "code")
            .withColumn("annee", F.substring("periode", 4, 4).cast("int"))
            .withColumn("trimestre", F.substring("periode", 2, 1).cast("int"))
            .withColumn("indice", F.col("annee") * 4 + F.col("trimestre") - 1)
            .withColumn("date", F.last_day(F.make_date("annee", F.col("trimestre") * 3, F.lit(1))))
            .withColumn("brut", F.trim("brut"))
            .withColumn("numerique", F.expr("try_cast(replace(brut, ',', '.') as double)"))
            .withColumn("valeur", F.round(F.col("numerique") * F.col("facteur"), 6)))
    unexpected = long.where("brut is not null and upper(brut) not in ('NA', '') "
                            "and (numerique is null or isnan(numerique))").count()
    if unexpected:
        raise ValueError(f"{unexpected} valeurs non numériques inattendues")
    clean = long.select(*SCHEMA.fieldNames()).orderBy("indice", "code").cache()
    stats = clean.groupBy("code").agg(
        F.count("*").alias("cellules"), F.count("valeur").alias("renseignees"),
        F.min("valeur").alias("minimum"), F.max("valeur").alias("maximum"),
        F.count_if(F.col("valeur") < 0).alias("negatives"),
        F.count_if(F.col("valeur") == 0).alias("zeros"),
    ).orderBy("code").collect()
    coverage = clean.agg(F.min("date").alias("debut"), F.max("date").alias("fin"),
                         (F.max("indice") - F.min("indice") + 1).alias("trimestres_attendus")
                         ).first().asDict()
    coherent = clean.groupBy("date").pivot("code", list("NOPQ")).agg(F.first("valeur"))
    errors = (coherent.where("N is not null and O is not null and P is not null")
              .selectExpr("abs(N + O + P - Q) as ecart")
              .agg(F.count("ecart").alias("trimestres_comparables"),
                   F.count_if(F.col("ecart") > 2000).alias("ecarts_plus_2000"),
                   F.max("ecart").alias("ecart_max")).first().asDict())
    profile.update(coverage, doublons=duplicates, non_numeriques=unexpected,
                   controle_operateurs=errors, series=[row.asDict() for row in stats])
    save_json(RESULTS / "qualite.json", profile)
    clean.write.mode("overwrite").parquet(str(DATA / "prepared" / "internet"))
    (clean.where("code = 'Q'").select("date", "annee", "trimestre", "indice",
                                     F.col("valeur").alias("abonnements"))
     .orderBy("indice").write.mode("overwrite").parquet(str(DATA / "prepared" / "trimestriel")))
    # Collecte limitée au transport des petits fichiers de démonstration.
    quarterly = DATA / "quarterly"
    quarterly.mkdir(parents=True, exist_ok=True)
    for (year, quarter), group in groupby(clean.toLocalIterator(),
                                          key=lambda row: (row.annee, row.trimestre)):
        with (quarterly / f"internet_{year}_T{quarter}.csv").open(
                "w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(SCHEMA.fieldNames())
            writer.writerows(group)
    clean.unpersist()
    return profile


if __name__ == "__main__":
    spark = create_spark()
    try:
        prepare(spark)
    finally:
        spark.stop()

