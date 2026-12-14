"""Consommation de fichiers par Structured Streaming et suivi persistant."""
import argparse
import time

from pyspark.sql import functions as F

from .config import CHECKPOINTS, DATA, SCHEMA, save_json
from .spark_session import create_spark


def consume(spark, run="demo", continuous=False, timeout=None):
    if not run.isascii() or not run.replace("-", "").replace("_", "").isalnum():
        raise ValueError("Nom de simulation invalide")
    base = DATA / "streaming" / run
    inbox = base / "input"
    inbox.mkdir(parents=True, exist_ok=True)
    checkpoint = CHECKPOINTS / run
    output = base / "parquet"
    incoming = (spark.readStream.schema(SCHEMA).option("header", True)
                .option("mode", "FAILFAST").option("maxFilesPerTrigger", 1).csv(str(inbox)))
    date_ok = (F.col("date") == F.last_day(F.make_date("annee", F.col("trimestre") * 3, F.lit(1))))
    key_ok = F.col("indice") == F.col("annee") * 4 + F.col("trimestre") - 1
    value_ok = F.col("valeur").isNull() | ((F.col("valeur") >= 0) & ~F.isnan("valeur"))
    valid = (F.col("trimestre").between(1, 4) & date_ok & key_ok & value_ok
             & F.col("code").rlike("^[A-R]$") & F.col("indicateur").isNotNull()
             & F.when(F.col("code") == "R", F.col("unite") == "pourcentage")
             .otherwise(F.col("unite") == "abonnements"))
    # Les lignes invalides restent auditables dans la sortie avec leur fichier source.
    checked = incoming.select(
        "*", F.coalesce(valid, F.lit(False)).alias("valide"),
        F.col("_metadata.file_name").alias("fichier"),
    )
    writer = (checked.writeStream.format("parquet").outputMode("append")
              .option("path", str(output)).option("checkpointLocation", str(checkpoint)))
    if not continuous and not any(inbox.glob("internet_*.csv")) and not output.exists():
        return {"lignes": 0, "micro_batches": 0, "dernier_trimestre": None}
    query = (writer.trigger(processingTime="2 seconds") if continuous
             else writer.trigger(availableNow=True)).start()
    def activity(active):
        save_json(base / "activite.json", {"actif": active, "epoch": time.time()})

    try:
        activity(True)
        if continuous:
            last_reported = -1
            while not query.awaitTermination(5):
                activity(True)
                for progress in query.recentProgress:
                    batch = progress["batchId"]
                    if batch > last_reported and progress["numInputRows"]:
                        print(f"Micro-batch {batch} : {progress['numInputRows']} lignes", flush=True)
                        last_reported = batch
        elif timeout is None:
            query.awaitTermination()
        elif not query.awaitTermination(timeout):
            raise TimeoutError(f"La simulation a dépassé {timeout} secondes")
    except KeyboardInterrupt:
        pass
    finally:
        if query.isActive:
            query.stop()
        activity(False)
    if not (output / "_spark_metadata").exists():
        return {"lignes": 0, "micro_batches": 0, "dernier_trimestre": None}
    persisted = spark.read.schema(checked.schema).parquet(str(output))
    summary = persisted.agg(
        F.count("*").alias("lignes"), F.count_if(~F.col("valide")).alias("invalides"),
        F.countDistinct("fichier").alias("fichiers"),
        F.max(F.when(F.col("valide"), F.col("date"))).alias("dernier_trimestre"),
    ).first().asDict()
    summary["doublons_valides"] = (persisted.where("valide").groupBy("indice", "code")
                                   .count().where("count > 1").count())
    commits = (int(path.name) for path in (checkpoint / "commits").iterdir()
               if path.name.isdecimal())
    summary["micro_batches"] = max(commits, default=-1) + 1
    summary["micro_batches_session"] = [
        {"id": p["batchId"], "lignes": p["numInputRows"]}
        for p in query.recentProgress if p["numInputRows"]
    ]
    save_json(base / "suivi.json", summary)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", default="demo")
    parser.add_argument("--continu", action="store_true")
    args = parser.parse_args()
    spark = create_spark()
    try:
        print(consume(spark, args.run, args.continu))
    finally:
        spark.stop()

