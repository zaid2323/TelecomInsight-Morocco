"""Prévision à un trimestre et évaluation chronologique avec MLlib."""
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import Window, functions as F

from .config import DATA, MODELS, RESULTS, save_json
from .spark_session import create_spark

FEATURES = ["annee", "trimestre", "indice", "lag_1", "lag_2", "lag_4",
            "moyenne_mobile_4", "croissance_historique_pct"]


def features(spark):
    series = spark.read.parquet(str(DATA / "prepared" / "trimestriel"))
    coverage = series.agg(F.min("indice"), F.max("indice"), F.count("*")).first()
    first, last, size = coverage
    if not size:
        raise ValueError("Série cible vide")
    # Un calendrier complet préserve le sens des retards si une période manque.
    calendar = (spark.range(first, last + 2).select(F.col("id").cast("int").alias("indice"))
                .join(series.select("indice", "abonnements"), "indice", "left")
                .withColumn("annee", F.floor(F.col("indice") / 4).cast("int"))
                .withColumn("trimestre", F.pmod("indice", F.lit(4)) + 1)
                .withColumn("date", F.last_day(F.make_date("annee", F.col("trimestre") * 3, F.lit(1)))))
    chronological = Window.orderBy("indice")
    prior = chronological.rowsBetween(-4, -1)
    engineered = calendar.select(
        "*", *[F.lag("abonnements", k).over(chronological).alias(f"lag_{k}") for k in (1, 2, 4)],
        F.when(F.count("abonnements").over(prior) == 4,
               F.avg("abonnements").over(prior)).alias("moyenne_mobile_4"),
    ).withColumn("croissance_historique_pct",
                 F.expr("100 * try_divide(lag_1 - lag_2, lag_2)"))
    return engineered, last


def train(spark):
    engineered, last = features(spark)
    eligible = engineered.dropna(subset=[*FEATURES, "abonnements"])
    dates = [row.indice for row in eligible.select("indice").orderBy("indice").collect()]
    split = int(0.8 * len(dates))
    if split < 5 or len(dates) - split < 2:
        raise ValueError("Historique insuffisant pour la séparation chronologique")
    cutoff = dates[split]
    training = eligible.where(F.col("indice") < cutoff)
    test = eligible.where(F.col("indice") >= cutoff)
    # La régularisation L2 stabilise les coefficients des retards corrélés.
    # L'année et l'indice sont liés au trimestre, donc également colinéaires.
    regression = LinearRegression(labelCol="abonnements", regParam=0.1, elasticNetParam=0.0,
                                  maxIter=100, standardization=True)
    pipeline = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features"), regression])
    model = pipeline.fit(training)
    predictions = (model.transform(test).select("date", "annee", "trimestre", "abonnements",
                                                "prediction", F.col("lag_1").alias("naive"))
                   .orderBy("date").cache())
    metrics = {}
    for name, column in (("regression", "prediction"), ("naive", "naive")):
        metrics[name] = {
            metric: RegressionEvaluator(labelCol="abonnements", predictionCol=column,
                                        metricName=metric).evaluate(predictions)
            for metric in ("mae", "rmse", "r2")
        }
    future = engineered.where(F.col("indice") == last + 1).dropna(subset=FEATURES)
    forecast = model.transform(future).select(
        "date", "annee", "trimestre", F.col("prediction").alias("estimation"),
        F.col("lag_1").alias("derniere_observation"),
        F.expr("100 * try_divide(prediction - lag_1, lag_1)").alias("croissance_estimee_pct"),
    ).first()
    config = dict(features=FEATURES, modele="LinearRegression (ridge)",
                  regParam=0.1, elasticNetParam=0.0, maxIter=100, standardization=True,
                  evaluation="prévision à un trimestre, avec observations réelles antérieures",
                  entrainement=training.agg(F.min("date").alias("debut"), F.max("date").alias("fin"),
                                            F.count("*").alias("n")).first().asDict(),
                  test=test.agg(F.min("date").alias("debut"), F.max("date").alias("fin"),
                                F.count("*").alias("n")).first().asDict())
    model.write().overwrite().save(str(MODELS / "parc_internet"))
    predictions.write.mode("overwrite").parquet(str(RESULTS / "ml" / "predictions"))
    predictions.unpersist()
    save_json(RESULTS / "ml" / "configuration.json", config)
    save_json(RESULTS / "ml" / "metriques.json", metrics)
    save_json(RESULTS / "ml" / "prevision.json",
              forecast.asDict() if forecast else {"raison": "Historique récent incomplet"})
    return config, metrics, forecast.asDict() if forecast else None


if __name__ == "__main__":
    spark = create_spark()
    try:
        print(train(spark))
    finally:
        spark.stop()

