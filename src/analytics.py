"""Indicateurs décisionnels calculés dans Spark SQL."""
from .config import DATA, RESULTS, save_json
from .spark_session import create_spark


def analyse(spark):
    spark.read.parquet(str(DATA / "prepared" / "internet")).createOrReplaceTempView("internet")
    spark.sql("""
        SELECT date, annee, trimestre, indice,
            max(CASE WHEN code='Q' THEN valeur END) AS abonnements,
            max(CASE WHEN code='R' THEN valeur END) AS penetration_pct,
            max(CASE WHEN code='D' THEN valeur END) AS adsl,
            max(CASE WHEN code='H' THEN valeur END) AS mobile,
            max(CASE WHEN code='K' THEN valeur END) AS ftth
        FROM internet GROUP BY date, annee, trimestre, indice
    """).createOrReplaceTempView("parc_global")
    spark.sql("""
        SELECT a.*, 100 * try_divide(a.abonnements-b.abonnements, b.abonnements) AS croissance_trim_pct,
            100 * try_divide(a.abonnements-c.abonnements, c.abonnements) AS croissance_ann_pct
        FROM parc_global a
        LEFT JOIN parc_global b ON b.indice=a.indice-1
        LEFT JOIN parc_global c ON c.indice=a.indice-4
    """).createOrReplaceTempView("kpi")
    tables = {
        "kpi": "SELECT * FROM kpi ORDER BY indice",
        "annuel": """
            SELECT annee, count(*) AS trimestres, max(trimestre) AS dernier_trimestre,
                max_by(abonnements, trimestre) AS dernier_parc,
                avg(abonnements) AS parc_moyen, max_by(croissance_ann_pct, trimestre) AS croissance_ann_pct
            FROM kpi GROUP BY annee ORDER BY annee
        """,
        "croissances_fortes": """
            SELECT date, croissance_trim_pct, croissance_ann_pct FROM kpi
            WHERE croissance_trim_pct IS NOT NULL ORDER BY croissance_trim_pct DESC LIMIT 10
        """,
        "operateurs": """
            WITH operateurs AS (SELECT * FROM internet WHERE code IN ('N','O','P'))
            SELECT a.date, a.annee, a.trimestre, a.operateur, a.valeur AS abonnements,
                100 * try_divide(a.valeur, g.abonnements) AS part_marche_pct,
                CASE WHEN a.valeur IS NOT NULL THEN
                    dense_rank() OVER (PARTITION BY a.indice ORDER BY a.valeur DESC NULLS LAST)
                END AS rang,
                100 * try_divide(a.valeur-b.valeur, b.valeur) AS croissance_trim_pct,
                100 * try_divide(a.valeur-c.valeur, c.valeur) AS croissance_ann_pct
            FROM operateurs a JOIN parc_global g ON g.indice=a.indice
            LEFT JOIN operateurs b ON b.code=a.code AND b.indice=a.indice-1
            LEFT JOIN operateurs c ON c.code=a.code AND c.indice=a.indice-4
            ORDER BY a.indice, rang
        """,
        "technologies": """
            WITH technologies AS (SELECT * FROM internet WHERE code IN ('D','H','K','L','M'))
            SELECT a.date, a.annee, a.trimestre, a.indicateur, a.valeur AS abonnements,
                100 * try_divide(a.valeur, g.abonnements) AS part_parc_pct,
                100 * try_divide(a.valeur-b.valeur, b.valeur) AS croissance_trim_pct,
                100 * try_divide(a.valeur-c.valeur, c.valeur) AS croissance_ann_pct
            FROM technologies a JOIN parc_global g ON g.indice=a.indice
            LEFT JOIN technologies b ON b.code=a.code AND b.indice=a.indice-1
            LEFT JOIN technologies c ON c.code=a.code AND c.indice=a.indice-4
            ORDER BY a.indice, a.indicateur
        """,
    }
    for name, query in tables.items():
        spark.sql(query).write.mode("overwrite").parquet(str(RESULTS / "sql" / name))
    latest = spark.sql("SELECT * FROM kpi ORDER BY indice DESC LIMIT 1").first().asDict()
    save_json(RESULTS / "dernier_kpi.json", latest)
    return latest


if __name__ == "__main__":
    spark = create_spark()
    try:
        print(analyse(spark))
    finally:
        spark.stop()

