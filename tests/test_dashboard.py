"""Vérifications d'intégration sur les artefacts produits par le pipeline."""
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from streamlit.testing.v1 import AppTest

from src import dashboard
from src.config import MODELS, RESULTS, ROOT
from src.train_model import features


class DashboardIntegration(unittest.TestCase):
    def test_marche_et_filtre(self):
        app = AppTest.from_file(ROOT / "app.py", default_timeout=120).run()
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(app.metric[0].value, "44\u202f306\u202f000")
        app.selectbox(key="fin").select(date(2025, 12, 31)).run()
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(app.metric[0].value, "41\u202f464\u202f000")
        app.selectbox(key="annee").select(2020).run()
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(app.metric[0].value, "29\u202f803\u202f000")

    def test_modele_recharge(self):
        spark = dashboard.spark_session()
        model = PipelineModel.load(str(MODELS / "parc_internet"))
        frame, _ = features(spark)
        recorded = spark.read.parquet(str(RESULTS / "ml" / "predictions")).orderBy("date").first()
        computed = model.transform(frame.where(F.col("date") == recorded.date)).first()
        self.assertAlmostEqual(computed.prediction, recorded.prediction, places=5)

    def test_filtres_concurrence_et_technologies(self):
        app = AppTest.from_string("from src.dashboard import concurrence\nconcurrence()",
                                  default_timeout=120).run()
        self.assertEqual(len(app.exception), 0)
        app.multiselect[0].set_value(["Inwi"])
        app.multiselect[1].set_value(["ftth"])
        app.radio[0].set_value("Annuelle")
        app.run()
        self.assertEqual(len(app.exception), 0)
        self.assertEqual(app.dataframe[0].value["Opérateur"].tolist(), ["Inwi"])
        self.assertEqual(app.dataframe[0].value["Rang"].tolist(), [1])

    def test_absence_des_resultats(self):
        with TemporaryDirectory() as directory:
            empty = Path(directory)
            with (patch.object(dashboard, "RESULTS", empty),
                  patch.object(dashboard, "STREAM_ROOT", empty)):
                market = AppTest.from_string("from src.dashboard import marche\nmarche()",
                                             default_timeout=60).run()
                follow = AppTest.from_string("from src.dashboard import suivi\nsuivi()",
                                             default_timeout=60).run()
                self.assertFalse(market.exception)
                self.assertFalse(follow.exception)
                self.assertTrue(any("tables SQL" in info.value for info in market.info))
                self.assertTrue(any("Aucune simulation" in info.value for info in follow.info))
                self.assertTrue(any("Aucun résultat MLlib" in info.value for info in follow.info))


if __name__ == "__main__":
    unittest.main()

