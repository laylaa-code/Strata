import json
import unittest

from strata.history import FIELDS, SOURCE, clean, features, spark_app, states
from strata.model import ari, select_k
from strata.store import ROOT, accumulate, current, nearest, vectors

MODEL = {"colonnes": FIELDS, "mean": [0] * 7, "std": [1] * 7, "centres": [[0] * 7, [153] + [0] * 6]}


class Rules(unittest.TestCase):
    def test_merge(self):
        batch = {"asof": 120, "total": 7}
        for other in [None, {"asof": 100, "total": 20}, {"asof": 120, "total": 7}]:
            self.assertIs(current(batch, other), batch)
        late = {"asof": 120, "total": 8}
        self.assertIs(current(batch, late), late)
        self.assertIs(current(None, late), late)
        self.assertIsNone(current(None, None))

    def test_guest(self):
        p = accumulate(2, None, [], MODEL)
        self.assertEqual([p[k] for k in FIELDS], [153, 0, 0, 0, 0, 0, 0])
        self.assertEqual(p["segment"], 1)

    def test_repeated_session(self):
        def event(t, cat, price, s):
            return {
                "event_time": "2020-02-29 10:10:20",
                "event_type": t,
                "category_id": cat,
                "price": price,
                "user_session": s,
            }

        a = accumulate(3, None, [event("cart", 1, 15, "a"), event("cart", 2, 1, "b")], MODEL)
        b = accumulate(
            3,
            a,
            [event("view", 2, 1, "a"), event("purchase", 2, 1.2, "a"), event("purchase", 3, 2.35, "a")],
            MODEL,
        )
        self.assertEqual([b[k] for k in FIELDS], [1, 1, 3.55, 0.5, 2, 3.55, 0.5])
        self.assertEqual(a["abandon"], 1)
        self.assertEqual(a["commandes"], [])

    def test_stability_and_k(self):
        self.assertAlmostEqual(ari([[0, 17], [44, 0]]), 1.0)
        self.assertLess(ari([[5, 5], [5, 5]]), 0.1)
        self.assertEqual(
            select_k([{"k": i + 2, "cout": c, "silhouette": 0.6} for i, c in enumerate([20, 10, 8])]), 3
        )


class Parity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark_app("tests")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_clean_and_statistics(self):
        from decimal import Decimal

        data = [
            ("2020-02-29 10:00:00 UTC", kind, i, cat, None, None, Decimal(price), 7, session)
            for i, (kind, cat, price, session) in enumerate(
                [
                    ("cart", 1, "4.25", "a"),
                    ("purchase", 2, "2.10", "a"),
                    ("view", None, "4", "a"),
                    ("cart", 5, "4.00", "b"),
                    ("purchase", 1, "-1", "a"),
                    ("view", 7, "3", None),
                ],
                1,
            )
        ]
        df = clean(self.spark.createDataFrame(data + data[:1], SOURCE)).dropDuplicates()
        row = features(states(df)).first().asDict()
        self.assertEqual(row["total"], 4)
        self.assertEqual(row["categories"], 1)
        self.assertEqual(row["abandon"], 0.5)
        self.assertEqual(vectors(row), {c: row[c] for c in FIELDS})

    @unittest.skipUnless(
        (ROOT / "model.json").exists(), "Exécuter le batch pour tester le modèle sauvegardé"
    )
    def test_export_matches_mllib(self):
        model = json.loads((ROOT / "model.json").read_text())
        for r in self.spark.read.parquet(str(ROOT / "profils")).limit(500).collect():
            self.assertEqual(nearest(r.asDict(), model), r.prediction)

    def test_saved_reference(self):
        """Le pipeline MLlib reproduit les deux affectations de l’exemple du notebook."""
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from zipfile import ZipFile

        from pyspark.ml import PipelineModel

        from strata.model import transform

        project = Path(__file__).resolve().parents[1]
        result = json.loads((project / "docs" / "mesures.json").read_text(encoding="utf-8"))
        example = result["validation"]["exemple"]
        with TemporaryDirectory() as work:
            with ZipFile(project / "data" / "modele_reference.zip") as z:
                z.extractall(work)
            pipe = PipelineModel.load(str(Path(work) / "modele"))
            values = [[float(v) for v in example[key]] for key in ("ancien", "nouveau")]
            df = self.spark.createDataFrame(values, FIELDS)
            predictions = pipe.transform(transform(df)).select("prediction").collect()
            self.assertEqual([r.prediction for r in predictions], [example["avant"], example["apres"]])
