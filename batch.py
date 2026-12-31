"""Un premier lancement par jeu. Les redémarrages conservent les offsets et le modèle."""

import hashlib
import os
import shutil
from pathlib import Path
from urllib.request import urlopen
from zipfile import ZipFile

from strata import history, model, store

URL = "https://www.kaggle.com/api/v1/datasets/download/mkechinov/ecommerce-events-history-in-cosmetics-shop"
SHA = "9e6412743b279180e025d0d4491033dc693867ae92a7851264ea2dbbf5568922"


def extract():
    root = history.ROOT
    root.mkdir(parents=True, exist_ok=True)
    small = os.environ.get("MODE", "demo") == "demo"
    sources = Path("data").resolve()
    local = sources / "full" / "kaggle.zip"
    path = local if local.is_file() else root / "kaggle.zip"
    if small:
        path = sources / "demo.zip"
    elif not path.exists():
        with (
            urlopen(URL, timeout=180) as r,
            path.with_suffix(".part").open("wb") as out,
        ):
            shutil.copyfileobj(r, out)
        path.with_suffix(".part").replace(path)
    if not small:
        with path.open("rb") as data:
            if hashlib.file_digest(data, "sha256").hexdigest() != SHA:
                raise ValueError(
                    "Archive Kaggle inattendue. Voir la procédure de téléchargement manuel du README."
                )
    with ZipFile(path) as archive:
        for name in archive.namelist():
            if name.endswith(".csv"):
                archive.extract(name, root / "raw")


if __name__ == "__main__":
    db = store.database()
    if db.etat.find_one({"_id": "modele"}):
        if not (history.ROOT / "model.json").is_file():
            raise RuntimeError(
                "Le modèle local manque. Rétablir ensemble les volumes de cette exécution."
            )
        print("Lot déjà publié.")
    else:
        extract()
        spark = history.spark_app("batch")
        history.prepare(spark)
        meta = model.run(spark)
        store.publish(spark, meta)
        spark.stop()
        print("Lot publié.")
