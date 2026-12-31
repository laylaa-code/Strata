"""Recalcule en Spark les profils impactés, y compris les retards exclus des fenêtres."""

import json
import time

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from strata.history import (
    CUTOFF,
    FIELDS,
    LAKE,
    ROOT,
    SOURCE,
    features,
    spark_app,
    states,
)
from strata.model import transform
from strata.store import current, database, initial, transition


def rebuild():
    db = database()
    if not db.journal.find_one({"consolide": {"$ne": True}}):
        return
    # Un instantané fini isole le calcul des événements reçus pendant l'exécution.
    filename = ROOT / "journal.json"
    with filename.open("w") as f:
        for ev in db.journal.find().sort("_id", 1):
            f.write(json.dumps(ev) + "\n")
    spark = spark_app("consolidation")
    flux = (
        spark.read.schema("_id long, " + SOURCE)
        .json(str(filename))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("jour", F.to_date("event_time"))
    )
    flux.write.mode("overwrite").partitionBy("jour").parquet(LAKE + "/journal")
    delta = spark.read.parquet(LAKE + "/journal")
    history = spark.read.parquet(LAKE + "/events").where(F.col("jour") < CUTOFF)
    affected = delta.select("user_id").distinct()
    past = history.join(F.broadcast(affected), "user_id", "left_semi")
    state = states(past.withColumn("_id", F.lit(0)).unionByName(delta))
    pipeline = PipelineModel.load(str(ROOT / "modele"))
    result = pipeline.transform(transform(features(state))).drop(
        "raw", "features", *["x_" + c for c in FIELDS]
    )
    updated = differences = 0
    for profile in result.toLocalIterator():
        row = profile.asDict()
        uid = row.pop("user_id")
        prior = db.profil_batch.find_one({"_id": uid})
        live = db.profil_temps_reel.find_one({"_id": uid})
        row.update(_id=uid, segment=row.pop("prediction"), initial=initial(prior), corrige=True)
        if live and live["total"] == row["total"]:
            differences += int(live["segment"] != row["segment"])
        move = transition(current(prior, live), row, "Batch", time.time())
        if move:
            db.migrations.update_one({"_id": move["_id"]}, {"$setOnInsert": move}, upsert=True)
        db.profil_batch.replace_one({"_id": uid}, row, upsert=True)
        updated += 1
    ids = [row["_id"] for row in delta.select("_id").collect()]
    db.journal.update_many({"_id": {"$in": ids}}, {"$set": {"consolide": True}})
    db.etat.update_one(
        {"_id": "lot"},
        {
            "$set": {
                "fin": time.time(),
                "clients": updated,
                "ecarts": differences,
                "evenements": len(ids),
            }
        },
        upsert=True,
    )
    print("Réconciliation", updated, "profils", differences, "écarts")
    spark.stop()


if __name__ == "__main__":
    rebuild()
