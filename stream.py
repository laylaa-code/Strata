"""Agrégats glissants et mise à jour idempotente des profils cumulés."""

import json
import time
from collections import defaultdict
from datetime import UTC

from pymongo import ReplaceOne, UpdateOne
from pyspark.sql import functions as F

from strata.history import LAKE, spark_app
from strata.store import (
    BROKERS,
    TOPIC,
    accumulate,
    current,
    database,
    initial,
    metadata,
    transition,
)


def windows(df):
    msg = df.select(F.col("value").cast("string").alias("payload"))
    events = (
        msg.withColumn(
            "e",
            F.from_json(
                "payload",
                "_id long, user_id long, event_time timestamp, event_type string, price double",
            ),
        )
        .select("payload", "e.*")
        .dropna(subset=["user_id", "event_time", "_id"])
    )
    return (
        events.withWatermark("event_time", "10 minutes")
        .groupBy("user_id", F.window("event_time", "30 minutes", "5 minutes"))
        .agg(
            F.collect_set("payload").alias("paquet"),
            F.count("*").alias("n"),
            F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)).alias(
                "ca"
            ),
        )
    )


def recent_window(candidates, asof, previous):
    """Fenêtre Spark contenant le dernier clic et se terminant au premier pas suivant."""
    end = (asof // 300 + 1) * 300
    if end in candidates:
        return candidates[end]
    # Un clic tardif peut ne mettre à jour que des fenêtres plus anciennes.
    return previous.get("fenetre") if previous else None


def process(rows, model, epoch):
    db = database()
    payloads, active = {}, defaultdict(dict)
    for r in rows:
        uid = r.user_id
        records = set()
        for p in r.paquet:
            e = json.loads(p)
            payloads[e["_id"]] = e
            records.add(e["_id"])
        end = int(r.window.end.replace(tzinfo=UTC).timestamp())
        # Dédupliquer aussi les compteurs de fenêtre en cas de renvoi après une panne.
        active[uid][end] = {
            "fin": r.window.end,
            "n": len(records),
            "ca": round(r.ca, 2)
            if r.n == len(records)
            else sum(
                round(payloads[key]["price"] * 100)
                for key in records
                if payloads[key]["event_type"] == "purchase"
            )
            / 100,
        }
    if not payloads:
        return
    # Plusieurs fenêtres se chevauchent. Une seule contribution par ligne du rejeu.
    ids = list(payloads)
    previous = {x["_id"] for x in db.journal.find({"_id": {"$in": ids}, "admis": True}, {"_id": 1})}
    db.journal.bulk_write(
        [
            UpdateOne({"_id": key}, {"$setOnInsert": ev, "$set": {"admis": True}}, upsert=True)
            for key, ev in payloads.items()
        ],
        ordered=False,
    )
    uids = list(active)
    users = {"user_id": {"$in": uids}, "$or": [{"admis": True}, {"consolide": True}]}
    by_user = defaultdict(list)
    for e in db.journal.find(users):
        by_user[e["user_id"]].append(e)
    filt = {"_id": {"$in": uids}}
    lots = {p["_id"]: p for p in db.profil_batch.find(filt)}
    lives = {p["_id"]: p for p in db.profil_temps_reel.find(filt)}
    output, moves = [], []
    for uid in uids:
        batch = lots.get(uid)
        old = current(batch, lives.get(uid))
        profile = accumulate(uid, initial(batch), by_user[uid], model)
        window = recent_window(active[uid], profile["asof"], lives.get(uid))
        profile.update(fenetre=window, horloge=time.time(), epoch=epoch)
        move = transition(old, profile, "Flux", profile["horloge"])
        if move:
            moves.append(ReplaceOne({"_id": move["_id"]}, move, upsert=True))
        output.append(ReplaceOne({"_id": uid}, profile, upsert=True))
    if moves:
        db.migrations.bulk_write(moves, ordered=False)
    db.profil_temps_reel.bulk_write(output, ordered=False)
    # Un accusé de livraison signifie que le profil est effectivement lisible.
    simulations = [key for key in ids if key < 0]
    if simulations:
        db.journal.update_many({"_id": {"$in": simulations}}, {"$set": {"livre": True}})
    now = time.time()
    fresh = [now - ev["envoi"] for key, ev in payloads.items() if key not in previous]
    if fresh:
        db.mesures.replace_one(
            {"_id": epoch},
            {
                "_id": epoch,
                "fin": now,
                "n": len(fresh),
                "delais": fresh,
                "utilisateurs": len(uids),
            },
            upsert=True,
        )


if __name__ == "__main__":
    spark = spark_app("direct")
    model = metadata()
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BROKERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "600")
        .load()
    )
    query = (
        windows(source)
        .writeStream.outputMode("update")
        .option("checkpointLocation", LAKE + "/checkpoints/windows")
        .trigger(processingTime="3 seconds")
        .foreachBatch(lambda df, epoch: process(df.collect(), model, epoch))
        .start()
    )
    db = database()
    while query.isActive:
        db.etat.update_one({"_id": "controle"}, {"$set": {"spark": time.time()}})
        if query.awaitTermination(4):
            break
    if query.exception():
        raise RuntimeError(str(query.exception()))
