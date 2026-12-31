"""Import du jeu Cosmetics et construction de l'état client sur Spark."""

import json
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(os.getenv("DATA", "data")).resolve()
LAKE = os.getenv("LAKE", (ROOT / "lake").as_uri())
CUTOFF = "2020-02-29"
REF = "2020-03-01"
SOURCE = (
    "event_time string, event_type string, product_id long, category_id long, "
    "category_code string, brand string, price decimal(15,2), user_id long, user_session string"
)
TYPES = ["view", "cart", "remove_from_cart", "purchase"]
FIELDS = ["recence", "frequence", "montant", "ratio", "categories", "panier", "abandon"]


def spark_app(name):
    spark = (
        SparkSession.builder.appName("Strata-" + name)
        .master(os.getenv("SPARK_MASTER", "local[3]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", os.getenv("PARTITIONS", "48"))
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.hadoop.dfs.replication", "1")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def clean(raw):
    events = (
        raw.withColumn(
            "event_time", F.try_to_timestamp("event_time", F.lit("yyyy-MM-dd HH:mm:ss 'UTC'"))
        )
        .withColumn("user_session", F.trim("user_session"))
        .where(
            (F.col("user_id") > 0)
            & (F.col("product_id") > 0)
            & F.col("event_type").isin(TYPES)
            & (F.col("price") >= 0)
            & (F.length("user_session") > 0)
            & (F.col("event_time") >= "2019-10-01")
            & (F.col("event_time") < REF)
        )
        .fillna("inconnu", subset=["category_code", "brand"])
    )
    return events.withColumn("jour", F.to_date("event_time"))


def ingest(spark):
    raw = spark.read.schema(SOURCE).option("header", True).csv(str(ROOT / "raw" / "*.csv"))
    stats = (
        raw.agg(
            F.count("*").alias("brut"),
            F.count_if(F.expr("price < 0")).alias("negatifs"),
            F.count_if(F.expr("user_session is null")).alias("sessions_absentes"),
            F.count_if(F.expr("brand is null")).alias("marques_absentes"),
            F.count_if(F.expr("category_code is null")).alias("codes_absents"),
        )
        .first()
        .asDict()
    )
    print("Lecture", stats, flush=True)
    valid = clean(raw)
    stats["valides"] = valid.count()
    (
        valid.dropDuplicates()
        .repartition(64, "jour")
        .write.mode("overwrite")
        .partitionBy("jour")
        .parquet(LAKE + "/events")
    )
    events = spark.read.parquet(LAKE + "/events")
    stats["jours"] = [
        dict(jour=str(x.jour), **{t: x[t] for t in TYPES})
        for x in events.groupBy("jour")
        .pivot("event_type", TYPES)
        .count()
        .fillna(0)
        .orderBy("jour")
        .collect()
    ]
    stats["net"] = sum(sum(r[t] for t in TYPES) for r in stats["jours"])
    replay = events.where(F.col("jour") >= CUTOFF).drop("jour")
    (
        replay.orderBy(
            "event_time",
            "user_id",
            "product_id",
            "event_type",
            "user_session",
            "price",
            "category_id",
            "brand",
            "category_code",
        )
        .coalesce(1)
        .write.mode("overwrite")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .json(str(ROOT / "replay"))
    )
    (ROOT / "audit.json").write_text(json.dumps(stats))
    print("Événements nets", stats["net"], flush=True)


def states(events):
    buy = F.col("event_type") == "purchase"
    view = F.col("event_type") == "view"
    cart = F.col("event_type") == "cart"
    # Le rejeu utilise des numéros positifs et les simulations des numéros négatifs.
    simulated = F.col("_id") < 0 if "_id" in events.columns else F.lit(False)
    return events.groupBy("user_id").agg(
        F.count_if(simulated).alias("simules"),
        F.max("event_time").cast("long").alias("asof"),
        F.max(F.when(buy, F.col("event_time"))).cast("long").alias("dernier"),
        F.count("*").alias("total"),
        F.count_if(view).alias("vues"),
        F.count_if(buy).alias("achats"),
        F.sum(F.when(buy, F.col("price") * 100).otherwise(0)).cast("long").alias("centimes"),
        F.collect_set(F.when(buy, F.col("user_session"))).alias("commandes"),
        F.collect_set(F.when(cart, F.col("user_session"))).alias("paniers"),
        F.collect_set(F.when(buy | view, F.col("category_id"))).alias("rayons"),
    )


def features(state):
    return (
        state.withColumn(
            "recence",
            F.coalesce(F.datediff(F.lit(REF), F.from_unixtime("dernier").cast("date")), F.lit(153)),
        )
        .withColumn("frequence", F.size("commandes"))
        .withColumn("montant", F.col("centimes") / 100)
        .withColumn("ratio", F.expr("vues / greatest(achats, 1)"))
        .withColumn("categories", F.size("rayons"))
        .withColumn("panier", F.expr("montant / greatest(frequence, 1)"))
        .withColumn(
            "abandon", F.expr("size(array_except(paniers,commandes)) / greatest(size(paniers), 1)")
        )
    )


def prepare(spark):
    ingest(spark)
    past = spark.read.parquet(LAKE + "/events").where(F.col("jour") < CUTOFF)
    states(past).write.mode("overwrite").parquet(LAKE + "/base")
    print("Profils prêts", flush=True)


if __name__ == "__main__":
    session = spark_app("historique")
    prepare(session)
    session.stop()
