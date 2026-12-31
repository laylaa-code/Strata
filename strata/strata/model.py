"""Sélection de k sur un sous-ensemble reproductible, puis ajustement global."""

import json
from math import comb

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from strata.history import FIELDS, LAKE, ROOT, features, spark_app


def transform(df):
    return df.select(
        "*",
        *[(F.col(c) if c in ("recence", "abandon") else F.log1p(c)).alias("x_" + c) for c in FIELDS],
    )


def ari(table):
    """Indice de Rand ajusté à partir d'une table de contingence, invariant aux permutations."""

    def pairs(nums):
        return sum(comb(n, 2) for n in nums)

    n = sum(map(sum, table))
    if n < 2:
        return 1.0
    a, b = pairs(map(sum, table)), pairs(map(sum, zip(*table)))
    expected = a * b / comb(n, 2)
    denom = (a + b) / 2 - expected
    return (sum(map(pairs, table)) - expected) / denom if denom else 1.0


def select_k(grid):
    # Distance verticale à la corde des inerties normalisées (coude discret).
    first, last = grid[0], grid[-1]
    for g in grid:
        g["coude"] = (first["cout"] - g["cout"]) / max(first["cout"] - last["cout"], 1e-12) - (
            g["k"] - first["k"]
        ) / (last["k"] - first["k"])
    # Compromis explicite : un k à deux classes peut écraser les différences de navigation.
    return max(grid, key=lambda g: g["silhouette"] + g["coude"])["k"]


def labels(rows):
    result = {}
    for r in rows:
        if r["frequence"] >= 0.5:
            name = "Acheteurs réguliers" if r["frequence"] >= 1.7 else "Acheteurs occasionnels"
        elif r["abandon"] > 0.45 and r["ratio"] < 4:
            name = "Paniers en attente"
        elif r["categories"] >= 2 or r["ratio"] >= 4:
            name = "Explorateurs"
        else:
            name = "Visiteurs"
        result[r["id"]] = name
    for name in set(result.values()):
        group = sorted(
            (r for r in rows if result[r["id"]] == name), key=lambda r: (r["montant"], r["ratio"])
        )
        if len(group) == 2 and name == "Acheteurs occasionnels":
            result[group[0]["id"]] = "Petits paniers"
            result[group[1]["id"]] = "Grands paniers"
        elif len(group) > 1:
            for i, r in enumerate(group):
                result[r["id"]] = f"{name} {i + 1}"
    return result


def run(spark):
    base = spark.read.parquet(LAKE + "/base")
    frame = transform(features(base).select("user_id", "vues", "achats", "total", *FIELDS))
    prep = Pipeline(
        stages=[
            VectorAssembler(inputCols=["x_" + c for c in FIELDS], outputCol="raw"),
            StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
        ]
    ).fit(frame)
    all_users = (
        prep.transform(frame).select("user_id", "vues", "achats", "total", *FIELDS, "features").cache()
    )
    n = all_users.count()
    small = (
        all_users.orderBy(F.xxhash64("user_id"), "user_id")
        .limit(30000)
        .select("user_id", "features")
        .coalesce(1)
        .cache()
    )
    ns = small.count()
    print("Clients", n, "sélection", ns, flush=True)
    evaluator = ClusteringEvaluator(distanceMeasure="squaredEuclidean")
    grid = []

    def fit(data, k, seed):
        return KMeans(k=k, seed=seed, maxIter=35, tol=1e-4, solver="row").fit(data)

    models = {}
    for k in range(2, 8):
        km = fit(small, k, 42)
        models[k] = km
        grid.append(
            {
                "k": k,
                "cout": km.summary.trainingCost,
                "silhouette": evaluator.evaluate(km.transform(small)),
            }
        )
        print(grid[-1], flush=True)
    best = select_k(grid)
    alt = fit(small, best, 97)
    both = alt.transform(models[best].transform(small).withColumnRenamed("prediction", "a"))
    matrix = [[0] * best for _ in range(best)]
    for row in both.groupBy("a", "prediction").count().collect():
        matrix[row.a][row.prediction] = row["count"]
    # Réajustement sur toute la population de la période batch.
    final = fit(all_users, best, 42)
    predictions = final.transform(all_users).cache()
    silhouette = evaluator.evaluate(predictions)
    by_cluster = (
        predictions.groupBy("prediction")
        .agg(
            F.count("*").alias("n"),
            F.sum("montant").alias("ca"),
            F.sum("achats").alias("articles"),
            F.sum("vues").alias("pages"),
            F.sum("frequence").alias("sessions"),
            F.count_if(F.col("achats") > 0).alias("acheteurs"),
            *[F.avg(c).alias(c) for c in FIELDS],
        )
        .withColumnRenamed("prediction", "id")
        .orderBy("id")
        .collect()
    )
    rows = [x.asDict() for x in by_cluster]
    names = labels(rows)
    for r in rows:
        r["nom"] = names[r["id"]]
    scale = prep.stages[-1]
    meta = {
        "n": n,
        "echantillon": ns,
        "grille": grid,
        "k": best,
        "silhouette": silhouette,
        "ari": ari(matrix),
        "contingence": matrix,
        "segments": rows,
        "colonnes": FIELDS,
        "mean": scale.mean.toArray().tolist(),
        "std": scale.std.toArray().tolist(),
        "centres": [c.tolist() for c in final.clusterCenters()],
    }
    PipelineModel(prep.stages + [final]).write().overwrite().save(str(ROOT / "modele"))
    (predictions.drop("features").write.mode("overwrite").parquet(str(ROOT / "profils")))
    (ROOT / "model.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2))
    print("k", best, "silhouette", silhouette, "ARI", meta["ari"], flush=True)
    small.unpersist()
    all_users.unpersist()
    predictions.unpersist()
    return meta


if __name__ == "__main__":
    session = spark_app("segmentation")
    run(session)
    session.stop()
