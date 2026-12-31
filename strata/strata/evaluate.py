"""Rejeu hors ligne de la journée témoin. Ce calcul ne mesure pas la latence Kafka."""

import json
from collections import defaultdict

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from strata.store import ROOT, accumulate, metadata, nearest


def evaluate(model):
    events = defaultdict(list)
    with next((ROOT / "replay").glob("part-*.json")).open() as f:
        for line in f:
            ev = json.loads(line)
            events[ev["user_id"]].append(ev)
    ids = pa.array(sorted(events))
    previous = {}
    for batch in pq.ParquetDataset(ROOT / "profils").files:
        data = pq.read_table(batch)
        rows = data.filter(pc.is_in(data.column("user_id"), value_set=ids))
        for r in rows.to_pylist():
            previous[r["user_id"]] = r
    matrix = [[0] * model["k"] for _ in range(model["k"])]
    cold = [0] * model["k"]
    # Les ensembles de sessions et de catégories du batch sont nécessaires pour une union exacte.
    from pyspark.sql import functions as F

    from strata.history import LAKE, spark_app

    spark = spark_app("validation")
    wanted = spark.createDataFrame([(uid,) for uid in events], "user_id long")
    past = spark.read.parquet(LAKE + "/base").join(F.broadcast(wanted), "user_id", "left_semi")
    baseline = {r.user_id: r.asDict() for r in past.collect()}
    spark.stop()
    checks = errors = shifts = 0
    example = None
    for uid, delta in events.items():
        anchor = baseline.get(uid)
        end = accumulate(uid, anchor, delta, model)
        if anchor:
            old = previous[uid]
            a, b = old["prediction"], end["segment"]
            checks += 1
            errors += int(nearest(old, model) != a)
            matrix[a][b] += 1
            if a != b:
                shifts += 1
                if not example and end["achats"] > old["achats"]:
                    example = {
                        "id": uid,
                        "avant": a,
                        "apres": b,
                        "ancien": [old[c] for c in model["colonnes"]],
                        "nouveau": [end[c] for c in model["colonnes"]],
                    }
        else:
            cold[end["segment"]] += 1
    out = {
        "matrice": matrix,
        "nouveaux": cold,
        "comparaisons": checks,
        "ecarts": errors,
        "migrations": shifts,
        "exemple": example,
    }
    (ROOT / "validation.json").write_text(json.dumps(out, indent=2))
    print(out)


if __name__ == "__main__":
    evaluate(metadata())
