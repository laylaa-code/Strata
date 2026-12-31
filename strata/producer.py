"""Rejeu chronologique du jour réservé, avec reprise et cadence réglable."""

import json
import time

from kafka import KafkaProducer

from strata.store import BROKERS, ROOT, TOPIC, database


def make_producer(**options):
    return KafkaProducer(
        **options,
        bootstrap_servers=BROKERS,
        acks="all",
        retries=6,
        max_in_flight_requests_per_connection=1,
        value_serializer=lambda o: json.dumps(o).encode(),
    )


def publish_event(producer, db, event):
    """Même clé de partition et même journal après confirmation pour les deux sources."""
    producer.send(TOPIC, key=str(event["user_id"]).encode(), value=event).get(timeout=15)
    db.journal.update_one({"_id": event["_id"]}, {"$setOnInsert": event}, upsert=True)


def replay():
    db = database()
    producer = make_producer()
    path = next((ROOT / "replay").glob("part-*.json"))
    cursor = db.etat.find_one({"_id": "controle"}).get("envoyes", 0)
    with path.open() as f:
        for seq, line in enumerate(f, 1):
            if seq <= cursor:
                continue
            control = db.etat.find_one({"_id": "controle"})
            while not control["actif"] or time.time() - control.get("spark", 0) > 20:
                time.sleep(0.5)
                control = db.etat.find_one({"_id": "controle"})
            start = time.time()
            event = dict(json.loads(line), _id=seq, envoi=start)
            publish_event(producer, db, event)
            db.etat.update_one(
                {"_id": "controle"},
                {"$max": {"envoyes": seq}, "$set": {"producteur": time.time(), "temps_rejeu": event["event_time"]}},
            )
            time.sleep(max(0, 1 / max(0.1, float(control["debit"])) - (time.time() - start)))
    producer.close()
    db.etat.update_one({"_id": "controle"}, {"$set": {"termine": True}})


if __name__ == "__main__":
    replay()
