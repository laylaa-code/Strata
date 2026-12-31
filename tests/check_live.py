"""Test volontaire avec écritures. Exécuter après le rejeu sur une démo de test."""

import json
import time

from strata.dashboard import snapshot
from strata.producer import make_producer
from strata.simulator import simulate
from strata.store import ROOT, database, metadata


def check():
    db = database()
    model = metadata()
    days = json.loads((ROOT / "audit.json").read_text())["jours"]

    def read(uid=None):
        return snapshot(db, model, days, uid, time.time())

    before = read()
    if before["playback"]["status"] != "Terminé" or not before["spark"]:
        raise SystemExit("Attendre la fin du rejeu et vérifier que le service streaming est actif.")

    producer = make_producer()
    client = None
    try:
        for kind, product, price, fresh in [
            ("create", "serum", "39,90", False),
            ("cart", "serum", "39,90", False),
            ("purchase", "serum", "39,90", False),
            ("purchase", "baume", "12.00", True),
        ]:
            form = {
                "type": kind,
                "uid": str(client["uid"]) if client else None,
                "product": product,
                "price": price,
                "new_session": fresh,
            }
            client = simulate(db, producer, form, client)
            start = time.monotonic()
            while not db.journal.find_one({"_id": client["last"], "livre": True}):
                if time.monotonic() - start > 90:
                    raise TimeoutError(f"Événement {client['last']} en attente de Spark.")
                time.sleep(0.5)
            print(kind, client["uid"], f"{time.monotonic() - start:.1f} s")
    finally:
        producer.close()

    after = read(client["uid"])
    live = after["profile"]["live"]
    assert live["total"] == 4 and live["achats"] == live["frequence"] == 2
    assert live["abandon"] == 0 and live["recence"] == 1
    assert live["montant"] == 51.90 and live["panier"] == 25.95
    assert after["playback"] == before["playback"]
    assert after["base"]["simulated"] >= before["base"]["simulated"] + 4
    print("Profil vérifié. Le compteur du rejeu est inchangé.")


if __name__ == "__main__":
    check()
