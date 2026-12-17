"""Rejoue un flux trilingue (anglais, français, arabe marocain) dans Kafka."""

import csv
import hashlib
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "posts")
DATA_DIR = os.getenv("DATA_DIR", "/data")
EPS = float(os.getenv("EVENTS_PER_SECOND", "20"))
# Proportion de chaque langue dans le flux.
WEIGHTS = {"en": 0.5, "fr": 0.3, "ar": 0.2}

KEYWORDS = {
    "en": ["iphone", "google", "twitter", "microsoft", "amazon", "obama", "starbucks", "nike"],
    "fr": ["acteur", "scénario", "réalisateur", "histoire", "musique", "netflix"],
    "ar": ["المغرب", "الملك", "الحكومة", "المنتخب", "الرجاء", "الوداد"],
}


def keyword_of(text, lang):
    lowered = text.lower()
    return next((k for k in KEYWORDS[lang] if k in lowered), "autre")


def is_replay(text):
    """Textes réservés au flux (jamais vus à l'entraînement). Même règle que common.py."""
    return hashlib.md5(text.encode("utf-8")).hexdigest()[0] in "01"


def read_en():
    with open(f"{DATA_DIR}/sentiment140.csv", encoding="latin-1", newline="") as f:
        for row in csv.reader(f):
            if len(row) >= 6:
                yield row[5], row[4]


def read_fr():
    with open(f"{DATA_DIR}/allocine.jsonl", encoding="utf-8") as f:
        for line in f:
            yield json.loads(line)["review"], None


def read_ar():
    with open(f"{DATA_DIR}/mac.csv", encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            if row["type"] in ("positive", "negative"):
                yield row["tweets"], None


def endless(items):
    """Parcourt les messages dans un ordre aléatoire, sans fin.

    Le mélange est indispensable : Sentiment140 est trié par classe.
    """
    while True:
        random.shuffle(items)
        yield from items


def main():
    if EPS <= 0:
        raise ValueError("EVENTS_PER_SECOND must be positive")

    streams = {}
    for lang, reader in (("en", read_en), ("fr", read_fr), ("ar", read_ar)):
        items = [(text, user) for text, user in reader() if is_replay(text)]
        if not items:
            raise RuntimeError(f"Aucun message à rejouer pour la langue {lang}")
        print(f"{lang}: {len(items)} messages à rejouer", flush=True)
        streams[lang] = endless(items)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=5,
    )

    langs, weights = list(WEIGHTS), list(WEIGHTS.values())
    try:
        while True:
            lang = random.choices(langs, weights)[0]
            text, user = next(streams[lang])
            # Sources sans auteur : utilisateur simulé.
            user = user or f"{lang}_user_{random.randint(1, 5000)}"
            producer.send(TOPIC, {
                "post_id": str(uuid.uuid4()),
                "text": text,
                "event_time": datetime.now(timezone.utc).isoformat(),
                "lang": lang,
                "user_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, user)),
                "keyword": keyword_of(text, lang),
            })
            time.sleep(1.0 / EPS)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
