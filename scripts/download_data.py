"""Télécharge les corpus français (Allociné) et arabe marocain (MAC) dans data/."""
import os
import shutil
import tarfile
import urllib.request

DATA = os.getenv("DATA_DIR", "/data")
MAC_URL = "https://raw.githubusercontent.com/LeMGarouani/MAC/main/MAC%20corpus.csv"
ALLOCINE_URL = ("https://raw.githubusercontent.com/TheophileBlard/"
                "french-sentiment-analysis-with-bert/master/allocine_dataset/data.tar.bz2")


def save(source, target):
    with open(target + ".part", "wb") as out:
        shutil.copyfileobj(source, out)
    os.replace(target + ".part", target)


if not os.path.isfile(f"{DATA}/sentiment140.csv"):
    raise SystemExit("Placez le dataset Sentiment140 dans data/sentiment140.csv")

if not os.path.isfile(f"{DATA}/mac.csv"):
    print("Téléchargement de MAC (arabe marocain)...", flush=True)
    with urllib.request.urlopen(MAC_URL) as response:
        save(response, f"{DATA}/mac.csv")

if not os.path.isfile(f"{DATA}/allocine.jsonl"):
    print("Téléchargement d'Allociné (français, ~66 Mo)...", flush=True)
    archive = f"{DATA}/allocine.tar.bz2"
    with urllib.request.urlopen(ALLOCINE_URL) as response:
        save(response, archive)
    with tarfile.open(archive) as tar:
        save(tar.extractfile("data/train.jsonl"), f"{DATA}/allocine.jsonl")
    os.remove(archive)

print("Corpus prêts.")
