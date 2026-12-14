"""Dépôt atomique des fichiers historiques dans le dossier d'entrée."""
import argparse
from pathlib import Path
import os
import shutil
from tempfile import NamedTemporaryFile
from time import sleep

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("TELECOMINSIGHT_STORAGE", ROOT)) / "data"


def produce(run="demo", delay=1.0, limit=None):
    if delay < 0 or (limit is not None and limit < 1):
        raise ValueError("Le délai doit être positif ou nul et la limite doit être positive")
    if not run.isascii() or not run.replace("-", "").replace("_", "").isalnum():
        raise ValueError("Nom de simulation invalide")
    destination = DATA / "streaming" / run / "input"
    destination.mkdir(parents=True, exist_ok=True)
    files = sorted((DATA / "quarterly").glob("internet_????_T?.csv"))
    if not files:
        raise FileNotFoundError("Lancer d'abord python -m src.preprocessing")
    sent = []
    for source in files:
        final = destination / source.name
        if final.exists():
            continue
        with NamedTemporaryFile(dir=destination, prefix=".", delete=False) as staged:
            temporary = Path(staged.name)
            with source.open("rb") as file:
                shutil.copyfileobj(file, staged)
        try:
            # Publication atomique sans écrasement, même si deux producteurs se rencontrent.
            os.link(temporary, final)
        except FileExistsError:
            continue
        finally:
            temporary.unlink()
        sent.append(final.name)
        print(f"Fichier envoyé : {final.name}", flush=True)
        if len(sent) == limit:
            break
        sleep(delay)
    return sent


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", default="demo")
    parser.add_argument("--delay", type=float, default=1)
    parser.add_argument("--limit", type=int)
    args = parser.parse_args()
    print(f"{len(produce(args.run, args.delay, args.limit))} fichier(s) envoyé(s).")

