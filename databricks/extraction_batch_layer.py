# Databricks notebook source
import os, json, requests
from datetime import datetime, timezone

VOLUME = "/Volumes/workspace/seismes/lake"
USGS = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary"

#Batch layer - On récupère les données une fois par jours, ça permet d'actualiser la magnitude des séismes au besoin. La récupération n'est du coup pas en direct, donc on la combinera avec un speed layer pour avoir des données clean

def fetch_feed(feed: str):
    r = requests.get(f"{USGS}/{feed}.geojson", timeout=60)
    r.raise_for_status()
    return r.json()

def write_bronze(batch, payload: dict):
    now = datetime.now(timezone.utc)
    dossier = f"{VOLUME}/bronze/{batch}-{now:%Y-%m-%d}"
    os.makedirs(dossier, exist_ok=True)

    chemin = f"{dossier}/{now:%H%M%S}.geojson"
    with open(chemin, "w", encoding="utf-8") as f:
        json.dump(payload, f)
    return chemin

mois = fetch_feed("2.5_month")
print(mois["metadata"]["title"], "→", mois["metadata"]["count"], "séismes")
print("Déposé dans :", write_bronze("batch", mois))