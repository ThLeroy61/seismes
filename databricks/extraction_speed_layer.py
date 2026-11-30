# Databricks notebook source
import os, json, requests, time
from datetime import datetime, timezone

VOLUME = "/Volumes/workspace/seismes/lake"
USGS = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary"
N_SNAPSHOT = 6 
INTERVALLE_S = 300

#La speed layer, là où la batch layer récupère toute les 24h et n'est pas à jour, la speed layer permet de récupérer les derniers seismes, et notamment de tenir à jour les magnitudes qui peuvent évoluer
#Son fonctionnement est simple : elle boucle six fois sur l'API avec un délai de 5mn pour récupérer les dernières infos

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

for i in range(N_SNAPSHOT):
    feed = fetch_feed("all_hour")
    chemin = write_bronze("speed", feed)
    print(f"[{i+1}/{N_SNAPSHOT}] {feed['metadata']['count']} seismes dans la dernière heure - {chemin}")
    if i < N_SNAPSHOT - 1:
        time.sleep(INTERVALLE_S)

# COMMAND ----------

