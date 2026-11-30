# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.seismes.gold_seismes
# MAGIC COMMENT 'Séismes de magnitude 2,5 et plus, prêts pour analyse (couche gold)'
# MAGIC AS SELECT id, date_heure, magnitude, lieu, region, reseau, nb_stations, gap, rms, tsunami, lat, lon, profondeur_km, x, y, z
# MAGIC FROM workspace.seismes.silver_seismes
# MAGIC WHERE magnitude >= 2.5;
# MAGIC
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.seismes.gold_stats_regions
# MAGIC COMMENT 'Synthèse des séismes par région (couche gold)'
# MAGIC AS SELECT region,
# MAGIC     COUNT(*) AS nb_seismes,
# MAGIC     ROUND(MAX(magnitude), 1) AS magnitude_max,
# MAGIC     ROUND(AVG(magnitude), 2) AS magnitude_moyenne,
# MAGIC     ROUND(AVG(profondeur_km), 0) AS profondeur_moyenne_km
# MAGIC FROM workspace.seismes.gold_seismes
# MAGIC GROUP BY region;
# MAGIC

# COMMAND ----------

VOLUME = "/Volumes/workspace/seismes/lake"

for table in ["gold_seismes", "gold_stats_regions"]:
    spark.table(f"workspace.seismes.{table}").coalesce(1).write.mode("overwrite").parquet(f"{VOLUME}/export/{table}")

print(table, "exportée")
