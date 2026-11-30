# Databricks notebook source
from pyspark.sql import Window, functions as F

VOLUME = "/Volumes/workspace/seismes/lake"
TABLE_SILVER = "workspace.seismes.silver_seismes"
print("Spark", spark.version)

#On récupère l'entièreté des documents .geojson se trouvant dans le dossier "bronze"
raw = spark.read.option("multiLine", True).json(f"{VOLUME}/bronze/*/*.geojson")

#L'explode permet d'extraire les lignes, et de là on aplatit le geojson pour avoir un tableau de données
seismes_raw = (raw.select(F.col("_metadata.file_path").alias("fichier"),F.explode("features").alias("f")).select(
    F.col("f.id").alias("id"),
    F.expr("timestamp_millis(f.properties.time)").alias("date_heure"),
    F.expr("timestamp_millis(f.properties.updated)").alias("maj"),
    F.col("f.properties.mag").cast("double").alias("magnitude"),
    F.col("f.properties.place").alias("lieu"),
    F.col("f.properties.type").alias("type_evenement"),
    F.col("f.properties.net").alias("reseau"),
    F.col("f.properties.nst").cast("int").alias("nb_stations"),
    F.col("f.properties.gap").cast("double").alias("gap"),
    F.col("f.properties.rms").cast("double").alias("rms"),
    F.col("f.properties.tsunami").cast("int").alias("tsunami"),
    F.col("f.geometry.coordinates")[0].cast("double").alias("lon"),
    F.col("f.geometry.coordinates")[1].cast("double").alias("lat"),
    F.col("f.geometry.coordinates")[2].cast("double").alias("profondeur_km"),
    F.when(F.col("fichier").contains("/speed/"),"speed").otherwise("batch").alias("couche")))

print(seismes_raw.count(), "lignes brutes")
display(seismes_raw.groupBy("type_evenement").count().orderBy(F.desc("count")
))

# COMMAND ----------

#pour chaque séisme, on garde la version la plus récemment mise à jour par l'USGS

w_maj = Window.partitionBy("id").orderBy(F.col("maj").desc())

#On garde le dernier seismes en date, au cas où la magnitude a été revue
df = seismes_raw.withColumn("rn", F.row_number().over(w_maj))
df = df.filter("rn = 1").drop("rn")

#Vérification qualité, je veux uniquement les seismes, la magnitude bien présente et avec latitude longitude cohérente
df = df.filter(F.col("type_evenement") == "earthquake")
df = df.filter(F.col("magnitude").isNotNull())
df = df.filter(F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180))

#Récupération de la région, on utilise une regex pour récupérer le texte après la dernière virgule
df = df.withColumn("region", F.trim(F.regexp_extract("lieu", r",\s*([^,]+)$", 1)))
df = df.withColumn("region", F.when(F.col("region") == "", F.col("lieu")).otherwise(F.col("region")))
df = df.withColumn("region", F.coalesce(F.col("region"), F.lit("Inconnu")))

#Le Kmeans a besoin des coordonées terrestres en 3D, on les calcule ici
df = df.withColumn("x", F.cos(F.radians("lat")) * F.cos(F.radians("lon")))
df = df.withColumn("y", F.cos(F.radians("lat")) * F.sin(F.radians("lon")))
df = df.withColumn("z", F.sin(F.radians("lat")))

seismes = df

n_brut, n = seismes_raw.count(), seismes.count()
print(f"{n_brut} lignes brutes → {n} séismes uniques ({n_brut - n} doublons ou non-séismes retirés)")

assert n > 0, "Aucune donnée : relance le notebook 01"
assert seismes.groupBy("id").count().filter("count > 1").count() == 0, "Il reste des doublons"
assert seismes.filter("magnitude < -2 OR magnitude > 10").count() == 0, "Magnitude aberrante"

display(seismes.orderBy(F.desc("magnitude")).limit(5))

# COMMAND ----------

seismes.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(TABLE_SILVER)

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN id COMMENT 'Identifiant unique de l evenement attribue par USGS';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN date_heure COMMENT 'Date et heure du séisme (UTC)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN maj COMMENT 'Date et heure de la derniere mise a jour de l evenement par USGS';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN lieu COMMENT 'Description textuelle de la localisation, ex : 12 km SW of Ridgecrest, CA';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN type_evenement COMMENT 'Type d evenement USGS (ici uniquement earthquake apres nettoyage)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN reseau COMMENT 'Code du reseau sismique contributeur principal (ex : ci, us, ak)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN nb_stations COMMENT 'Nombre de stations sismiques utilisees pour calculer la localisation';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN gap COMMENT 'Plus grand ecart azimutal entre stations voisines, en degres (plus il est faible, meilleure est la localisation)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN rms COMMENT 'Residu quadratique moyen des temps de trajet, en secondes (qualite de l ajustement)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN tsunami COMMENT 'Indicateur USGS : 1 si evenement en zone oceanique susceptible de generer un tsunami, 0 sinon (ne confirme pas un tsunami)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN lon COMMENT 'Longitude de l epicentre en degres decimaux (-180 a 180)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN lat COMMENT 'Latitude de l epicentre en degres decimaux (-90 a 90)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN profondeur_km COMMENT 'Profondeur de l hypocentre en kilometres';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN couche COMMENT 'Origine de la donnee : speed (flux temps reel) ou batch (chargement historique)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN region COMMENT 'Region extraite de lieu (texte apres la derniere virgule), sinon lieu complet, sinon Inconnu';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN x COMMENT 'Coordonnee x sur la sphere unite, calculee depuis lat/lon (pour le K-means)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN y COMMENT 'Coordonnee y sur la sphere unite, calculee depuis lat/lon (pour le K-means)';
# MAGIC ALTER TABLE workspace.seismes.silver_seismes ALTER COLUMN z COMMENT 'Coordonnee z sur la sphere unite, calculee depuis lat/lon (pour le K-means)';

# COMMAND ----------

#export des données en parquet pour lecture via BigQuery ensuite

spark.table(TABLE_SILVER).coalesce(1).write.mode("overwrite").parquet(f"{VOLUME}/export/seismes")
display(dbutils.fs.ls(f"{VOLUME}/export/seismes"))
