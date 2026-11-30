# Séismes en temps réel avec Databricks

TP Outils Big Data dans le cloud, Mastère Big Data & IA.
Auteur : ...

Le projet récupère en continu les séismes publiés par l'USGS, les stocke et les nettoie dans Databricks, puis les analyse dans un notebook Colab (cartes, clustering, régression). Le pipeline tourne tout seul toutes les heures. Tout est fait avec des versions gratuites.

## Architecture

```mermaid
flowchart LR
    USGS["API USGS<br/>GeoJSON"]
    subgraph DBX["Databricks : Job toutes les heures"]
        B["Bronze<br/>GeoJSON brut"] --> S["Silver<br/>table Delta"] --> G["Gold<br/>tables Delta"]
    end
    USGS --> B
    G -->|export Parquet| C["Colab<br/>plotly, scikit-learn"]
```

J'ai découpé les données en trois couches :

- **bronze** : les fichiers GeoJSON tels que l'API les renvoie, rangés par date dans un volume Databricks ;
- **silver** : une table Delta avec les séismes nettoyés et sans doublons ;
- **gold** : les séismes de magnitude 2,5 et plus, et une synthèse par région, prêts pour l'analyse.

La collecte se fait de deux façons. Une fois par jour, je récupère les 30 derniers jours (magnitude 2,5 et plus) pour avoir l'historique. À chaque exécution, je récupère aussi les séismes des dernières 24 heures pour avoir les plus récents. Les deux se recouvrent, et c'est le dédoublonnage du silver qui fusionne le tout.

## Outils

- **Databricks Free Edition** : stockage (volume, tables Delta), traitement PySpark et Job planifié
- **Google Colab** : visualisations et machine learning
- **Python** : requests, PySpark, pandas, plotly, scikit-learn

| Composant | Nœuds |
| --- | --- |
| Spark sur Databricks | 0 à gérer (calcul serverless, Databricks dimensionne les machines) |
| Stockage Databricks | 0 à gérer (stockage managé) |
| Colab | 1 machine virtuelle |

Avec un cluster classique, le même traitement demanderait au minimum 1 driver et 2 workers.

## Le pipeline

Le Job `pipeline_seismes` lance les trois notebooks à la suite, toutes les heures. Si une étape échoue, les suivantes ne se lancent pas, et je reçois un mail.

![Job Databricks](docs/screenshots/03_job_graph.png)
![Exécutions du Job](docs/screenshots/04_job_runs.png)

**01_bronze** télécharge le flux des dernières 24 heures à chaque passage, et le flux des 30 derniers jours une fois par jour. Les dossiers de plus de 30 jours sont supprimés pour que le volume ne grossisse pas indéfiniment.

![Bronze](docs/screenshots/02_bronze.png)

**02_silver** lit tout le bronze avec PySpark, garde pour chaque séisme sa version la plus récente (l'USGS révise parfois les magnitudes), retire ce qui n'est pas un séisme (tirs de carrière, explosions) et ajoute la région et des coordonnées 3D pour le clustering. Quelques `assert` arrêtent le Job si les données sont incohérentes. La table est documentée et taguée dans Unity Catalog.

![Table silver](docs/screenshots/05_silver_catalogue.png)
![Historique Delta](docs/screenshots/06_historique_delta.png)

**03_gold** crée `gold_seismes` et `gold_stats_regions`, puis les exporte en Parquet pour le notebook Colab.

![Tables gold](docs/screenshots/07_gold_tables.png)

Le notebook Colab lit l'export avec le SDK Databricks. Le jeton d'accès est dans les secrets Colab.

## Résultats

Sur la période du ... au ..., ... lignes brutes donnent ... séismes uniques. Le plus fort : magnitude ..., ....

### Carte

On retrouve la ceinture de feu du Pacifique. Les séismes les plus profonds sont dans les zones de subduction (Fidji-Tonga, Amérique du Sud, Japon).

![Carte](docs/screenshots/08_carte_monde.png)

### Gutenberg-Richter

Au-dessus de 4,5, le nombre de séismes est divisé par 10 environ à chaque point de magnitude, ce qui correspond à la loi de Gutenberg-Richter. En dessous, la courbe creuse puis remonte vers 4,5. En séparant les séismes selon le réseau qui les publie, on voit pourquoi : les réseaux régionaux américains détectent tout dès 2,5, alors que le catalogue mondial n'est complet qu'à partir de 4,5 environ. C'est un biais de détection, pas un phénomène physique.

![Gutenberg-Richter](docs/screenshots/09_gutenberg_richter.png)
![Par catalogue](docs/screenshots/10_catalogues.png)

![Séismes par jour](docs/screenshots/11_activite_jour.png)
![Régions](docs/screenshots/12_regions.png)

### K-means

Le clustering se fait uniquement sur la position des séismes, en coordonnées 3D pour que les points de part et d'autre de la longitude 180° soient bien considérés comme voisins. J'ai testé de 3 à 12 groupes avec l'indice de Davies-Bouldin (plus bas = mieux) :

| k | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 | 11 | 12 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Davies-Bouldin | 0,789 | 0,729 | 0,729 | 0,744 | 0,718 | 0,656 | 0,666 | 0,616 | 0,641 | 0,669 |

J'ai gardé k = 10. Les zones obtenues correspondent aux grandes régions sismiques.

![Zones](docs/screenshots/13_zones_kmeans.png)

### Régression linéaire

J'ai essayé d'estimer la magnitude à partir de la façon dont le séisme a été enregistré : nombre de stations, gap, rms, profondeur et réseau. Plus un séisme est fort, plus il est capté loin, donc par plus de stations.

Sur 20 % des données gardées pour le test : erreur moyenne de 0,39 point de magnitude, R² de 0,68. C'est une estimation sur des séismes qui ont déjà eu lieu, pas une prévision.

![Régression](docs/screenshots/14_regression.png)

### Probabilités par zone

Pour finir, j'ai calculé pour chaque zone la probabilité d'avoir au moins un séisme M3+, M4+, M5+ ou M6+ dans les 7 jours, avec une loi de Poisson basée sur le rythme observé. C'est surtout un exercice : la loi suppose des séismes indépendants, ce qui est faux juste après un gros séisme à cause des répliques.

![Probabilités](docs/screenshots/15_probabilites.png)

## Limites

- Le silver relit tout le bronze à chaque exécution. Avec plus de données, il faudrait passer en incrémental (Auto Loader + MERGE).
- Colab passe par un export Parquet au lieu de lire directement les tables Delta.
- Le K-means fait des groupes ronds alors que les frontières de plaques sont des arcs, DBSCAN serait sans doute plus adapté.
- La version gratuite de Databricks a un quota de calcul par jour et ne permet pas de choisir la région.
- Le gold pourrait être publié dans BigQuery pour être branché sur un outil BI.

## Lancer le projet

1. Créer un compte Databricks Free Edition, puis dans le SQL Editor :
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.seismes;
   CREATE VOLUME IF NOT EXISTS workspace.seismes.lake;
   ```
2. Importer les notebooks de `databricks/` et créer le Job (bronze → silver → gold, toutes les heures), ou l'importer depuis `job_pipeline_seismes.yml`.
3. Créer un jeton Databricks et l'ajouter dans les secrets Colab : `DATABRICKS_HOST` et `DATABRICKS_TOKEN`.
4. Lancer `colab/analyse.ipynb`.

## Contenu du repo

```
databricks/   notebooks bronze, silver, gold et définition du Job
colab/        notebook d'analyse
docs/         captures d'écran et animation du K-means
```

Source des données : [flux GeoJSON de l'USGS](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php)
