# Chicago Taxi Trips — Datalake médaillon (Airflow · PySpark · S3 · Postgres)

Pipeline de données de bout en bout, orchestré et reproductible en local :

1. **ingère** les trajets de taxi de Chicago depuis l'API SODA (open data) dans la couche **bronze** ;
2. les **nettoie, type, déduplique et contrôle** avec Spark dans la couche **silver** ;
3. calcule des **tables analytiques** (revenus par jour, durées, top zones…) dans la couche **gold** ;
4. les **expose** dans PostgreSQL pour la BI (SQL, Metabase en option).

Le tout tourne avec `docker compose` et un déclenchement de DAG : **`make all`**.

---

## 1. Démarrage rapide

### Prérequis

| Outil | Version testée | Remarque |
|---|---|---|
| Docker + Docker Compose v2 | Docker 29, Compose 2.x | `docker compose version` |
| RAM allouée à Docker | ≥ 6 Go | Spark tourne avec 3 Go de driver (variable `SPARK_DRIVER_MEMORY`) |
| Disque | ~6 Go | images (~3 Go) + données (~1 Go pour un trimestre) |
| `make` | optionnel | toutes les commandes sont aussi données en version brute |
| Accès Internet | — | API `data.cityofchicago.org`, Docker Hub, Maven Central, PyPI (au build) |

Ports utilisés : `8080` (Airflow), `8333` (S3), `8888` (navigateur du lake), `5432` (Postgres), `3000` (Metabase, optionnel).

### Lancement pas à pas

```bash
git clone <ce-repo> && cd chicago-taxi-datalake
```

```bash
cp .env.example .env        # identifiants locaux ; renseigner SODA_APP_TOKEN est recommandé (cf. §3)
```

```bash
docker compose up -d --build --wait   # ou : make up   (≈ 5 min au premier build)
```

```bash
./scripts/run_pipeline.sh 2023-01 2023-03   # ou : make run   — déclenche le DAG et suit son exécution
```

`make all` enchaîne les deux dernières étapes. Le script attend que le DAG soit chargé, le déclenche avec la période voulue, affiche l'état toutes les 20 s, puis le statut de chaque tâche.

Alternative sans script : ouvrir **http://localhost:8080** (`airflow` / `airflow`), DAG `chicago_taxi_pipeline` → *Trigger DAG w/ config* → choisir `start_month` / `end_month`.

### Consulter le résultat

| Quoi | Où |
|---|---|
| Orchestration, logs, durées | http://localhost:8080 (`airflow` / `airflow`) |
| Fichiers du lake (bronze / silver / gold) | http://localhost:8888/buckets/ (navigateur SeaweedFS) |
| Tables gold en SQL | `make psql` ou n'importe quel client : `localhost:5432`, base `warehouse`, utilisateur en lecture seule `bi_reader` / `bi_reader` |
| Requêtes d'exemple | [`sql/example_queries.sql`](sql/example_queries.sql) |
| Dashboard (optionnel) | `docker compose --profile bi up -d` → http://localhost:3000, ajouter la base Postgres `postgres:5432/warehouse` |
| Rapports qualité | `silver/_quality_reports/…` et `gold/_quality_reports/…` dans le lake |

```bash
make test    # 25 tests unitaires + intégration Spark, exécutés dans l'image du projet
make down    # arrêt (données conservées)
make clean   # arrêt + suppression des volumes
```

---

## 2. Architecture

```
                         ┌──────────────────────── Docker Compose ────────────────────────────┐
                         │                                                                    │
 ┌──────────────────┐    │  ┌───────────────────────── Airflow (LocalExecutor) ────────────┐  │
 │ API SODA         │    │  │                                                               │  │
 │ data.cityof      │────┼──┼─▶ ingest_month[2023-01..03]  (Python, 1 tâche mappée / mois)  │  │
 │ chicago.org      │ CSV│  │        │                                                      │  │
 │ (wrvz-psew)      │    │  │        ▼                                                      │  │
 └──────────────────┘    │  │   bronze_to_silver ──▶ silver_to_gold ──▶ gold_to_warehouse   │  │
                         │  │   (spark-submit local[*], un processus JVM par job)           │  │
                         │  └──────┬───────────────────────┬──────────────────┬─────────────┘  │
                         │         │ boto3 / s3a           │ s3a              │ JDBC           │
                         │         ▼                       ▼                  ▼                │
                         │  ┌─────────────────── SeaweedFS (S3) ─────────┐  ┌──────────────┐   │
                         │  │ bronze/  CSV bruts, partition par mois     │  │ PostgreSQL   │   │
                         │  │ silver/  Parquet typé + rejets + rapports  │  │ schéma gold  │──▶ SQL / Metabase
                         │  │ gold/    6 tables Parquet + rapports       │  │ (exposition) │   │
                         │  └────────────────────────────────────────────┘  └──────────────┘   │
                         └────────────────────────────────────────────────────────────────────┘
```

### Le DAG `chicago_taxi_pipeline`

```
prepare_lake ─┬─▶ plan_months ─▶ ingest_month (×N mois, 2 en parallèle) ─┐
              └─▶ load_reference_data ───────────────────────────────────┴─▶ bronze_to_silver ─▶ silver_to_gold ─▶ gold_to_warehouse
```

| Tâche | Rôle |
|---|---|
| `prepare_lake` | crée les buckets `bronze`, `silver`, `gold` si besoin |
| `plan_months` | transforme les paramètres `start_month` / `end_month` en liste de mois (max 12) |
| `ingest_month` | *dynamic task mapping* : une tâche par mois, retries avec backoff, 2 mois en parallèle max pour ménager l'API |
| `load_reference_data` | dépose le référentiel des 77 *community areas* de Chicago ([`seeds/`](seeds/community_areas.csv)) |
| `bronze_to_silver` | job Spark : typage, normalisation, validation, déduplication, contrôles qualité |
| `silver_to_gold` | job Spark : jointure avec le référentiel, agrégations métier, réconciliation |
| `gold_to_warehouse` | job Spark : publication des tables gold dans Postgres (chargement en staging puis swap atomique) |

Paramètres du DAG : `start_month` (défaut `2023-01`), `end_month` (défaut `2023-03`), `force_reingest` (défaut `false`).

### Organisation du lake

```
bronze/
  chicago_taxi_trips/trip_start_month=2023-01/part-00000.csv …   ← réponses de l'API, octet pour octet
  chicago_taxi_trips/trip_start_month=2023-01/_manifest.json     ← requête, nb de lignes, fichiers ; sert de marqueur de succès
  reference/community_areas/community_areas.csv
silver/
  chicago_taxi_trips/trip_month=2023-01/*.parquet                ← données propres et typées
  chicago_taxi_trips_rejected/trip_month=2023-01/*.parquet       ← lignes rejetées + motif(s)
  _quality_reports/bronze_to_silver/2023-01_2023-03.json
gold/
  daily_kpis/ hourly_demand/ pickup_area_ranking/ top_routes/ payment_mix/ company_performance/
  _quality_reports/silver_to_gold/latest.json
```

### Arborescence du code

```
dags/chicago_taxi_pipeline.py          DAG Airflow (orchestration uniquement, aucune logique métier)
src/taxi_pipeline/
  common/        config (variables d'env), SparkSession, abstraction object store (S3 / fichiers locaux), périodes
  ingestion/     client SODA paginé + atterrissage bronze (CLI utilisable hors Airflow)
  transformations/ silver.py, gold.py : fonctions DataFrame pures → testées unitairement
  quality/       mini-framework de contrôles qualité (bloquants / non bloquants + rapport JSON)
  jobs/          points d'entrée Spark (lecture → transformations → contrôles → écriture)
tests/           tests unitaires + test d'intégration bronze→gold sur un lake local
docker/          Dockerfile Airflow+Spark, init Postgres, entrypoint SeaweedFS
sql/             requêtes d'exemple sur la couche d'exposition
scripts/         run_pipeline.sh (déclenchement + suivi du DAG)
```

---

## 3. Le jeu de données et sa reproductibilité

- **Source** : [Chicago Taxi Trips 2013-2023](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew), endpoint SODA `https://data.cityofchicago.org/resource/wrvz-psew.csv`.
- **Période retenue par défaut : 1er trimestre 2023 (`2023-01` → `2023-03`)**, de l'ordre d'1,5 million de trajets. 2023 est l'année la plus récente du jeu ; un trimestre donne un volume représentatif (saisonnalité semaine/week-end, plusieurs mois pour les agrégats mensuels) tout en restant confortable sur un portable.
- La période se change sans toucher au code : `make run START=2023-04 END=2023-06`, ou via la config du DAG.

**Extraction** (cf. [`soda_client.py`](src/taxi_pipeline/ingestion/soda_client.py)) : pour chaque mois, l'API est paginée par pages de 50 000 lignes avec :

```
$select = trip_id, taxi_id, trip_start_timestamp, … , dropoff_centroid_longitude   (21 colonnes)
$where  = trip_start_timestamp >= '2023-01-01T00:00:00' AND trip_start_timestamp < '2023-02-01T00:00:00'
$order  = trip_start_timestamp, trip_id      ← ordre total et stable : les pages ne se chevauchent pas
$limit  = 50000   $offset = 0, 50000, 100000, …
```

Exemple de requête équivalente, pour explorer à la main :

```bash
curl -G 'https://data.cityofchicago.org/resource/wrvz-psew.csv' \
  --data-urlencode "\$where=trip_start_timestamp >= '2023-01-01T00:00:00' AND trip_start_timestamp < '2023-02-01T00:00:00'" \
  --data-urlencode '$order=trip_start_timestamp, trip_id' \
  --data-urlencode '$limit=5'
```

Le téléchargement peut aussi être lancé **hors Airflow**, avec le même code :

```bash
docker compose exec airflow-scheduler python -m taxi_pipeline.ingestion.bronze_ingestion --start-month 2023-01 --end-month 2023-03
```

Notes :
- Seules les colonnes `*_centroid_location` (doublons WKT de latitude/longitude) ne sont pas extraites.
- Sans *app token*, l'API Socrata limite le débit : l'ingestion fonctionne mais est plus lente. Un token gratuit (compte sur data.cityofchicago.org → *Developer settings*) se renseigne dans `.env` (`SODA_APP_TOKEN`).
- Les horodatages de la source sont des heures locales de Chicago sans fuseau, arrondies au quart d'heure (anonymisation). Spark est configuré en UTC pour les conserver tels quels.

---

## 4. Transformations

### Bronze → Silver ([`transformations/silver.py`](src/taxi_pipeline/transformations/silver.py))

Le bronze est lu avec un schéma **100 % chaînes** : le typage est une étape explicite, et une valeur invalide devient `null` au lieu de casser la lecture.

| Étape | Détail |
|---|---|
| Typage | timestamps, `int`, `double`, montants en `decimal(10,2)` |
| Normalisation | `payment_type` harmonisé (`CASH` → `Cash`), espaces des noms de compagnies, `Unknown` pour les valeurs manquantes ; *community area* hors 1..77 → `null` ; `trip_seconds` manquant recalculé depuis les timestamps |
| Colonnes dérivées | `trip_date`, `trip_month`, `pickup_hour`, `pickup_day_of_week` (ISO), `trip_minutes`, `avg_speed_mph`, `tip_pct` |
| **Rejets** (lignes écartées dans `chicago_taxi_trips_rejected`, avec motifs) | `trip_id` ou début manquant, fin avant début, durée < 0 ou > 24 h, distance ou montant négatif, `trip_total` manquant, trajet hors du mois de sa partition |
| **Anomalies douces** (lignes gardées, `is_outlier = true`) | durée < 1 min ou > 4 h, > 100 miles, tarif > 500 $, vitesse > 80 mph. Exclues des KPIs de durée, conservées pour les revenus |
| Déduplication | une ligne par `trip_id`, de façon déterministe |

### Silver → Gold ([`transformations/gold.py`](src/taxi_pipeline/transformations/gold.py))

| Table | Grain | Contenu |
|---|---|---|
| `daily_kpis` | jour | trajets, taxis actifs, revenu total / tarifs / pourboires, revenu moyen, **durée moyenne et médiane**, distance, % d'anomalies, revenu par taxi |
| `hourly_demand` | jour de semaine × heure | volume moyen par jour, durée, vitesse, revenu moyen (prêt pour une heatmap) |
| `pickup_area_ranking` | mois × zone | **classement des zones de prise en charge** (jointure avec le référentiel : nom, secteur), part des trajets, revenu |
| `top_routes` | paire de zones | 100 trajets origine → destination les plus fréquents (double jointure sur le référentiel) |
| `payment_mix` | mois × moyen de paiement | part des trajets et du revenu, taux de pourboire |
| `company_performance` | mois × compagnie | trajets, flotte active, revenu par taxi, trajets par taxi |

### Qualité des données

Chaque job calcule des contrôles et écrit un **rapport JSON** dans le lake. Les contrôles **bloquants** font échouer la tâche Airflow **avant** l'écriture : des données invalides n'atteignent jamais la couche suivante.

- silver : non vide, ratio de lignes valides ≥ 90 % (`DQ_MIN_VALID_RATIO`), unicité de `trip_id`, absence de `null` sur les colonnes clés, montants non négatifs ; part d'anomalies < 10 % (non bloquant, alerte) ;
- gold : tables non vides, **réconciliation** (nombre de trajets et revenu de `daily_kpis` = silver), revenus non négatifs.

Rapport silver obtenu sur le 1er trimestre 2023 (données réelles) :

```json
"metrics": {
  "bronze_rows": 1446439, "silver_rows": 1444929, "rejected_rows": 1510, "duplicates_removed": 0,
  "rejection_breakdown": {"missing_trip_total": 1315, "invalid_duration": 195, "end_before_start": 9}
},
"passed": true      // 99,9 % de lignes valides, 4,9 % d'anomalies douces
```

### Résultats sur le 1er trimestre 2023

Exécution complète en local : ingestion ≈ 17 min (sans app token), traitements Spark ≈ 2 min.

| Mois | Trajets | Revenu total | Durée moyenne |
|---|---|---|---|
| 2023-01 | 414 005 | 10,43 M$ | 18,4 min |
| 2023-02 | 446 298 | 11,04 M$ | 18,7 min |
| 2023-03 | 584 626 | 15,46 M$ | 20,1 min |

- Top zones de prise en charge (mars) : Near North Side (22 %), O'Hare (19 %), Loop (17 %).
- Trajet le plus fréquent : Near North Side → Near North Side ; puis Loop ↔ Near North Side.
- Paiement : carte bancaire 38 % des trajets (pourboire moyen 28 %), espèces 29 % (pourboires quasi absents des données, car non déclarés).

### Idempotence

Relancer le DAG sur une même période redonne exactement le même état :
- **bronze** : un mois qui a son `_manifest.json` est sauté (sauf `force_reingest`) ; une tentative interrompue est nettoyée avant d'être rejouée ;
- **silver** : écrasement dynamique des seules partitions `trip_month` traitées ; les autres mois ne sont pas touchés ;
- **gold** : tables recalculées intégralement depuis silver ;
- **Postgres** : chargement en tables `__staging` puis swap dans une transaction : les lecteurs ne voient jamais une table à moitié chargée.

---

## 5. Choix techniques et arbitrages

| Sujet | Choix | Pourquoi / compromis |
|---|---|---|
| Orchestrateur | **Airflow 2.10** (LocalExecutor + Postgres) | standard du marché ; *dynamic task mapping* pour paralléliser par mois ; paramètres typés dans l'UI. Airflow 3 est sorti mais 2.10 reste le plus documenté pour une démo locale. |
| Stockage objet | **SeaweedFS** (API S3) | le socle du lake est du S3 : le même code tourne sur AWS S3 / GCS / MinIO en changeant l'endpoint. L'image MinIO n'est plus publiée sur Docker Hub ; SeaweedFS (Apache 2.0) tient en un conteneur et offre un navigateur web. |
| Exécution Spark | **Spark 3.5 en `local[*]`, un processus par job** lancé par Airflow | pas de cluster à maintenir pour quelques millions de lignes, et la JVM ne vit pas dans le worker Airflow (isolation, mémoire libérée à chaque job). En production : `SparkSubmitOperator` vers un cluster, Spark on Kubernetes, EMR / Dataproc / Databricks — le code des jobs ne change pas. |
| Jars Spark | `hadoop-aws`, SDK AWS, driver JDBC **intégrés à l'image** | aucun téléchargement à l'exécution, versions figées et alignées avec Hadoop 3.3.4 embarqué par PySpark 3.5. |
| Ingestion | **Python + requests** dans Airflow, pas Spark | tâche limitée par le réseau : Spark n'apporte rien pour paginer une API. |
| Format bronze | CSV **brut, non modifié** + manifeste | rejouabilité totale de silver sans retourner à la source, traçabilité (requête exacte, nombre de lignes). |
| Format silver / gold | **Parquet** partitionné par mois | colonnaire, compressé, lu nativement par tous les moteurs. Delta Lake / Iceberg apporteraient ACID et *time travel*, mais ajoutent une dépendance : écarté pour rester simple (cf. §6). |
| Partitionnement | par **mois** | correspond à l'unité d'ingestion et de retraitement ; une partition par jour produirait beaucoup de petits fichiers pour ce volume. |
| Gold | recalcul complet | quelques milliers de lignes, toujours cohérent avec silver, pas de logique de merge. À revoir si l'historique grossit (incrémental par mois). |
| Exposition | **PostgreSQL** (+ Metabase optionnel) | n'importe quel outil BI s'y connecte ; utilisateur en lecture seule dédié. Le lake reste la source de vérité. |
| Qualité | mini-framework maison | quelques dizaines de lignes, lisible ; Great Expectations / Soda seraient plus complets mais lourds pour ce périmètre. |
| Tests | logique métier en **fonctions DataFrame pures** | testables sans S3 ni Airflow ; l'abstraction *object store* permet aussi de tester ingestion et jobs sur un lake local. |
| Configuration | variables d'environnement, `.env` | même image en local / CI / prod ; aucun secret dans le code (identifiants de `.env.example` = dev local uniquement). |

---

## 6. Avec plus de temps

- **Table format** : Delta Lake ou Apache Iceberg (+ catalogue type Nessie / Hive Metastore) pour l'ACID, le *schema evolution*, le *time travel* et le `MERGE` incrémental en gold.
- **Ingestion incrémentale planifiée** : DAG `@monthly` basé sur `data_interval_start` (déjà découpé par mois), *backfill* natif d'Airflow, et `Dataset`s Airflow pour déclencher le traitement dès qu'un mois arrive.
- **Spark distribué** : cluster Spark (ou Spark on Kubernetes) et `SparkSubmitOperator`, réglage des ressources par job.
- **Qualité** : Great Expectations / Soda Core, tests statistiques (dérive de volume par rapport aux mois précédents), alerting (Slack / e-mail) sur échec ou contrôle non bloquant en alerte.
- **Modélisation** : couche gold en étoile (faits trajets + dimensions temps, zone, compagnie) avec dbt sur Postgres / DuckDB / Trino, documentation et lignage.
- **Enrichissements** : géographie fine (census tracts, polygones des zones), météo, jours fériés.
- **Exposition** : dashboard Metabase/Superset provisionné automatiquement, ou API (FastAPI) sur les tables gold ; requêtage direct du lake via Trino / DuckDB.
- **Industrialisation** : CI (lint `ruff`, tests, build d'image), secrets dans un coffre (Vault, AWS Secrets Manager), Terraform pour un déploiement cloud, observabilité (métriques de pipeline, lignage OpenLineage).
- **Gouvernance** : *data contracts* sur le schéma source, gestion de la rétention et du RGPD (les identifiants `taxi_id` sont déjà pseudonymisés à la source).

---

## 7. Dépannage

| Symptôme | Piste |
|---|---|
| Tâche Spark tuée (`exit code 137`) | augmenter la mémoire de Docker ou baisser `SPARK_DRIVER_MEMORY` dans `.env` |
| `ingest_month` lent ou en retry 429 | API Socrata limitée : renseigner `SODA_APP_TOKEN`, ou réduire la période |
| Port déjà utilisé | modifier le mapping `ports` correspondant dans `docker-compose.yml` |
| Repartir de zéro | `make clean && make all` |
| Rejouer un mois depuis l'API | déclencher le DAG avec `"force_reingest": true` |
