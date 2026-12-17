# Analyse de sentiments des réseaux sociaux en streaming

Plateforme de traitement et d'analyse des sentiments multilingues en temps réel, basée sur une architecture Big Data distribuée.

Le projet permet de collecter des messages, de les traiter en streaming, de détecter leur langue et de classifier leur sentiment (positif ou négatif) à l'aide de modèles de Machine Learning entraînés avec Apache Spark MLlib.

## Architecture

```text
Producteur
    │
    ▼
  Kafka
    │
    ▼
Bronze (MinIO)
    │
    ▼
Silver (Apache Hudi + Spark MLlib)
    │
    ▼
Gold (Apache Hudi + PostgreSQL)
    │
    ▼
Superset (Dashboard)
```

L'ensemble du pipeline est orchestré par **Apache Airflow** et déployé avec **Docker Compose**.

## Technologies utilisées

| Composant | Technologie | Rôle |
|---|---|---|
| Collecte des données | Python | Génération et publication des messages |
| Streaming | Apache Kafka | Transport des messages en temps réel |
| Data Lake | MinIO | Stockage des données brutes |
| Traitement distribué | Apache Spark | Traitement batch et streaming |
| Stockage analytique | Apache Hudi | Gestion des données Silver et Gold |
| Machine Learning | Spark MLlib | Entraînement et classification des sentiments |
| Base de données | PostgreSQL | Stockage des métriques et résultats analytiques |
| Orchestration | Apache Airflow | Planification et exécution des tâches |
| Suivi des expériences | MLflow | Suivi des paramètres et métriques des modèles |
| Visualisation | Apache Superset | Tableaux de bord interactifs |
| Conteneurisation | Docker Compose | Déploiement de la plateforme |

## Prérequis

- Docker Desktop avec Docker Compose.
- Au moins 12 Go de RAM alloués à Docker (16 Go recommandés).
- Git.
- Le dataset **Sentiment140** téléchargé depuis Kaggle.

### Préparation des données

Placer le fichier `sentiment140.csv` dans le dossier `data/` :

```text
data/
└── sentiment140.csv
```

Les corpus français (Allociné) et arabe (MAC) sont téléchargés automatiquement au premier démarrage, selon la configuration du projet.

## Démarrage du projet

### 1. Cloner le dépôt

```bash
git clone https://github.com/OumaimaKourchte/sentiment-streaming/
cd sentiment-streaming
```

### 2. Configurer les variables d'environnement

Copier le fichier d'exemple :

```bash
cp .env.example .env
```

Modifier ensuite le fichier `.env` pour définir les mots de passe et les paramètres nécessaires.

Sous Linux, ajuster également `DOCKER_GID` si nécessaire.

### 3. Construire et démarrer les services

```bash
docker compose up -d --build
```

Au premier démarrage, le pipeline initialise les différents composants, télécharge les corpus Allociné et MAC, entraîne les modèles de classification des sentiments pour les trois langues, puis démarre le traitement du flux.

Le premier lancement peut prendre plusieurs minutes, notamment à cause du téléchargement des dépendances et de l'entraînement des modèles.

### 4. Vérifier les services

```bash
docker compose ps
```

Pour consulter les logs :

```bash
docker compose logs -f
```

Pour suivre un service particulier :

```bash
docker compose logs -f spark-master
```

## Fonctionnement du pipeline

Le pipeline est organisé en trois zones de traitement :

### 1. Bronze — Données brutes

- Collecte des messages par le producteur Python.
- Publication des messages dans Kafka.
- Ingestion des événements depuis Kafka.
- Stockage des données brutes dans MinIO.

### 2. Silver — Traitement et classification

- Lecture des données depuis Kafka.
- Nettoyage et préparation des messages.
- Détection et prise en compte de la langue.
- Classification des sentiments à l'aide des modèles Spark MLlib.
- Stockage des données traitées dans Apache Hudi.

Les modèles sont entraînés séparément pour les trois langues : anglais, français et arabe.

### 3. Gold — Agrégation et analyse

- Agrégation des résultats de classification.
- Calcul des indicateurs analytiques.
- Stockage des données agrégées dans Apache Hudi et PostgreSQL.
- Exploitation des données dans les tableaux de bord Superset.

Apache Airflow orchestre les traitements périodiques. La zone Gold est actualisée toutes les 10 minutes selon la planification configurée.

## Modèles de Machine Learning

Trois modèles de classification des sentiments sont entraînés avec **Apache Spark MLlib**.

| Langue | Code | Dataset | Part du flux |
|---|---|---|---:|
| Anglais | `en` | Sentiment140 | 50 % |
| Français | `fr` | Allociné | 30 % |
| Arabe | `ar` | MAC | 20 % |

Environ 12,5 % de chaque corpus est réservé à la constitution du flux de données et exclu de l'entraînement.

Les métriques d'évaluation de chaque modèle sont enregistrées dans la table PostgreSQL `model_metrics` et les expériences d'entraînement sont suivies avec MLflow.

## Interfaces de la plateforme

Une fois les services démarrés, les interfaces sont accessibles depuis le navigateur :

| Service | URL | Identifiants |
|---|---|---|
| Spark Master | http://localhost:8080 | Aucun |
| Spark Worker | http://localhost:8082 | Aucun |
| Airflow | http://localhost:8081 | `AIRFLOW_USERNAME` / `AIRFLOW_PASSWORD` du `.env` |
| MLflow | http://localhost:5000 |  |
| Superset | http://localhost:8088 | `admin` / `SUPERSET_ADMIN_PASSWORD` du `.env` |
| MinIO | http://localhost:9001 | `MINIO_USER` / `MINIO_PASSWORD` du `.env` |

Le dashboard Superset est initialisé automatiquement par le projet, selon la configuration du service.

## Structure du projet

```text
sentiment-streaming/
│
├── docker-compose.yml
├── .env.example
│
│── mlflow/
│   ├── Dockerfile
├
├── producer/
│   ├── Dockerfile
│   └── producer.py
└   └── requirements.txt
│
├── spark/
│   ├── Dockerfile
│   └── jobs/
│       ├── train_model.py
│       ├── bronze_ingest.py
│       ├── stream_silver.py
│       ├── gold_aggregate.py
│       ├── quality_check.py
│       ├── incremental_report.py
│       ├── top_words.py
│       ├── wait_for_silver.py
│       ├── archive_bronze.py
│       ├── common.py
│       └── submit.sh
│
├── airflow/
│   ├── Dockerfile
│   └── dags/
│       └── sentiment_dags.py
│
├── dashboard/
│   ├── Dockerfile
│   └── superset_config.py
│
├── data/
│   └── sentiment140.csv
│

```

## Arrêt de la plateforme

Pour arrêter les conteneurs sans supprimer les volumes :

```bash
docker compose down
```

Pour arrêter les conteneurs et supprimer également les volumes et les données persistées :

```bash
docker compose down -v
```

**Attention :** la deuxième commande supprime les données stockées dans les volumes Docker. Elle est notamment utile lors d'une réinitialisation complète de l'environnement, mais ne doit pas être exécutée sans sauvegarde si les données doivent être conservées.

---

## Auteur

Projet académique réalisé dans le cadre du Master Data Analytics & AI .