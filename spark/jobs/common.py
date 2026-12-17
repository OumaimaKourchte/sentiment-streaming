
"""Configuration et fonctions partagées par tous les jobs Spark."""
import os

from pyspark.ml.feature import StopWordsRemover
from pyspark.sql import SparkSession, functions as F

# Data lake
LAKE = "s3a://lake"
BRONZE_PATH = f"{LAKE}/bronze/posts"
SILVER_PATH = f"{LAKE}/silver/posts"
GOLD_PATH = f"{LAKE}/gold/sentiment_hourly"

# Kafka
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

# MinIO
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_USER = os.environ["MINIO_USER"]
MINIO_PASSWORD = os.environ["MINIO_PASSWORD"]

# PostgreSQL
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DATABASE = os.environ["POSTGRES_DB"]
PG_USER = os.environ["POSTGRES_USER"]
PG_PASSWORD = os.environ["POSTGRES_PASSWORD"]

PG_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DATABASE}"

PG_PROPS = {
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver",
}



def get_spark(name: str, enable_hudi: bool = False) -> SparkSession:
    builder = (
        SparkSession.builder.appName(name)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_USER)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
    )

    if enable_hudi:
        builder = (
            builder
            .config(
                "spark.sql.extensions",
                "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"
            )
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.hudi.catalog.HoodieCatalog"
            )
            .config(
                "spark.kryo.registrator",
                "org.apache.spark.HoodieSparkKryoRegistrar"
            )
        )

    return builder.getOrCreate()



LANGS = ["en", "fr", "ar"]

# Les négations portent le sentiment : on ne les retire jamais.
NEGATIONS = {
    "en": {"no", "not", "nor", "don't", "isn't", "wasn't", "aren't", "can't", "won't",
           "didn't", "doesn't", "couldn't", "shouldn't", "wouldn't", "cannot"},
    "fr": {"ne", "pas", "n", "non", "jamais", "rien"},
    "ar": set(),
}
ARABIC_STOPWORDS = (
    "في من على الى عن مع هذا هذه ذلك التي الذي الذين ان كان كانت هو هي هم انا انت نحن "
    "او ثم قد كل بعد قبل عند حتى اذا يا و ف ب ل ديال دي هاد هادي هادا واش لي اللي "
    "شي غير حيت بحال فاش منين دابا راه راك كاين"
).split()


def stopwords(lang):
    if lang == "ar":
        return ARABIC_STOPWORDS
    name = {"en": "english", "fr": "french"}[lang]
    words = StopWordsRemover.loadDefaultStopWords(name)
    return [w for w in words if w not in NEGATIONS[lang]]


def model_path(lang):
    return f"s3a://models/sentiment_lr_{lang}"


def is_replay(col):
    """Environ 12,5 % des textes sont réservés au flux et jamais vus à l'entraînement.

    Même règle que dans producer.py.
    """
    return F.substring(F.md5(col), 1, 1).isin("0", "1")


def clean_text(col, lang):
    """Normalisation par langue (en, fr, ar). `lang` est une colonne."""
    c = F.lower(col)
    c = F.regexp_replace(c, r"http\S+|www\.\S+|@\w+", " ")

    en = F.regexp_replace(c, r"[^a-z\s']", " ")

    fr = F.regexp_replace(c, r"[^a-zàâäéèêëîïôöùûüÿçœæ\s]", " ")

    # Arabe : retirer voyelles brèves et tatweel, unifier alef / ya / ta marbuta.
    ar = F.regexp_replace(c, "[\u064B-\u065F\u0670\u0640]", "")
    ar = F.translate(ar, "أإآىة", "اااىه")
    ar = F.translate(ar, "ى", "ي")
    ar = F.regexp_replace(ar, "[^\u0621-\u064Aa-z\\s]", " ")

    c = F.when(lang == "ar", ar).when(lang == "fr", fr).otherwise(en)
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def hudi_options(table, key, precombine, partition):
    return {
        "hoodie.table.name": table,
        "hoodie.datasource.write.recordkey.field": key,
        "hoodie.datasource.write.precombine.field": precombine,
        "hoodie.datasource.write.partitionpath.field": partition,
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.hive_sync.enable": "false",
    }
