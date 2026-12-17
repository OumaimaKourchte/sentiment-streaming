
"""BRONZE -> nettoyage -> classification MLlib -> upsert Hudi SILVER."""

from functools import reduce

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    TimestampType,
    DateType
)

from common import (
    get_spark,
    clean_text,
    hudi_options,
    BRONZE_PATH,
    SILVER_PATH,
    LAKE,
    LANGS,
    model_path
)

spark = get_spark("stream_silver", enable_hudi=True)
spark.sparkContext.setLogLevel("WARN")

# Un modèle par langue, préalablement entraîné.
models = {lang: PipelineModel.load(model_path(lang)) for lang in LANGS}

# Schéma des fichiers Parquet de Bronze.
bronze_schema = StructType([
    StructField("raw_json", StringType(), True),
    StructField("topic", StringType(), True),
    StructField("partition", IntegerType(), True),
    StructField("offset", LongType(), True),
    StructField("kafka_ts", TimestampType(), True),
    StructField("ingest_date", DateType(), True)
])

# Schéma du message JSON original.
post_schema = StructType([
    StructField("post_id", StringType(), True),
    StructField("text", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("lang", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("keyword", StringType(), True)
])

# Lire les nouveaux fichiers Bronze en continu.
bronze_stream = (
    spark.readStream
    .schema(bronze_schema)
    .option("maxFilesPerTrigger", 10)
    .parquet(BRONZE_PATH)
)

# Extraire les messages JSON.
parsed = (
    bronze_stream
    .select(
        F.from_json(
            F.col("raw_json"),
            post_schema
        ).alias("message")
    )
    .select("message.*")
    .withColumn("event_time", F.to_timestamp("event_time"))
    .withColumn("clean_text", clean_text(F.col("text"), F.col("lang")))
    .filter(
        F.col("post_id").isNotNull()
        & F.col("lang").isin(LANGS)
        & F.col("event_time").isNotNull()
        & F.col("clean_text").isNotNull()
        & (F.length("clean_text") > 0)
    )
)


def write_batch(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    # Éviter les doublons à l'intérieur du micro-batch.
    batch = batch_df.dropDuplicates(["post_id"])

    # Classification MLlib : chaque message passe par le modèle de sa langue.
    parts = [
        models[lang].transform(batch.filter(F.col("lang") == lang))
        .select(
            "post_id",
            "text",
            "clean_text",
            "event_time",
            "lang",
            "user_id",
            "keyword",
            F.when(F.col("prediction") == 1.0, "positive")
             .otherwise("negative").alias("sentiment"),
            vector_to_array("probability")[1].alias("score_positive"),
        )
        for lang in LANGS
    ]
    out = reduce(DataFrame.unionByName, parts)

    # Upsert Hudi : post_id est la clé du message.
    (
        out.write
        .format("hudi")
        .options(**hudi_options(
            "silver_posts",
            "post_id",
            "event_time",
            "lang"
        ))
        .mode("append")
        .save(SILVER_PATH)
    )

    print(f"Silver batch {batch_id} processed")


query = (
    parsed.writeStream
    .foreachBatch(write_batch)
    # Nouveau checkpoint : l'ancienne version lisait Kafka.
    .option(
        "checkpointLocation",
        f"{LAKE}/checkpoints/silver_from_bronze"
    )
    .trigger(processingTime="30 seconds")
    .start()
)

query.awaitTermination()
