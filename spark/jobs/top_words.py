"""Mots les plus fréquents par sentiment."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import get_spark, SILVER_PATH, PG_URL, PG_PROPS, LANGS, NEGATIONS, stopwords

spark = get_spark("top_words", enable_hudi=True)
spark.sparkContext.setLogLevel("WARN")

try:
    silver = spark.read.format("hudi").load(SILVER_PATH)

    words = silver.select(
        "lang",
        "sentiment",
        F.explode(F.split("clean_text", " ")).alias("word"),
    ).filter(F.length("word") > 2)

    # Pour le nuage de mots on retire aussi les négations et mots vides de chaque langue.
    for lang in LANGS:
        stop = list(stopwords(lang)) + list(NEGATIONS[lang])
        words = words.filter(~((F.col("lang") == lang) & F.col("word").isin(stop)))

    window = Window.partitionBy("lang", "sentiment").orderBy(F.desc("count"))

    top = (
        words.groupBy("lang", "sentiment", "word")
        .count()
        .withColumn("rk", F.row_number().over(window))
        .filter("rk <= 50")
        .drop("rk")
    )

    top.write.jdbc(
        PG_URL,
        "gold_top_words",
        mode="overwrite",
        properties=PG_PROPS
    )

    print("TOP WORDS SUCCESSFUL")

finally:
    spark.stop()