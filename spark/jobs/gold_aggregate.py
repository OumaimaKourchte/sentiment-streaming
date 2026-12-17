
"""SILVER (Hudi) -> GOLD (Hudi) -> PostgreSQL.

Aggregates sentiment by hour, language and keyword.
Uses Hudi UPSERT to keep one record per aggregation key.
Refreshes PostgreSQL with the complete Gold snapshot.
"""

from pyspark.sql import functions as F

from common import (
    get_spark,
    hudi_options,
    SILVER_PATH,
    GOLD_PATH,
    PG_URL,
    PG_PROPS,
)

TABLE_NAME = "gold_sentiment_hourly"
PARTITION_FIELD = "lang"

spark = get_spark("gold_aggregate", enable_hudi=True)
spark.sparkContext.setLogLevel("WARN")

try:
    # 1. Read the latest Silver Hudi table
    silver = spark.read.format("hudi").load(SILVER_PATH)

    silver.createOrReplaceTempView("silver_posts")

    # 2. Aggregate sentiment
    gold = spark.sql("""
        SELECT
            concat_ws(
                '::',
                date_format(
                    date_trunc('hour', event_time),
                    'yyyyMMddHH'
                ),
                coalesce(lang, 'unknown'),
                coalesce(keyword, 'autre')
            ) AS gold_key,

            date_trunc('hour', event_time) AS hour,

            coalesce(lang, 'unknown') AS lang,
            coalesce(keyword, 'autre') AS keyword,

            COUNT(*) AS nb_posts,

            SUM(
                CASE WHEN sentiment = 'positive'
                THEN 1 ELSE 0 END
            ) AS nb_positive,

            SUM(
                CASE WHEN sentiment = 'negative'
                THEN 1 ELSE 0 END
            ) AS nb_negative,

            ROUND(AVG(score_positive), 4) AS avg_score,

            ROUND(
                100.0 * AVG(
                    CASE WHEN sentiment = 'positive'
                    THEN 1.0 ELSE 0.0 END
                ),
                2
            ) AS pct_positive

        FROM silver_posts

        WHERE event_time IS NOT NULL

        GROUP BY
            date_trunc('hour', event_time),
            coalesce(lang, 'unknown'),
            coalesce(keyword, 'autre')
    """)

    # 3. Add an update timestamp for Hudi precombine
    gold = gold.withColumn(
        "updated_at",
        F.current_timestamp()
    )

    # 4. Write/upsert into Hudi GOLD
    options = hudi_options(
        TABLE_NAME,
        "gold_key",
        "updated_at",
        PARTITION_FIELD
    )

    (
        gold.write
        .format("hudi")
        .options(**options)
        .mode("append")
        .save(GOLD_PATH)
    )

    # 5. Read the committed Gold snapshot
    gold_snapshot = spark.read.format("hudi").load(GOLD_PATH)

    # 6. Refresh PostgreSQL with the complete snapshot
    (
        gold_snapshot
        .drop("_hoodie_commit_time",
              "_hoodie_commit_seqno",
              "_hoodie_record_key",
              "_hoodie_partition_path",
              "_hoodie_file_name")
        .write
        .mode("overwrite")
        .jdbc(
            PG_URL,
            TABLE_NAME,
            properties=PG_PROPS
        )
    )

    print("================================")
    print("GOLD AGGREGATION SUCCESSFUL")
    print("Hudi path:", GOLD_PATH)
    print("PostgreSQL table:", TABLE_NAME)
    print("Total records:", gold_snapshot.count())
    print("================================")

finally:
    spark.stop()
