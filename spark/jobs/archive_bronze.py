"""Archive la zone Bronze dans s3a://lake/archive (copie datée)."""
from datetime import date
from common import get_spark, BRONZE_PATH, LAKE

spark = get_spark("archive_bronze")
spark.read.parquet(BRONZE_PATH).write.mode("overwrite").parquet(f"{LAKE}/archive/{date.today()}")
