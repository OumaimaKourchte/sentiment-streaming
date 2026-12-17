"""Démontre l'historique Hudi sur Silver : requête incrémentale et time travel."""
from common import get_spark, SILVER_PATH

spark = get_spark("incremental_report", enable_hudi=True)
spark.sparkContext.setLogLevel("WARN")

try:
    commits = [r[0] for r in
               spark.read.format("hudi").load(SILVER_PATH)
               .select("_hoodie_commit_time").distinct()
               .orderBy("_hoodie_commit_time").collect()]

    if len(commits) < 3:
        print("Pas encore assez de commits.")
    else:
        since = commits[-3]

        new_rows = (spark.read.format("hudi")
                    .option("hoodie.datasource.query.type", "incremental")
                    .option("hoodie.datasource.read.begin.instanttime", since)
                    .load(SILVER_PATH))
        print(f"INCREMENTAL : lignes écrites après le commit {since}")
        new_rows.groupBy("lang", "sentiment").count().show()

        past = spark.read.format("hudi").option("as.of.instant", since).load(SILVER_PATH)
        print(f"TIME TRAVEL : {past.count()} lignes dans Silver au commit {since}")
finally:
    spark.stop()
