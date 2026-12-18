
"""
Entraîne un pipeline NLP MLlib par langue (en, fr, ar)
et le sauvegarde dans MinIO.

MLflow :
- Une expérience : sentiment-analysis
- Trois runs : un par langue
- Enregistrement des paramètres et des métriques

Option --if-missing :
Ne rien faire si les trois modèles existent déjà.
"""

import sys
import os
from datetime import datetime, timezone

import mlflow

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator
)
from pyspark.ml.feature import Tokenizer, StopWordsRemover, HashingTF, IDF
from pyspark.sql import functions as F

from common import (
    get_spark,
    clean_text,
    stopwords,
    model_path,
    is_replay,
    LANGS,
    PG_URL,
    PG_PROPS
)


DATA = "/data"

# Part du corpus utilisée pour l'entraînement
FRACTION = {
    "en": 0.25,
    "fr": 0.5,
    "ar": 1.0
}


def read_corpus(spark, lang):
    """Retourne les colonnes (text, label), avec 1.0 = positif."""

    if lang == "en":
        df = (
            spark.read
            .option("encoding", "ISO-8859-1")
            .option("escape", '"')
            .csv(f"{DATA}/sentiment140.csv")
            .toDF("target", "id", "date", "flag", "user", "text")
        )

        return df.select(
            "text",
            (F.col("target") == "4").cast("double").alias("label")
        )

    if lang == "fr":
        df = spark.read.json(f"{DATA}/allocine.jsonl")

        return df.select(
            F.col("review").alias("text"),
            F.col("polarity").cast("double").alias("label")
        )

    df = (
        spark.read
        .option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(f"{DATA}/mac.csv")
    )

    return (
        df.filter(F.col("type").isin("positive", "negative"))
        .select(
            F.col("tweets").alias("text"),
            (F.col("type") == "positive").cast("double").alias("label")
        )
    )


def train(spark, lang):
    """Entraîne, évalue et sauvegarde le modèle d'une langue."""

    # Paramètres du modèle
    num_features = 1 << (16 if lang == "ar" else 18)
    max_iter = 20
    reg_param = 0.05 if lang == "ar" else 0.01

    with mlflow.start_run(run_name=f"sentiment_{lang}"):

        # --------------------------------------------------
        # 1. Préparation des données
        # --------------------------------------------------

        data = (
            read_corpus(spark, lang)
            .filter(
                F.col("text").isNotNull()
                & ~is_replay(F.col("text"))
            )
            .select(
                "label",
                clean_text(
                    F.col("text"),
                    F.lit(lang)
                ).alias("clean_text")
            )
            .filter("length(clean_text) > 0")
            .sample(
                fraction=FRACTION[lang],
                seed=42
            )
        )

        # Séparation entraînement / test
        train_df, test_df = data.randomSplit(
            [0.8, 0.2],
            seed=42
        )

        # --------------------------------------------------
        # 2. Pondération des classes
        # --------------------------------------------------

        counts = {
            r["label"]: r["count"]
            for r in train_df.groupBy("label").count().collect()
        }

        if 0.0 not in counts or 1.0 not in counts:
            raise ValueError(
                f"[{lang}] Le jeu d'entraînement doit contenir "
                "des exemples positifs et négatifs."
            )

        total = sum(counts.values())

        weight = (
            F.when(
                F.col("label") == 1.0,
                total / (2 * counts[1.0])
            )
            .otherwise(
                total / (2 * counts[0.0])
            )
        )

        train_df = (
            train_df
            .withColumn("weight", weight)
            .cache()
        )

        try:

            # --------------------------------------------------
            # 3. Construction du pipeline MLlib
            # --------------------------------------------------

            pipeline = Pipeline(stages=[
                Tokenizer(
                    inputCol="clean_text",
                    outputCol="tokens"
                ),

                StopWordsRemover(
                    inputCol="tokens",
                    outputCol="filtered",
                    stopWords=stopwords(lang)
                ),

                HashingTF(
                    inputCol="filtered",
                    outputCol="tf",
                    numFeatures=num_features
                ),

                IDF(
                    inputCol="tf",
                    outputCol="features"
                ),

                LogisticRegression(
                    featuresCol="features",
                    labelCol="label",
                    weightCol="weight",
                    maxIter=max_iter,
                    regParam=reg_param
                )
            ])

            # Entraînement
            model = pipeline.fit(train_df)

            # --------------------------------------------------
            # 4. Évaluation
            # --------------------------------------------------

            pred = model.transform(test_df)

            auc = BinaryClassificationEvaluator(
                labelCol="label"
            ).evaluate(pred)

            evaluator = MulticlassClassificationEvaluator(
                labelCol="label"
            )

            acc = evaluator.evaluate(
                pred,
                {evaluator.metricName: "accuracy"}
            )

            f1 = evaluator.evaluate(
                pred,
                {evaluator.metricName: "f1"}
            )

            print(
                f"[{lang}] "
                f"AUC = {auc:.4f} | "
                f"Accuracy = {acc:.4f} | "
                f"F1 = {f1:.4f}"
            )

            # --------------------------------------------------
            # 5. Enregistrement dans MLflow
            # --------------------------------------------------

            mlflow.log_params({
                "language": lang,
                "algorithm": "LogisticRegression",
                "maxIter": max_iter,
                "regParam": reg_param,
                "numFeatures": num_features,
                "sample_fraction": FRACTION[lang],
                "train_test_split": "80/20",
                "class_weighting": True,
                "random_seed": 42
            })

            mlflow.log_metrics({
                "auc": float(auc),
                "accuracy": float(acc),
                "f1": float(f1)
            })

            # --------------------------------------------------
            # 6. Sauvegarde du modèle dans MinIO
            # --------------------------------------------------

            model.write().overwrite().save(model_path(lang))

            print(f"[{lang}] Modèle sauvegardé dans MinIO.")

            return (
                lang,
                datetime.now(timezone.utc).isoformat(),
                float(auc),
                float(acc),
                float(f1)
            )

        finally:
            train_df.unpersist()


def models_exist():
    """Vérifie si les trois modèles sont déjà disponibles."""

    try:
        for lang in LANGS:
            PipelineModel.load(model_path(lang))

        return True

    except Exception:
        return False


def main():

    spark = get_spark("train_model")
    spark.sparkContext.setLogLevel("WARN")

    try:

        # --------------------------------------------------
        # 1. Vérification des modèles existants
        # --------------------------------------------------

        if "--if-missing" in sys.argv and models_exist():
            print(
                "Modèles déjà présents : "
                "entraînement ignoré."
            )
            return

        # --------------------------------------------------
        # 2. Configuration MLflow
        # --------------------------------------------------

        tracking_uri = os.getenv(
            "MLFLOW_TRACKING_URI",
            "http://mlflow:5000"
        )

        mlflow.set_tracking_uri(tracking_uri)

        mlflow.set_experiment("sentiment-analysis-v1")

        print(f"MLflow Tracking URI : {tracking_uri}")
        print("Expérience MLflow : sentiment-analysis-v1")

        # --------------------------------------------------
        # 3. Entraînement des trois modèles
        # --------------------------------------------------

        metrics = [
            train(spark, lang)
            for lang in LANGS
        ]

        # --------------------------------------------------
        # 4. Sauvegarde des métriques dans PostgreSQL
        # --------------------------------------------------

        metrics_df = spark.createDataFrame(
            metrics,
            "lang string, trained_at string, auc double, "
            "accuracy double, f1 double"
        )

        (
            metrics_df.write
            .jdbc(
                PG_URL,
                "model_metrics",
                mode="append",
                properties=PG_PROPS
            )
        )

        print(
            "Les métriques des trois modèles "
            "ont été enregistrées dans PostgreSQL."
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
