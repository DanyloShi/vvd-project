import argparse
import csv
import json
from pathlib import Path
from time import perf_counter

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (
    DecisionTreeClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession, functions as F


SEED = 42
CLASSES = ("joy", "sadness", "anger", "fear", "love", "surprise")
AUDIO = {
    "Tempo": ("tempo", 1, 400),
    "Loudness (db)": ("loudness", -100, 15),
    "Energy": ("energy", 0, 100),
    "Danceability": ("danceability", 0, 100),
    "Positiveness": ("positiveness", 0, 100),
    "Speechiness": ("speechiness", 0, 100),
    "Liveness": ("liveness", 0, 100),
    "Acousticness": ("acousticness", 0, 100),
    "Instrumentalness": ("instrumentalness", 0, 100),
}
SPLITS = ("train", "validation", "test")


def read_csv(spark, directory, name):
    return spark.read.options(header=True, multiLine=True).csv(str(directory / name))


def bounded(column, minimum, maximum):
    number = column.try_cast("double")
    return F.when(number.between(minimum, maximum), number)


def prepare(spark, directory):
    release = read_csv(spark, directory, "release_info.csv")
    audio = read_csv(spark, directory, "audio_features.csv")
    songs = read_csv(spark, directory, "songs.csv")
    audits = {}
    for name, frame in (("release", release), ("audio", audio), ("songs", songs)):
        counts = frame.agg(
            F.count("*").alias("rows"), F.countDistinct("song_id").alias("unique_ids")
        ).first()
        audits[name] = counts.asDict()
        if not counts.rows or counts.rows != counts.unique_ids:
            raise ValueError(f"Expected nonempty unique song_id in {name}: {counts}")
    joined = release.join(audio, "song_id").join(
        songs.select("song_id", "Artist(s)", "song"), "song_id"
    )
    length = F.trim("Length")
    minutes = F.regexp_extract(length, r"^(\d+):[0-5]\d$", 1).try_cast("double")
    seconds = F.regexp_extract(length, r"^\d+:([0-5]\d)$", 1).try_cast("double")
    year = F.year(F.col("Release Date").try_cast("date"))
    artist = F.lower(F.regexp_replace(F.trim(F.col("Artist(s)")), r"\s+", " "))
    title = F.lower(F.regexp_replace(F.trim("song"), r"\s+", " "))
    group = F.when(
        (F.length(artist) > 0) & (F.length(title) > 0),
        F.to_json(F.struct(artist.alias("artist"), title.alias("title"))),
    ).otherwise(F.col("song_id"))
    bucket = F.pmod(F.xxhash64(group, F.lit(SEED)), F.lit(100))
    prepared = joined.select(
        F.when(bucket < 70, "train").when(bucket < 85, "validation").otherwise("test").alias("split"),
        F.coalesce(F.when(F.length(F.trim("Key")) > 0, F.trim("Key")), F.lit("Unknown")).alias("musical_key"),
        F.when((minutes * 60 + seconds) > 0, minutes * 60 + seconds).alias("duration_seconds"),
        F.when(year.between(1800, 2100), year.cast("double")).alias("release_year"),
        bounded(F.col("Popularity"), 0, 100).alias("popularity"),
        F.lower(F.trim("emotion")).alias("emotion"),
        *(bounded(F.col(old), low, high).alias(new) for old, (new, low, high) in AUDIO.items()),
    ).repartition(12, "split", F.rand(SEED)).cache()
    counts = {row.split: row["count"] for row in prepared.groupBy("split").count().collect()}
    if set(counts) != set(SPLITS) or any(sum(counts.values()) != row["rows"] for row in audits.values()):
        raise ValueError(f"Unexpected join or empty split: {audits}, {counts}")
    return prepared, audits, counts


def feature_pipeline(numeric):
    filled = [f"{name}_filled" for name in numeric]
    return Pipeline(stages=[
        Imputer(inputCols=numeric, outputCols=filled, strategy="median"),
        StringIndexer(inputCol="musical_key", outputCol="key_index", handleInvalid="keep"),
        OneHotEncoder(inputCols=["key_index"], outputCols=["key_vector"], dropLast=False),
        VectorAssembler(inputCols=filled + ["key_vector"], outputCol="features"),
    ])


def regression_scores(predictions):
    return {
        key: RegressionEvaluator(metricName=metric).evaluate(predictions)
        for key, metric in (("rmse", "rmse"), ("r2", "r2"))
    }


def classification_scores(predictions):
    size = len(CLASSES)
    matrix = [[0] * size for _ in CLASSES]
    for row in predictions.groupBy("label", "prediction").count().collect():
        matrix[int(row.label)][int(row.prediction)] = row["count"]
    details = []
    for index, name in enumerate(CLASSES):
        correct = matrix[index][index]
        support = sum(matrix[index])
        predicted = sum(row[index] for row in matrix)
        precision = correct / predicted if predicted else 0.0
        recall = correct / support if support else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        details.append({"emotion": name, "precision": precision, "recall": recall, "f1": f1, "support": support})
    scores = {f"macro_{key}": sum(row[key] for row in details) / size for key in ("precision", "recall", "f1")}
    scores["accuracy"] = sum(matrix[i][i] for i in range(size)) / sum(map(sum, matrix))
    return scores, details, matrix


def experiment(frame, output, task):
    classification = task == "classification"
    features = [name for name, _, _ in AUDIO.values()] + ["duration_seconds"]
    if classification:
        labels = F.create_map(*(item for idx, name in enumerate(CLASSES) for item in (F.lit(name), F.lit(float(idx)))))
        frame = frame.withColumn("label", F.element_at(labels, F.col("emotion")))
        candidates = [
            ("LogisticRegression", LogisticRegression(weightCol="weight", maxIter=40), [{"regParam": 0.001}, {"regParam": 0.02}]),
            ("DecisionTreeClassifier", DecisionTreeClassifier(weightCol="weight", seed=SEED), [{"maxDepth": 5}, {"maxDepth": 9}]),
            ("RandomForestClassifier", RandomForestClassifier(weightCol="weight", seed=SEED, numTrees=24), [{"maxDepth": 6}, {"maxDepth": 9}]),
        ]
        objective = "macro_f1"
    else:
        features.append("release_year")
        frame = frame.withColumn("label", F.col("popularity"))
        candidates = [
            ("LinearRegression", LinearRegression(maxIter=40), [{"regParam": 0.0}, {"regParam": 0.1}]),
            ("RandomForestRegressor", RandomForestRegressor(seed=SEED, numTrees=24), [{"maxDepth": 6}, {"maxDepth": 9}]),
            ("GBTRegressor", GBTRegressor(seed=SEED, maxIter=24), [{"maxDepth": 4}, {"maxDepth": 6}]),
        ]
        objective = "rmse"
    eligible = frame.filter(F.col("label").isNotNull())
    raw_train = eligible.filter(F.col("split") == "train")
    preprocessing = feature_pipeline(features).fit(raw_train)
    prepared = preprocessing.transform(eligible).select("split", "label", "features").cache()
    counts = {row.split: row["count"] for row in prepared.groupBy("split").count().collect()}
    train, validation, test = [prepared.filter(F.col("split") == split).drop("split") for split in SPLITS]
    class_counts = []
    if classification:
        class_counts = [
            {"split": row.split, "emotion": CLASSES[int(row.label)], "count": row["count"]}
            for row in prepared.groupBy("split", "label").count().orderBy("split", "label").collect()
        ]
        train_counts = {row["emotion"]: row["count"] for row in class_counts if row["split"] == "train"}
        if len(train_counts) != len(CLASSES):
            raise ValueError("Train must contain all six emotions.")
        weights = F.create_map(*(item for index, name in enumerate(CLASSES) for item in (
            F.lit(float(index)), F.lit(counts["train"] / (len(CLASSES) * train_counts[name]))
        )))
        train = train.withColumn("weight", F.element_at(weights, F.col("label")))
        baseline = float(CLASSES.index(max(train_counts, key=train_counts.get)))
    else:
        baseline = train.agg(F.avg("label")).first()[0]

    def evaluate(predictions):
        if classification:
            return classification_scores(predictions)
        return regression_scores(predictions), [], []

    def rank(metrics):
        return metrics[objective] if classification else -metrics[objective]

    baseline_valid, _, _ = evaluate(validation.withColumn("prediction", F.lit(baseline)))
    selected = [(("Majority" if classification else "Mean"), {}, 0.0, baseline_valid, None)]
    trials = []
    for name, estimator, configs in candidates:
        best = None
        for config in configs:
            started = perf_counter()
            model = estimator.copy({estimator.getParam(key): value for key, value in config.items()}).fit(train)
            seconds = round(perf_counter() - started, 3)
            metrics, _, _ = evaluate(model.transform(validation))
            trials.append({"model": name, "parameters": config, "fit_seconds": seconds, **metrics})
            print(task, name, config, metrics, f"{seconds:.1f}s", flush=True)
            if best is None or rank(metrics) > rank(best[3]):
                best = (name, config, seconds, metrics, model)
        selected.append(best)

    winner = max(selected[1:], key=lambda row: rank(row[3]))
    results, diagnostics = [], {}
    for name, config, seconds, metrics, model in selected:
        predict = model.transform if model is not None else lambda df: df.withColumn("prediction", F.lit(baseline))
        train_scores, _, _ = evaluate(predict(train))
        test_scores, by_class, confusion = evaluate(predict(test))
        row = {"model": name, "parameters": config, "fit_seconds": seconds}
        for split, scores in (("train", train_scores), ("validation", metrics), ("test", test_scores)):
            row.update({f"{split}_{key}": value for key, value in scores.items()})
        results.append(row)
        if classification:
            diagnostics[name] = {"by_class": by_class, "confusion_matrix": confusion}
        print(task, "test", name, test_scores, flush=True)

    if classification:
        write_csv(output / "classification_class_counts.csv", class_counts)
        write_csv(output / "classification_by_emotion.csv", [
            {"model": name, **row} for name, data in diagnostics.items() for row in data["by_class"]
        ])
        write_csv(output / "classification_confusion.csv", [
            {"model": name, "actual": actual, "predicted": predicted, "count": data["confusion_matrix"][i][j]}
            for name, data in diagnostics.items()
            for i, actual in enumerate(CLASSES)
            for j, predicted in enumerate(CLASSES)
        ])
    write_csv(output / f"{task}_metrics.csv", results)
    write_csv(output / f"{task}_validation_trials.csv", trials)
    PipelineModel(stages=[*preprocessing.stages, winner[4]]).write().overwrite().save(
        str(output / f"{task}_model")
    )
    prepared.unpersist()
    return {"counts": counts, "baseline": baseline, "winner_by_validation": winner[0],
            "features": features + ["musical_key"], "metrics": results}


def write_csv(path, records):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(records[0]))
        writer.writeheader()
        for row in records:
            writer.writerow({key: json.dumps(value) if isinstance(value, dict) else value for key, value in row.items()})


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", type=Path, default=Path("data/processed"))
    parser.add_argument("--output", type=Path, default=Path("reports/spotify_ml"))
    parser.add_argument("--master", default="local[6]")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder.appName("Spotify popularity and emotion")
        .master(args.master)
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        frame, inputs, splits = prepare(spark, args.data)
        print("Inputs:", inputs, "splits:", splits, flush=True)
        features = [name for name, _, _ in AUDIO.values()] + ["duration_seconds", "release_year", "popularity"]
        missing = frame.agg(*(F.count(F.when(F.col(name).isNull(), 1)).alias(name) for name in features)).first().asDict()
        emotions = {str(row.emotion): row["count"] for row in frame.groupBy("emotion").count().collect()}
        report = {"spark_version": spark.version, "seed": SEED, "inputs": inputs, "split_counts": splits,
                  "null_or_out_of_range": missing, "input_emotion_counts": emotions, "emotion_classes": CLASSES}
        for task in ("regression", "classification"):
            report[task] = experiment(frame, args.output, task)
        (args.output / "summary.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
