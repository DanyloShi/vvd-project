import os
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from spotify_input import processed_directory, read_release_info, read_table


BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent
PROCESSED_DIR = processed_directory(PROJECT_ROOT)

OUTPUT_DIR = Path(os.environ.get("SPOTIFY_QUERY_OUTPUT", PROJECT_ROOT / "results" / "khomyshyn"))
PLANS_DIR = OUTPUT_DIR / "plans"


def save_single_csv(df, output_file):
    target = Path(output_file)
    with TemporaryDirectory(prefix=".export-", dir=target.parent) as directory:
        csv_dir = Path(directory) / "csv"
        df.coalesce(1).write.option("header", True).csv(str(csv_dir))
        part_file, = csv_dir.glob("part-*.csv")
        part_file.replace(target)


def normalize_bom_column(df):
    for column_name in df.columns:
        if column_name.startswith("\ufeff"):
            cleaned = column_name.lstrip("\ufeff")
            df = df.withColumnRenamed(column_name, cleaned)
    return df


def save_question_result(name, description, df):
    print(f"\n{name}: {description}")
    print(f"{name} execution plan (explain):")
    df.explain(mode="formatted")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    PLANS_DIR.mkdir(parents=True, exist_ok=True)
    plan_text = df._jdf.queryExecution().toString()
    (PLANS_DIR / f"{name}_plan.txt").write_text(plan_text, encoding="utf-8")
    save_single_csv(df, str(OUTPUT_DIR / f"{name}.csv"))


spark = (
    SparkSession.builder
    .appName("SpotifyTransformationStage")
    .config("spark.driver.memory", "4g")
    .config("spark.executor.memory", "4g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
PLANS_DIR.mkdir(parents=True, exist_ok=True)


songs_df = normalize_bom_column(read_table(spark, PROCESSED_DIR, "songs", multiline=True))
genres_df = read_table(spark, PROCESSED_DIR, "genres")
song_genres_map_df = read_table(spark, PROCESSED_DIR, "song_genres")
activity_df = read_table(spark, PROCESSED_DIR, "activity")
audio_df = read_table(spark, PROCESSED_DIR, "audio_features")
release_df = read_release_info(spark, PROCESSED_DIR)
similar_df = read_table(spark, PROCESSED_DIR, "similar_songs", multiline=True)

song_genres_df = (
    song_genres_map_df
    .join(genres_df, on="genre_id", how="inner")
    .select("song_id", F.trim(F.lower(F.col("genre_name"))).alias("genre_name"))
    .filter(F.col("genre_name").isNotNull())
    .filter(F.col("genre_name") != "")
    .dropDuplicates()
)

song_genres_text_df = (
    song_genres_df
    .groupBy("song_id")
    .agg(F.concat_ws(", ", F.sort_array(F.collect_set("genre_name"))).alias("Genre"))
)

similar_rank1_df = (
    similar_df
    .filter(F.col("similar_rank") == 1)
    .select("song_id", F.col("similar_artist").alias("Similar Artist 1"))
)

curated_df = (
    songs_df
    .join(release_df.select("song_id", "Release Date", "length_seconds", "Popularity"), on="song_id", how="left")
    .join(audio_df, on="song_id", how="left")
    .join(activity_df, on="song_id", how="left")
    .join(song_genres_text_df, on="song_id", how="left")
    .join(similar_rank1_df, on="song_id", how="left")
)

q1 = (
    curated_df
    .filter(F.col("Popularity") >= 70)
    .groupBy("Artist(s)")
    .agg(
        F.count("*").alias("hits_count"),
        F.round(F.avg("Popularity"), 2).alias("avg_popularity"),
        F.max("Popularity").alias("max_popularity"),
    )
    .orderBy(F.desc("hits_count"), F.desc("avg_popularity"), F.asc("Artist(s)"))
    .limit(10)
)
save_question_result(
    "q1_top_artists_hits",
    "Які 10 виконавців мають найбільше треків з популярністю >= 70.",
    q1,
)

q2 = (
    song_genres_df
    .join(
        curated_df.select("song_id", "Tempo", "Energy", "Good for Running"),
        on="song_id",
        how="inner",
    )
    .filter(F.col("Good for Running") == 1)
    .groupBy("genre_name")
    .agg(
        F.countDistinct("song_id").alias("tracks_count"),
        F.round(F.avg("Tempo"), 2).alias("avg_tempo"),
        F.round(F.avg("Energy"), 2).alias("avg_energy"),
    )
    .filter(F.col("tracks_count") >= 50)
    .orderBy(F.desc("avg_tempo"), F.desc("avg_energy"), F.asc("genre_name"))
    .limit(20)
)
save_question_result(
    "q2_running_genres_tempo_energy",
    "Які жанри для бігу мають найвищі середні Tempo та Energy.",
    q2,
)

genre_rank_window = Window.partitionBy("genre_name").orderBy(
    F.desc("Popularity"), F.desc("Danceability"), F.asc("song_id")
)
q3 = (
    song_genres_df
    .join(
        curated_df.select("song_id", "Artist(s)", "song", "Popularity", "Danceability"),
        on="song_id",
        how="inner",
    )
    .filter(F.col("Popularity").isNotNull())
    .withColumn("genre_rank", F.row_number().over(genre_rank_window))
    .filter(F.col("genre_rank") <= 3)
    .select("genre_name", "genre_rank", "Artist(s)", "song", "Popularity", "Danceability")
    .orderBy("genre_name", "genre_rank")
)
save_question_result(
    "q3_top3_per_genre",
    "Топ-3 треки в кожному жанрі за популярністю (window row_number).",
    q3,
)

q4 = (
    curated_df
    .filter(F.col("Album").isNotNull())
    .filter(F.trim(F.col("Album")) != "")
    .filter(F.col("Popularity").isNotNull())
    .groupBy("Artist(s)", "Album")
    .agg(
        F.count("*").alias("tracks_count"),
        F.round(F.avg("Popularity"), 2).alias("avg_popularity"),
        F.max("Popularity").alias("max_popularity"),
    )
    .filter(F.col("tracks_count") >= 5)
    .orderBy(F.desc("avg_popularity"), F.desc("tracks_count"), F.asc("Artist(s)"), F.asc("Album"))
    .limit(20)
)
save_question_result(
    "q4_top_albums_avg_popularity",
    "Які альбоми виконавців мають найвищу середню популярність (мінімум 5 оцінених треків).",
    q4,
)

year_rank_window = Window.partitionBy("release_year").orderBy(
    F.desc("Popularity"), F.asc("song"), F.asc("song_id")
)
q5 = (
    release_df
    .join(songs_df.select("song_id", "Artist(s)", "song"), on="song_id", how="inner")
    .filter(F.col("Release Date").isNotNull() & F.col("Popularity").isNotNull())
    .withColumn("release_year", F.year(F.col("Release Date")))
    .withColumn("year_rank", F.row_number().over(year_rank_window))
    .filter(F.col("year_rank") <= 1)
    .select("release_year", "year_rank", "Artist(s)", "song", "Popularity", "length_seconds")
    .orderBy("release_year", "year_rank")
)
save_question_result(
    "q5_top1_by_year",
    "Топ-1 трек за популярністю в кожному році (window row_number).",
    q5,
)

similar_long_df = (
    similar_df
    .select("song_id", "similarity_score")
    .filter(F.col("similarity_score").isNotNull())
)
q6 = (
    similar_long_df
    .join(song_genres_df, on="song_id", how="inner")
    .groupBy("genre_name")
    .agg(
        F.countDistinct("song_id").alias("songs_with_similars"),
        F.round(F.avg("similarity_score"), 4).alias("avg_similarity_score"),
    )
    .filter(F.col("songs_with_similars") >= 300)
    .orderBy(F.desc("avg_similarity_score"), F.desc("songs_with_similars"), F.asc("genre_name"))
)
save_question_result(
    "q6_genre_similarity_quality",
    "У яких жанрах рекомендації мають найвищий середній similarity score.",
    q6,
)

print("\nTransformation stage completed.")
print(f"CSV results saved to: {OUTPUT_DIR}")
print(f"Execution plans saved to: {PLANS_DIR}")

spark.stop()
