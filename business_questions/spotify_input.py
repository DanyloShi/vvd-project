import os
from pathlib import Path

from pyspark.sql import functions as F


def processed_directory(project_root):
    configured = os.environ.get("SPOTIFY_PROCESSED_DIR")
    if configured:
        return Path(configured)
    root = project_root / "data" / "processed"
    packages = sorted(root.glob("spotify-v1.1-*/manifest.json"))
    if len(packages) > 1:
        raise ValueError("Multiple Spotify v1.1 packages found; set SPOTIFY_PROCESSED_DIR.")
    return packages[0].parent if packages else root


def read_table(spark, directory, name, *, multiline=False):
    parquet = directory / name
    if parquet.is_dir():
        return spark.read.parquet(str(parquet))
    csv = directory / f"{name}.csv"
    if not csv.is_file():
        raise FileNotFoundError(f"Missing Spotify table {name!r} under {directory}")
    return spark.read.options(header=True, inferSchema=True, multiLine=multiline).csv(str(csv))


def read_release_info(spark, directory):
    frame = read_table(spark, directory, "release_info")
    if "duration_seconds" in frame.columns:
        return frame.withColumn("length_seconds", F.col("duration_seconds"))
    length = F.trim("Length")
    minutes = F.regexp_extract(length, r"^(\d+):[0-5]\d$", 1).try_cast("int")
    seconds = F.regexp_extract(length, r"^\d+:([0-5]\d)$", 1).try_cast("int")
    return frame.withColumns({
        "Release Date": F.col("Release Date").try_cast("date"),
        "length_seconds": minutes * 60 + seconds,
    })
