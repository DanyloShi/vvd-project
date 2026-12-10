import os
from pathlib import Path

import pandas as pd

# Ensure matplotlib cache is writable in restricted environments.
os.environ.setdefault("MPLCONFIGDIR", "/tmp/matplotlib-cache")
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


BASE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = BASE_DIR.parent
RESULTS_DIR = PROJECT_ROOT / "results" / "khomyshyn"
CHARTS_DIR = RESULTS_DIR / "charts"
CHARTS_DIR.mkdir(parents=True, exist_ok=True)


def load_csv(name: str) -> pd.DataFrame:
    path = RESULTS_DIR / name
    if not path.exists():
        raise FileNotFoundError(f"Missing file: {path}")
    return pd.read_csv(path)


def save_figure(filename: str):
    out_path = CHARTS_DIR / filename
    plt.tight_layout()
    plt.savefig(out_path, dpi=180, bbox_inches="tight")
    plt.close()
    print(f"Saved: {out_path}")


def plot_q1_top_artists():
    df = load_csv("q1_top_artists_hits.csv").sort_values("hits_count", ascending=True)
    plt.figure(figsize=(10, 6))
    plt.barh(df["Artist(s)"], df["hits_count"])
    plt.title("Top Artists by Number of Hit Tracks (Popularity >= 70)")
    plt.xlabel("Hit Tracks Count")
    plt.ylabel("Artist")
    save_figure("q1_top_artists_hits.png")


def plot_q2_running_genres():
    df = load_csv("q2_running_genres_tempo_energy.csv")
    plt.figure(figsize=(10, 7))
    sizes = (df["tracks_count"] / df["tracks_count"].max()) * 1200
    plt.scatter(df["avg_tempo"], df["avg_energy"], s=sizes, alpha=0.7)
    for _, row in df.head(12).iterrows():
        plt.annotate(row["genre_name"], (row["avg_tempo"], row["avg_energy"]), fontsize=8)
    plt.title("Running Genres: Tempo vs Energy")
    plt.xlabel("Average Tempo")
    plt.ylabel("Average Energy")
    save_figure("q2_running_genres_tempo_energy.png")


def plot_q3_top3_per_genre():
    df = load_csv("q3_top3_per_genre.csv")
    top_tracks = df.sort_values("Popularity", ascending=False).head(9).copy()
    top_tracks["label"] = top_tracks["song"] + " (" + top_tracks["genre_name"] + ")"

    plt.figure(figsize=(11, 9))
    plt.pie(
        top_tracks["Popularity"],
        labels=top_tracks["label"],
        autopct="%1.1f%%",
        startangle=140,
        textprops={"fontsize": 9},
    )
    plt.title("Popularity Share of Top Tracks")
    plt.axis("equal")
    save_figure("q3_top3_per_genre_bars.png")


def plot_q4_top_albums():
    df = load_csv("q4_top_albums_avg_popularity.csv").head(15).sort_values("avg_popularity", ascending=True)
    plt.figure(figsize=(10, 7))
    plt.barh(df["Album"], df["avg_popularity"])
    plt.title("Top Albums by Average Popularity")
    plt.xlabel("Average Popularity")
    plt.ylabel("Album")
    save_figure("q4_top_albums_avg_popularity.png")


def plot_q5_top1_by_year():
    df = load_csv("q5_top1_by_year.csv").copy()
    df["release_year"] = pd.to_numeric(df["release_year"], errors="coerce")
    df = df.dropna(subset=["release_year"]).sort_values("release_year")

    plt.figure(figsize=(11, 5))
    plt.plot(df["release_year"], df["Popularity"], marker="o")
    plt.title("Top-1 Track Popularity by Year")
    plt.xlabel("Release Year")
    plt.ylabel("Popularity")
    save_figure("q5_top1_by_year_trend.png")


def plot_q6_similarity():
    df = load_csv("q6_genre_similarity_quality.csv").head(15).copy()
    df = df.sort_values("avg_similarity_score", ascending=False)

    fig, ax1 = plt.subplots(figsize=(13, 7))
    x = range(len(df))

    ax1.bar(x, df["avg_similarity_score"], alpha=0.8)
    ax1.set_title("Recommendation Quality by Genre: Score vs Coverage")
    ax1.set_xlabel("Genre")
    ax1.set_ylabel("Average Similarity Score")
    ax1.set_xticks(list(x))
    ax1.set_xticklabels(df["genre_name"], rotation=35, ha="right")

    ax2 = ax1.twinx()
    ax2.plot(x, df["songs_with_similars"], marker="o", linewidth=2)
    ax2.set_ylabel("Songs with Similar Matches")

    save_figure("q6_genre_similarity_quality.png")


def main():
    plot_q1_top_artists()
    plot_q2_running_genres()
    plot_q3_top3_per_genre()
    plot_q4_top_albums()
    plot_q5_top1_by_year()
    plot_q6_similarity()
    print(f"\nAll charts saved to: {CHARTS_DIR}")


if __name__ == "__main__":
    main()
