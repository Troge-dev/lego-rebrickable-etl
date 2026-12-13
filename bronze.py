"""Bronze ETL layer for the Rebrickable LEGO Global Catalog.

Uses pure DuckDB SQL (zero Pandas) to:
1. Optionally download and extract the 12 raw Rebrickable .csv.gz feeds.
2. Convert each separate CSV into a lossless ZSTD-compressed Bronze Parquet
   under data/bronze/<table>.parquet.
3. Assemble a consolidated whole bronze.parquet at the project root via N:1
   LEFT JOINs from inventory_parts without fan-out or dropped rows.
"""

from __future__ import annotations

import argparse
import gzip
from pathlib import Path
import shutil
import urllib.request

import duckdb


BASE_DIR = Path(__file__).resolve().parent
RAW_DIR = BASE_DIR / "data" / "raw"
BRONZE_DIR = BASE_DIR / "data" / "bronze"
UNIFIED_BRONZE_PARQUET = BASE_DIR / "bronze.parquet"

CDN_BASE_URL = "https://cdn.rebrickable.com/media/downloads"
GZIP_TRACKED_TABLES: frozenset[str] = frozenset({"inventory_parts"})
REBRICKABLE_TABLES: tuple[str, ...] = (
    "themes",
    "colors",
    "part_categories",
    "parts",
    "part_relationships",
    "elements",
    "sets",
    "minifigs",
    "inventories",
    "inventory_parts",
    "inventory_minifigs",
    "inventory_sets",
)


def resolve_raw_source(table: str) -> Path | None:
    """Return local raw .csv or .csv.gz path for a table, preferring .csv if present."""
    for suffix in (".csv", ".csv.gz"):
        candidate = RAW_DIR / f"{table}{suffix}"
        if candidate.exists():
            return candidate
    return None


def download_raw_csvs(force: bool = False) -> None:
    """Download missing (or all, when force=True) Rebrickable CSVs into data/raw/."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    for table in REBRICKABLE_TABLES:
        if resolve_raw_source(table) is not None and not force:
            continue

        csv_path = RAW_DIR / f"{table}.csv"
        gz_path = RAW_DIR / f"{table}.csv.gz"
        url = f"{CDN_BASE_URL}/{table}.csv.gz"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        print(f"[Download] Fetching {url} ...")
        with urllib.request.urlopen(req, timeout=60) as resp, open(gz_path, "wb") as out_f:
            shutil.copyfileobj(resp, out_f)

        with gzip.open(gz_path, "rb") as gz_in, open(csv_path, "wb") as csv_out:
            shutil.copyfileobj(gz_in, csv_out)
        if table not in GZIP_TRACKED_TABLES:
            gz_path.unlink()


def extract_individual_bronze_tables(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """Convert each raw Rebrickable CSV/.csv.gz into its own lossless Bronze Parquet file."""
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}

    for table in REBRICKABLE_TABLES:
        source_path = resolve_raw_source(table)
        if source_path is None:
            raise FileNotFoundError(
                f"Missing raw file for '{table}' in {RAW_DIR}. Run with --download to fetch raw files."
            )

        parquet_path = BRONZE_DIR / f"{table}.parquet"
        con.execute(
            f"""
            COPY (
                SELECT
                    *,
                    CURRENT_TIMESTAMP AS _ingested_at,
                    '{source_path.name}' AS _source_file
                FROM read_csv_auto('{source_path.as_posix()}', header=true)
            )
            TO '{parquet_path.as_posix()}'
            (FORMAT PARQUET, COMPRESSION ZSTD);
            """
        )
        row_count = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{parquet_path.as_posix()}')"
        ).fetchone()[0]
        counts[table] = int(row_count)
        size_mb = parquet_path.stat().st_size / (1024 * 1024)
        print(f"[Bronze] {table:<20} -> {row_count:>10,} rows ({size_mb:6.2f} MB)")

    return counts


def build_unified_bronze_parquet(con: duckdb.DuckDBPyConnection) -> int:
    """Assemble the separate BOM & dimension tables into one whole bronze.parquet."""
    p_inv_parts = (BRONZE_DIR / "inventory_parts.parquet").as_posix()
    p_inventories = (BRONZE_DIR / "inventories.parquet").as_posix()
    p_sets = (BRONZE_DIR / "sets.parquet").as_posix()
    p_themes = (BRONZE_DIR / "themes.parquet").as_posix()
    p_minifigs = (BRONZE_DIR / "minifigs.parquet").as_posix()
    p_parts = (BRONZE_DIR / "parts.parquet").as_posix()
    p_part_cats = (BRONZE_DIR / "part_categories.parquet").as_posix()
    p_colors = (BRONZE_DIR / "colors.parquet").as_posix()

    con.execute(
        f"""
        COPY (
            SELECT
                ip.inventory_id,
                i.version AS inventory_version,
                i.set_num AS inventory_set_num,
                s.name AS set_name,
                s.year AS set_year,
                s.theme_id,
                t.name AS theme_name,
                t.parent_id AS theme_parent_id,
                s.num_parts AS set_num_parts,
                s.img_url AS set_img_url,
                m.fig_num,
                m.name AS minifig_name,
                m.num_parts AS minifig_num_parts,
                m.img_url AS minifig_img_url,
                ip.part_num,
                p.name AS part_name,
                p.part_cat_id,
                pc.name AS part_category_name,
                p.part_material,
                ip.color_id,
                c.name AS color_name,
                c.rgb AS color_rgb,
                c.is_trans AS color_is_trans,
                ip.quantity,
                ip.is_spare,
                ip.img_url AS part_img_url,
                ip._ingested_at
            FROM read_parquet('{p_inv_parts}') AS ip
            LEFT JOIN read_parquet('{p_inventories}') AS i
                ON ip.inventory_id = i.id
            LEFT JOIN read_parquet('{p_sets}') AS s
                ON i.set_num = s.set_num
            LEFT JOIN read_parquet('{p_themes}') AS t
                ON s.theme_id = t.id
            LEFT JOIN read_parquet('{p_minifigs}') AS m
                ON i.set_num = m.fig_num
            LEFT JOIN read_parquet('{p_parts}') AS p
                ON ip.part_num = p.part_num
            LEFT JOIN read_parquet('{p_part_cats}') AS pc
                ON p.part_cat_id = pc.id
            LEFT JOIN read_parquet('{p_colors}') AS c
                ON ip.color_id = c.id
        )
        TO '{UNIFIED_BRONZE_PARQUET.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD);
        """
    )

    base_count = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{p_inv_parts}')"
    ).fetchone()[0]
    unified_count = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{UNIFIED_BRONZE_PARQUET.as_posix()}')"
    ).fetchone()[0]

    if unified_count != base_count:
        raise RuntimeError(
            f"Fan-out or row-loss detected in bronze.parquet: "
            f"expected {base_count:,}, got {unified_count:,}"
        )

    size_mb = UNIFIED_BRONZE_PARQUET.stat().st_size / (1024 * 1024)
    print(
        f"[Bronze Unified] {UNIFIED_BRONZE_PARQUET.name} -> "
        f"{unified_count:,} rows ({size_mb:.2f} MB) [0 fan-out verified]"
    )
    return int(unified_count)


def run_bronze(download: bool = False) -> None:
    """Execute the full Bronze extraction and consolidation workflow."""
    download_raw_csvs(force=download)
    with duckdb.connect() as con:
        extract_individual_bronze_tables(con)
        build_unified_bronze_parquet(con)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Ingest Rebrickable CSVs into DuckDB Bronze Parquet files."
    )
    parser.add_argument(
        "--download",
        action="store_true",
        help="Re-download all 12 raw .csv.gz files from Rebrickable CDN.",
    )
    args = parser.parse_args()
    run_bronze(download=args.download)


if __name__ == "__main__":
    main()
