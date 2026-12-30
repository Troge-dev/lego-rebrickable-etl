from pathlib import Path
import duckdb

BASE_DIR = Path(__file__).resolve().parent
RAW_DIR = BASE_DIR / "data" / "raw"
BRONZE_DIR = BASE_DIR / "data" / "bronze"
BRONZE_PARQUET = BASE_DIR / "bronze.parquet"

TABLES = (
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


# Return the local .csv or .csv.gz path for a raw table.
def raw_file(name):
    for ext in (".csv", ".csv.gz"):
        path = RAW_DIR / f"{name}{ext}"
        if path.exists():
            return path.as_posix()
    raise FileNotFoundError(f"Missing raw file for {name} in {RAW_DIR}")


# Return the output Bronze Parquet path for a table.
def b(name):
    return (BRONZE_DIR / f"{name}.parquet").as_posix()


BRONZE_DIR.mkdir(parents=True, exist_ok=True)

with duckdb.connect() as con:
    # Convert each raw CSV or .csv.gz into a lossless ZSTD Bronze Parquet
    for name in TABLES:
        src = raw_file(name)
        con.execute(
            (
                "COPY ("
                f"SELECT *, CURRENT_TIMESTAMP AS _ingested_at, '{name}' AS _source_table "
                f"FROM read_csv_auto('{src}', header=true)"
                ") "
                f"TO '{b(name)}' (FORMAT PARQUET, COMPRESSION ZSTD);"
            )
        )
        rows = con.execute(f"SELECT COUNT(*) FROM read_parquet('{b(name)}')").fetchone()[0]
        print(f"[Bronze] {name:<20} -> {rows:>10,} rows")

    # Join the separate BOM tables into one consolidated bronze.parquet (N:1 LEFT JOINs)
    con.execute(
        (
            "COPY ("
            "SELECT "
            "ip.inventory_id, "
            "i.version AS inventory_version, "
            "i.set_num AS inventory_set_num, "
            "s.name AS set_name, "
            "s.year AS set_year, "
            "s.theme_id, "
            "t.name AS theme_name, "
            "t.parent_id AS theme_parent_id, "
            "s.num_parts AS set_num_parts, "
            "s.img_url AS set_img_url, "
            "m.fig_num, "
            "m.name AS minifig_name, "
            "m.num_parts AS minifig_num_parts, "
            "m.img_url AS minifig_img_url, "
            "ip.part_num, "
            "p.name AS part_name, "
            "p.part_cat_id, "
            "pc.name AS part_category_name, "
            "p.part_material, "
            "ip.color_id, "
            "c.name AS color_name, "
            "c.rgb AS color_rgb, "
            "c.is_trans AS color_is_trans, "
            "ip.quantity, "
            "ip.is_spare, "
            "ip.img_url AS part_img_url, "
            "ip._ingested_at "
            f"FROM read_parquet('{b('inventory_parts')}') AS ip "
            f"LEFT JOIN read_parquet('{b('inventories')}') AS i ON ip.inventory_id = i.id "
            f"LEFT JOIN read_parquet('{b('sets')}') AS s ON i.set_num = s.set_num "
            f"LEFT JOIN read_parquet('{b('themes')}') AS t ON s.theme_id = t.id "
            f"LEFT JOIN read_parquet('{b('minifigs')}') AS m ON i.set_num = m.fig_num "
            f"LEFT JOIN read_parquet('{b('parts')}') AS p ON ip.part_num = p.part_num "
            f"LEFT JOIN read_parquet('{b('part_categories')}') AS pc ON p.part_cat_id = pc.id "
            f"LEFT JOIN read_parquet('{b('colors')}') AS c ON ip.color_id = c.id"
            ") "
            f"TO '{BRONZE_PARQUET.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    base_rows = con.execute(f"SELECT COUNT(*) FROM read_parquet('{b('inventory_parts')}')").fetchone()[0]
    unified_rows = con.execute(f"SELECT COUNT(*) FROM read_parquet('{BRONZE_PARQUET.as_posix()}')").fetchone()[0]
    assert unified_rows == base_rows, f"Fan-out detected: {unified_rows} != {base_rows}"
    print(f"[Bronze Unified] bronze.parquet -> {unified_rows:,} rows (0 fan-out)")
