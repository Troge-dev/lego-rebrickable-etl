import duckdb
from pathlib import Path

# Project directories
BASE_DIR = Path(__file__).resolve().parent
GOLD_DIR = BASE_DIR / "data" / "gold"

# Automatically create the Gold directory
GOLD_DIR.mkdir(parents=True, exist_ok=True)

# Connect to the permanent Gold DuckDB database
con = duckdb.connect("gold_warehouse.duckdb")


# GOLD TABLES

# gold_themes
con.execute("""
    CREATE OR REPLACE TABLE gold_themes AS
    SELECT
        t.id AS theme_id,
        t.name AS theme_name,
        COALESCE(p.name, t.name) AS parent_theme_name
    FROM 'data/silver/themes.parquet' AS t
    LEFT JOIN 'data/silver/themes.parquet' AS p
        ON t.parent_id = p.id;
""")

# gold_colors
con.execute("""
    CREATE OR REPLACE TABLE gold_colors AS
    SELECT
        id AS color_id,
        name AS color_name,
        UPPER(hex_rgb) AS hex_rgb,
        is_trans,
        is_sentinel_color
    FROM 'data/silver/colors.parquet';
""")

# gold_parts
con.execute("""
    CREATE OR REPLACE TABLE gold_parts AS
    SELECT
        p.part_num,
        p.name AS part_name,
        pc.name AS part_category,
        p.part_material
    FROM 'data/silver/parts.parquet' AS p
    JOIN 'data/silver/part_categories.parquet' AS pc
        ON p.part_cat_id = pc.id;
""")

# gold_sets
con.execute("""
    CREATE OR REPLACE TABLE gold_sets AS
    SELECT
        uuidv7() AS set_uuid,
        s.set_num,
        s.name AS set_name,
        s.year,
        s.theme_id,
        t.theme_name,
        t.parent_theme_name,
        s.num_parts,
        s.img_url
    FROM 'data/silver/sets.parquet' AS s
    JOIN gold_themes AS t
        ON s.theme_id = t.theme_id;
""")

# gold_minifigs
con.execute("""
    CREATE OR REPLACE TABLE gold_minifigs AS
    SELECT
        uuidv7() AS minifig_uuid,
        fig_num,
        name AS minifig_name,
        num_parts,
        img_url
    FROM 'data/silver/minifigs.parquet';
""")

# gold_set_bom
con.execute("""
    CREATE OR REPLACE TABLE gold_set_bom AS
    SELECT
        set_num,
        part_num,
        color_id,
        SUM(CASE WHEN NOT is_spare THEN quantity ELSE 0 END) AS regular_qty,
        SUM(CASE WHEN is_spare THEN quantity ELSE 0 END) AS spare_qty,
        SUM(quantity) AS total_qty
    FROM 'data/silver/set_bom.parquet'
    GROUP BY set_num, part_num, color_id;
""")


# GOLD SUMMARY PARQUETS

# sets_by_year.parquet
con.execute("""
    COPY (
        SELECT
            year,
            COUNT(*) AS set_count,
            SUM(num_parts) AS total_parts,
            ROUND(AVG(num_parts), 2) AS avg_parts,
            MAX(num_parts) AS max_parts
        FROM gold_sets
        GROUP BY year
        ORDER BY year
    )
    TO 'data/gold/sets_by_year.parquet'
    (FORMAT PARQUET);
""")

# sets_by_theme.parquet
con.execute("""
    COPY (
        SELECT
            theme_name,
            parent_theme_name,
            COUNT(*) AS set_count,
            SUM(num_parts) AS total_parts,
            ROUND(AVG(num_parts), 2) AS avg_parts,
            MAX(num_parts) AS max_parts
        FROM gold_sets
        GROUP BY theme_name, parent_theme_name
        ORDER BY set_count DESC
    )
    TO 'data/gold/sets_by_theme.parquet'
    (FORMAT PARQUET);
""")

# color_usage.parquet
con.execute("""
    COPY (
        SELECT
            c.color_id,
            c.color_name,
            c.hex_rgb,
            c.is_trans,
            MIN(s.year) AS first_year,
            MAX(s.year) AS last_year,
            COUNT(DISTINCT b.set_num) AS set_count,
            SUM(b.total_qty) AS total_bricks
        FROM gold_set_bom AS b
        JOIN gold_colors AS c
            ON b.color_id = c.color_id
        JOIN gold_sets AS s
            ON b.set_num = s.set_num
        WHERE NOT c.is_sentinel_color
        GROUP BY c.color_id, c.color_name, c.hex_rgb, c.is_trans
        ORDER BY total_bricks DESC
    )
    TO 'data/gold/color_usage.parquet'
    (FORMAT PARQUET);
""")

# part_category_usage.parquet
con.execute("""
    COPY (
        SELECT
            p.part_category,
            COUNT(DISTINCT b.part_num) AS unique_parts,
            SUM(b.regular_qty) AS total_regular_qty,
            SUM(b.spare_qty) AS total_spare_qty,
            SUM(b.total_qty) AS total_qty
        FROM gold_set_bom AS b
        JOIN gold_parts AS p
            ON b.part_num = p.part_num
        GROUP BY p.part_category
        ORDER BY total_qty DESC
    )
    TO 'data/gold/part_category_usage.parquet'
    (FORMAT PARQUET);
""")

# top_parts.parquet
con.execute("""
    COPY (
        SELECT
            p.part_num,
            p.part_name,
            p.part_category,
            COUNT(DISTINCT b.set_num) AS set_count,
            SUM(b.regular_qty) AS total_regular_qty,
            SUM(b.spare_qty) AS total_spare_qty,
            SUM(b.total_qty) AS total_qty
        FROM gold_set_bom AS b
        JOIN gold_parts AS p
            ON b.part_num = p.part_num
        GROUP BY p.part_num, p.part_name, p.part_category
        ORDER BY set_count DESC, total_qty DESC
    )
    TO 'data/gold/top_parts.parquet'
    (FORMAT PARQUET);
""")

# top_sets.parquet
con.execute("""
    COPY (
        SELECT
            set_uuid,
            set_num,
            set_name,
            year,
            theme_name,
            num_parts,
            img_url
        FROM gold_sets
        ORDER BY num_parts DESC
    )
    TO 'data/gold/top_sets.parquet'
    (FORMAT PARQUET);
""")

# minifig_summary.parquet
con.execute("""
    COPY (
        SELECT
            s.set_num,
            s.set_name,
            s.year,
            s.theme_name,
            COUNT(DISTINCT sm.fig_num) AS unique_minifigs,
            SUM(sm.minifig_qty) AS total_minifigs
        FROM 'data/silver/set_minifigs.parquet' AS sm
        JOIN gold_sets AS s
            ON sm.set_num = s.set_num
        GROUP BY s.set_num, s.set_name, s.year, s.theme_name
        ORDER BY total_minifigs DESC
    )
    TO 'data/gold/minifig_summary.parquet'
    (FORMAT PARQUET);
""")

con.close()
print("Gold layer complete!")
