import duckdb
from pathlib import Path

# Project directories
BASE_DIR = Path(__file__).resolve().parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"
SILVER_DIR = BASE_DIR / "data" / "silver"

# Automatically create the Silver directory
SILVER_DIR.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

con = duckdb.connect()

# themes 
con.execute("""
    COPY (
        SELECT DISTINCT
            id,
            TRIM(name) AS name,
            parent_id
        FROM 'data/bronze/themes.parquet'
    )
    TO 'data/silver/themes.parquet'
    (FORMAT PARQUET);
""")

# colors (rgb -> '#' + rgb)
con.execute("""
    COPY (
        SELECT DISTINCT
            id,
            TRIM(name) AS name,
            CONCAT('#', TRIM(rgb)) AS hex_rgb,
            is_trans,
            num_parts,
            num_sets,
            y1,
            y2
        FROM 'data/bronze/colors.parquet'
    )
    TO 'data/silver/colors.parquet'
    (FORMAT PARQUET);
""")

# part_categories 
con.execute("""
    COPY (
        SELECT DISTINCT
            id,
            TRIM(name) AS name
        FROM 'data/bronze/part_categories.parquet'
    )
    TO 'data/silver/part_categories.parquet'
    (FORMAT PARQUET);
""")

# parts 
con.execute("""
    COPY (
        SELECT DISTINCT
            TRIM(part_num) AS part_num,
            TRIM(name) AS name,
            part_cat_id,
            TRIM(part_material) AS part_material
        FROM 'data/bronze/parts.parquet'
    )
    TO 'data/silver/parts.parquet'
    (FORMAT PARQUET);
""")

# part_relationships 
con.execute("""
    COPY (
        SELECT DISTINCT
            TRIM(rel_type) AS rel_type,
            TRIM(child_part_num) AS child_part_num,
            TRIM(parent_part_num) AS parent_part_num
        FROM 'data/bronze/part_relationships.parquet'
    )
    TO 'data/silver/part_relationships.parquet'
    (FORMAT PARQUET);
""")

# elements 
con.execute("""
    COPY (
        SELECT DISTINCT
            element_id,
            TRIM(part_num) AS part_num,
            color_id,
            design_id
        FROM 'data/bronze/elements.parquet'
    )
    TO 'data/silver/elements.parquet'
    (FORMAT PARQUET);
""")

# sets 
con.execute("""
    COPY (
        SELECT DISTINCT
            TRIM(set_num) AS set_num,
            TRIM(name) AS name,
            year,
            theme_id,
            num_parts,
            TRIM(img_url) AS img_url
        FROM 'data/bronze/sets.parquet'
    )
    TO 'data/silver/sets.parquet'
    (FORMAT PARQUET);
""")

# minifigs 
con.execute("""
    COPY (
        SELECT DISTINCT
            TRIM(fig_num) AS fig_num,
            TRIM(name) AS name,
            num_parts,
            TRIM(img_url) AS img_url
        FROM 'data/bronze/minifigs.parquet'
    )
    TO 'data/silver/minifigs.parquet'
    (FORMAT PARQUET);
""")

# silver.parquet (cleaned bronze.parquet)
con.execute("""
    COPY (
        SELECT DISTINCT
            inventory_id,
            inventory_version,
            TRIM(inventory_set_num) AS inventory_set_num,
            TRIM(set_name) AS set_name,
            set_year,
            theme_id,
            TRIM(theme_name) AS theme_name,
            theme_parent_id,
            set_num_parts,
            TRIM(set_img_url) AS set_img_url,
            TRIM(fig_num) AS fig_num,
            TRIM(minifig_name) AS minifig_name,
            minifig_num_parts,
            TRIM(minifig_img_url) AS minifig_img_url,
            TRIM(part_num) AS part_num,
            TRIM(part_name) AS part_name,
            part_cat_id,
            TRIM(part_category_name) AS part_category_name,
            TRIM(part_material) AS part_material,
            color_id,
            TRIM(color_name) AS color_name,
            CONCAT('#', TRIM(color_rgb)) AS color_hex_rgb,
            color_is_trans,
            quantity,
            is_spare,
            TRIM(part_img_url) AS part_img_url
        FROM 'bronze.parquet'
    )
    TO 'silver.parquet'
    (FORMAT PARQUET);
""")

con.close()