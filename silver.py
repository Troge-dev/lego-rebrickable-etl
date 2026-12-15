import duckdb
from pathlib import Path

# Project directories
BASE_DIR = Path(__file__).resolve().parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"
SILVER_DIR = BASE_DIR / "data" / "silver"

# Automatically create the Silver directory
SILVER_DIR.mkdir(parents=True, exist_ok=True)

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

# colors
# - CONCAT adds '#' in front of the color code (0033B2 -> #0033B2)
# - is_sentinel_color is TRUE for the two special colors (-1 and 9999)
con.execute("""
    COPY (
        SELECT DISTINCT
            id,
            TRIM(name) AS name,
            CONCAT('#', TRIM(rgb)) AS hex_rgb,
            is_trans,
            id IN (-1, 9999) AS is_sentinel_color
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
# rel_type letters: P = Printed Variant, R = Paired Part, B = Sub-Part,
#                   M = Mold Variant, T = Pattern, A = Alternate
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
            img_url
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
            img_url
        FROM 'data/bronze/minifigs.parquet'
    )
    TO 'data/silver/minifigs.parquet'
    (FORMAT PARQUET);
""")


# LATEST INVENTORY VERSION
# A set can have several inventory versions. We keep only the newest one.

# Step 1: find the newest version number of each set
con.execute("""
    COPY (
        SELECT
            set_num,
            MAX(version) AS latest_version
        FROM 'data/bronze/inventories.parquet'
        WHERE set_num IN (SELECT set_num FROM 'data/bronze/sets.parquet')
        GROUP BY set_num
    )
    TO 'data/silver/latest_versions.parquet'
    (FORMAT PARQUET);
""")

# Step 2: keep only the inventories that have that newest version
con.execute("""
    COPY (
        SELECT
            i.id AS inventory_id,
            i.set_num AS set_num,
            i.version AS version
        FROM 'data/bronze/inventories.parquet' AS i
        JOIN 'data/silver/latest_versions.parquet' AS l
        ON i.set_num = l.set_num AND i.version = l.latest_version
    )
    TO 'data/silver/set_inventories.parquet'
    (FORMAT PARQUET);
""")


# TABLES THAT USE THE LATEST INVENTORIES

# set_bom: the parts of each set (is_spare tells if the part is a spare)
con.execute("""
    COPY (
        SELECT
            si.set_num AS set_num,
            TRIM(ip.part_num) AS part_num,
            ip.color_id AS color_id,
            ip.quantity AS quantity,
            ip.is_spare AS is_spare
        FROM 'data/bronze/inventory_parts.parquet' AS ip
        JOIN 'data/silver/set_inventories.parquet' AS si
        ON ip.inventory_id = si.inventory_id
    )
    TO 'data/silver/set_bom.parquet'
    (FORMAT PARQUET);
""")

# set_minifigs: the minifigs inside each set
con.execute("""
    COPY (
        SELECT
            si.set_num AS set_num,
            TRIM(im.fig_num) AS fig_num,
            im.quantity AS minifig_qty
        FROM 'data/bronze/inventory_minifigs.parquet' AS im
        JOIN 'data/silver/set_inventories.parquet' AS si
        ON im.inventory_id = si.inventory_id
    )
    TO 'data/silver/set_minifigs.parquet'
    (FORMAT PARQUET);
""")

# sub_sets: the sets that are inside another set
con.execute("""
    COPY (
        SELECT
            si.set_num AS parent_set_num,
            TRIM(iss.set_num) AS child_set_num,
            iss.quantity AS sub_set_qty
        FROM 'data/bronze/inventory_sets.parquet' AS iss
        JOIN 'data/silver/set_inventories.parquet' AS si
        ON iss.inventory_id = si.inventory_id
    )
    TO 'data/silver/sub_sets.parquet'
    (FORMAT PARQUET);
""")


# ORPHANS
# Part lines whose inventory does not exist. We keep them here, not delete them.
con.execute("""
    COPY (
        SELECT
            inventory_id,
            part_num,
            color_id,
            quantity,
            is_spare
        FROM 'data/bronze/inventory_parts.parquet'
        WHERE inventory_id NOT IN (SELECT id FROM 'data/bronze/inventories.parquet')
    )
    TO 'data/silver/quarantine_orphans.parquet'
    (FORMAT PARQUET);
""")


# silver.parquet
# Cleaned bronze.parquet, only the latest inventory of each set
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
            set_num_parts,
            set_img_url,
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
            part_img_url
        FROM 'bronze.parquet'
        WHERE inventory_id IN (SELECT inventory_id FROM 'data/silver/set_inventories.parquet')
    )
    TO 'silver.parquet'
    (FORMAT PARQUET);
""")

con.close()
