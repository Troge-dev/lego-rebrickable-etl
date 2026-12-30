from pathlib import Path
import duckdb

BASE_DIR = Path(__file__).resolve().parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"
SILVER_DIR = BASE_DIR / "data" / "silver"
BRONZE_PARQUET = BASE_DIR / "bronze.parquet"
SILVER_PARQUET = BASE_DIR / "silver.parquet"

SILVER_DIR.mkdir(parents=True, exist_ok=True)


# Return the Bronze Parquet path for a table.
def b(name):
    return (BRONZE_DIR / f"{name}.parquet").as_posix()


# Return the Silver Parquet path for a table.
def s(name):
    return (SILVER_DIR / f"{name}.parquet").as_posix()


with duckdb.connect() as con:
    # Flatten self-referencing themes hierarchy with WITH RECURSIVE
    con.execute(
        (
            "COPY ("
            "WITH RECURSIVE theme_tree AS ("
            "SELECT "
            "id, "
            "TRIM(name) AS name, "
            "parent_id, "
            "id AS root_theme_id, "
            "TRIM(name) AS root_theme_name, "
            "0 AS theme_depth, "
            "TRIM(name) AS theme_path "
            f"FROM read_parquet('{b('themes')}') "
            "WHERE parent_id IS NULL "
            "UNION ALL "
            "SELECT "
            "t.id, "
            "TRIM(t.name) AS name, "
            "t.parent_id, "
            "tt.root_theme_id, "
            "tt.root_theme_name, "
            "tt.theme_depth + 1 AS theme_depth, "
            "tt.theme_path || ' > ' || TRIM(t.name) AS theme_path "
            f"FROM read_parquet('{b('themes')}') AS t "
            "JOIN theme_tree AS tt ON t.parent_id = tt.id"
            ") "
            "SELECT DISTINCT id, name, parent_id, root_theme_id, root_theme_name, theme_depth, theme_path "
            "FROM theme_tree ORDER BY id"
            ") "
            f"TO '{s('themes')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Clean colors: uppercase #RRGGBB hex codes and flag sentinel IDs (-1, 9999)
    con.execute(
        (
            "COPY ("
            "SELECT DISTINCT "
            "id, "
            "TRIM(name) AS name, "
            "CONCAT('#', UPPER(TRIM(rgb))) AS hex_rgb, "
            "is_trans, "
            "(id IN (-1, 9999)) AS is_sentinel_color "
            f"FROM read_parquet('{b('colors')}') ORDER BY id"
            ") "
            f"TO '{s('colors')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Clean part categories
    con.execute(
        (
            "COPY ("
            f"SELECT DISTINCT id, TRIM(name) AS name FROM read_parquet('{b('part_categories')}') ORDER BY id"
            ") "
            f"TO '{s('part_categories')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Clean parts
    con.execute(
        (
            "COPY ("
            "SELECT DISTINCT TRIM(part_num) AS part_num, TRIM(name) AS name, part_cat_id, TRIM(part_material) AS part_material "
            f"FROM read_parquet('{b('parts')}')"
            ") "
            f"TO '{s('parts')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Clean part relationships
    con.execute(
        (
            "COPY ("
            "SELECT DISTINCT TRIM(rel_type) AS rel_type, TRIM(child_part_num) AS child_part_num, TRIM(parent_part_num) AS parent_part_num "
            f"FROM read_parquet('{b('part_relationships')}')"
            ") "
            f"TO '{s('part_relationships')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Clean elements
    con.execute(
        (
            "COPY ("
            "SELECT DISTINCT element_id, TRIM(part_num) AS part_num, color_id, design_id "
            f"FROM read_parquet('{b('elements')}')"
            ") "
            f"TO '{s('elements')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Clean sets and split set_num into base_set_num + set_variant via 1-indexed SPLIT_PART
    con.execute(
        (
            "COPY ("
            "SELECT DISTINCT "
            "TRIM(set_num) AS set_num, "
            "SPLIT_PART(TRIM(set_num), '-', 1) AS base_set_num, "
            "SPLIT_PART(TRIM(set_num), '-', 2) AS set_variant, "
            "TRIM(name) AS name, "
            "year, "
            "theme_id, "
            "num_parts, "
            "TRIM(img_url) AS img_url "
            f"FROM read_parquet('{b('sets')}')"
            ") "
            f"TO '{s('sets')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Clean minifigs
    con.execute(
        (
            "COPY ("
            "SELECT DISTINCT TRIM(fig_num) AS fig_num, TRIM(name) AS name, num_parts, TRIM(img_url) AS img_url "
            f"FROM read_parquet('{b('minifigs')}')"
            ") "
            f"TO '{s('minifigs')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Deduplicate inventories to latest version per set using CTE ROW_NUMBER()
    con.execute(
        (
            "COPY ("
            "WITH ranked AS ("
            "SELECT id AS inventory_id, TRIM(set_num) AS set_num, version, "
            "ROW_NUMBER() OVER (PARTITION BY TRIM(set_num) ORDER BY version DESC, id DESC) AS rn "
            f"FROM read_parquet('{b('inventories')}') "
            f"WHERE TRIM(set_num) IN (SELECT TRIM(set_num) FROM read_parquet('{b('sets')}'))"
            ") "
            "SELECT inventory_id, set_num, version FROM ranked WHERE rn = 1"
            ") "
            f"TO '{s('set_inventories')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Build clean set BOM using latest set inventories
    con.execute(
        (
            "COPY ("
            "SELECT si.set_num, TRIM(ip.part_num) AS part_num, ip.color_id, ip.quantity, ip.is_spare "
            f"FROM read_parquet('{b('inventory_parts')}') AS ip "
            f"JOIN read_parquet('{s('set_inventories')}') AS si ON ip.inventory_id = si.inventory_id"
            ") "
            f"TO '{s('set_bom')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Build clean set minifig links using latest set inventories
    con.execute(
        (
            "COPY ("
            "SELECT si.set_num, TRIM(im.fig_num) AS fig_num, im.quantity AS minifig_qty "
            f"FROM read_parquet('{b('inventory_minifigs')}') AS im "
            f"JOIN read_parquet('{s('set_inventories')}') AS si ON im.inventory_id = si.inventory_id"
            ") "
            f"TO '{s('set_minifigs')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Build clean sub-set links using latest set inventories
    con.execute(
        (
            "COPY ("
            "SELECT si.set_num AS parent_set_num, TRIM(iss.set_num) AS child_set_num, iss.quantity AS sub_set_qty "
            f"FROM read_parquet('{b('inventory_sets')}') AS iss "
            f"JOIN read_parquet('{s('set_inventories')}') AS si ON iss.inventory_id = si.inventory_id"
            ") "
            f"TO '{s('sub_sets')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Quarantine orphan part lines whose inventory_id does not exist in inventories
    con.execute(
        (
            "COPY ("
            "SELECT ip.inventory_id, TRIM(ip.part_num) AS part_num, ip.color_id, ip.quantity, ip.is_spare "
            f"FROM read_parquet('{b('inventory_parts')}') AS ip "
            f"WHERE NOT EXISTS (SELECT 1 FROM read_parquet('{b('inventories')}') AS i WHERE i.id = ip.inventory_id)"
            ") "
            f"TO '{s('quarantine_orphans')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    # Build unified silver.parquet enriched with recursive root themes
    con.execute(
        (
            "COPY ("
            "SELECT DISTINCT "
            "bz.inventory_id, bz.inventory_version, TRIM(bz.inventory_set_num) AS inventory_set_num, "
            "TRIM(bz.set_name) AS set_name, bz.set_year, bz.theme_id, st.name AS theme_name, "
            "st.root_theme_id, st.root_theme_name, st.theme_depth, st.theme_path, "
            "bz.set_num_parts, TRIM(bz.set_img_url) AS set_img_url, "
            "TRIM(bz.part_num) AS part_num, TRIM(bz.part_name) AS part_name, bz.part_cat_id, "
            "TRIM(bz.part_category_name) AS part_category_name, TRIM(bz.part_material) AS part_material, "
            "bz.color_id, TRIM(bz.color_name) AS color_name, "
            "CONCAT('#', UPPER(TRIM(bz.color_rgb))) AS color_hex_rgb, "
            "bz.color_is_trans, bz.quantity, bz.is_spare, TRIM(bz.part_img_url) AS part_img_url "
            f"FROM read_parquet('{BRONZE_PARQUET.as_posix()}') AS bz "
            f"JOIN read_parquet('{s('set_inventories')}') AS si ON bz.inventory_id = si.inventory_id "
            f"LEFT JOIN read_parquet('{s('themes')}') AS st ON bz.theme_id = st.id"
            ") "
            f"TO '{SILVER_PARQUET.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    bom_rows = con.execute(f"SELECT COUNT(*) FROM read_parquet('{s('set_bom')}')").fetchone()[0]
    silver_rows = con.execute(f"SELECT COUNT(*) FROM read_parquet('{SILVER_PARQUET.as_posix()}')").fetchone()[0]
    orphans = con.execute(f"SELECT COUNT(*) FROM read_parquet('{s('quarantine_orphans')}')").fetchone()[0]
    print(f"[Silver] set_bom={bom_rows:,} | silver.parquet={silver_rows:,} | orphans={orphans}")
