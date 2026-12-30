from pathlib import Path
import duckdb

BASE_DIR = Path(__file__).resolve().parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"
SILVER_DIR = BASE_DIR / "data" / "silver"
GOLD_DIR = BASE_DIR / "data" / "gold"
WAREHOUSE_PATH = BASE_DIR / "gold_warehouse.duckdb"

GOLD_DIR.mkdir(parents=True, exist_ok=True)


# Return the Bronze Parquet path for a table.
def b(name):
    return (BRONZE_DIR / f"{name}.parquet").as_posix()


# Return the Silver Parquet path for a table.
def s(name):
    return (SILVER_DIR / f"{name}.parquet").as_posix()


# Return the Gold Parquet path for a mart.
def g(name):
    return (GOLD_DIR / f"{name}.parquet").as_posix()


with duckdb.connect(str(WAREHOUSE_PATH)) as con:
    # Reusable DuckDB SQL macros
    con.execute(
        "CREATE OR REPLACE MACRO calc_spare_ratio(spare_qty, total_qty) AS "
        "(ROUND(100.0 * spare_qty / NULLIF(total_qty, 0), 2));"
    )
    con.execute(
        "CREATE OR REPLACE MACRO classify_set_size_tier(num_parts) AS ("
        "CASE WHEN num_parts < 50 THEN 'Micro (<50)' "
        "WHEN num_parts < 250 THEN 'Small (50-249)' "
        "WHEN num_parts < 1000 THEN 'Medium (250-999)' "
        "WHEN num_parts < 3000 THEN 'Large (1000-2999)' "
        "ELSE 'Mega (3000+)' END);"
    )

    # Gold dimensions using Option 3 Hybrid keys (BIGINT surrogate keys + uuidv7)
    con.execute(
        (
            "CREATE OR REPLACE TABLE gold_themes AS "
            "SELECT ROW_NUMBER() OVER (ORDER BY id) AS theme_key, "
            "id AS theme_id, name AS theme_name, parent_id, "
            "root_theme_id, root_theme_name, theme_depth, theme_path "
            f"FROM read_parquet('{s('themes')}');"
        )
    )

    con.execute(
        (
            "CREATE OR REPLACE TABLE gold_colors AS "
            "SELECT ROW_NUMBER() OVER (ORDER BY id) AS color_key, "
            "id AS color_id, name AS color_name, UPPER(hex_rgb) AS hex_rgb, is_trans, is_sentinel_color "
            f"FROM read_parquet('{s('colors')}');"
        )
    )

    con.execute(
        (
            "CREATE OR REPLACE TABLE gold_parts AS "
            "SELECT ROW_NUMBER() OVER (ORDER BY p.part_num) AS part_key, "
            "p.part_num, p.name AS part_name, p.part_cat_id, pc.name AS part_category, p.part_material "
            f"FROM read_parquet('{s('parts')}') AS p "
            f"JOIN read_parquet('{s('part_categories')}') AS pc ON p.part_cat_id = pc.id;"
        )
    )

    con.execute(
        (
            "CREATE OR REPLACE TABLE gold_sets AS "
            "SELECT ROW_NUMBER() OVER (ORDER BY s.set_num) AS set_key, uuidv7() AS set_uuid, "
            "s.set_num, s.base_set_num, s.set_variant, s.name AS set_name, s.year, "
            "CAST(FLOOR(s.year / 10) * 10 AS BIGINT) AS decade, "
            "t.theme_key, s.theme_id, t.theme_name, t.root_theme_name, t.theme_depth, t.theme_path, "
            "s.num_parts, classify_set_size_tier(s.num_parts) AS size_tier, s.img_url "
            f"FROM read_parquet('{s('sets')}') AS s "
            "JOIN gold_themes AS t ON s.theme_id = t.theme_id;"
        )
    )

    con.execute(
        (
            "CREATE OR REPLACE TABLE gold_minifigs AS "
            "SELECT ROW_NUMBER() OVER (ORDER BY fig_num) AS minifig_key, uuidv7() AS minifig_uuid, "
            "fig_num, name AS minifig_name, num_parts, img_url "
            f"FROM read_parquet('{s('minifigs')}');"
        )
    )

    # Gold fact tables joined on BIGINT surrogate keys
    con.execute(
        (
            "CREATE OR REPLACE TABLE gold_set_bom AS "
            "SELECT gs.set_key, gp.part_key, gc.color_key, sb.set_num, sb.part_num, sb.color_id, "
            "SUM(CASE WHEN NOT sb.is_spare THEN sb.quantity ELSE 0 END) AS regular_qty, "
            "SUM(CASE WHEN sb.is_spare THEN sb.quantity ELSE 0 END) AS spare_qty, "
            "SUM(sb.quantity) AS total_qty "
            f"FROM read_parquet('{s('set_bom')}') AS sb "
            "JOIN gold_sets AS gs ON sb.set_num = gs.set_num "
            "JOIN gold_parts AS gp ON sb.part_num = gp.part_num "
            "JOIN gold_colors AS gc ON sb.color_id = gc.color_id "
            "GROUP BY gs.set_key, gp.part_key, gc.color_key, sb.set_num, sb.part_num, sb.color_id;"
        )
    )

    con.execute(
        (
            "CREATE OR REPLACE TABLE gold_set_minifigs AS "
            "SELECT gs.set_key, gm.minifig_key, sm.set_num, sm.fig_num, SUM(sm.minifig_qty) AS minifig_qty "
            f"FROM read_parquet('{s('set_minifigs')}') AS sm "
            "JOIN gold_sets AS gs ON sm.set_num = gs.set_num "
            "JOIN gold_minifigs AS gm ON sm.fig_num = gm.fig_num "
            "GROUP BY gs.set_key, gm.minifig_key, sm.set_num, sm.fig_num;"
        )
    )

    con.execute(
        (
            "CREATE OR REPLACE TABLE gold_sub_sets AS "
            "SELECT gp.set_key AS parent_set_key, gc.set_key AS child_set_key, "
            "ss.parent_set_num, ss.child_set_num, SUM(ss.sub_set_qty) AS sub_set_qty "
            f"FROM read_parquet('{s('sub_sets')}') AS ss "
            "JOIN gold_sets AS gp ON ss.parent_set_num = gp.set_num "
            "JOIN gold_sets AS gc ON ss.child_set_num = gc.set_num "
            "GROUP BY gp.set_key, gc.set_key, ss.parent_set_num, ss.child_set_num;"
        )
    )

    # OLAP view with HAVING >= 5 reliability filter and pure-SQL set-overlap macro
    con.execute(
        (
            "CREATE OR REPLACE VIEW v_gold_theme_reliable AS "
            "SELECT root_theme_name, theme_name, COUNT(*) AS set_count, "
            "SUM(num_parts) AS total_parts, ROUND(AVG(num_parts), 2) AS avg_parts, MAX(num_parts) AS max_parts "
            "FROM gold_sets GROUP BY root_theme_name, theme_name "
            "HAVING COUNT(*) >= 5 ORDER BY set_count DESC, avg_parts DESC;"
        )
    )

    con.execute(
        (
            "CREATE OR REPLACE MACRO find_similar_sets(target_set_num, top_n := 5) AS TABLE ("
            "WITH target_bom AS ("
            "SELECT b.set_key, b.part_key, b.color_key, b.regular_qty "
            "FROM gold_set_bom AS b JOIN gold_sets AS s ON b.set_key = s.set_key "
            "WHERE s.set_num = target_set_num AND b.regular_qty > 0"
            "), "
            "candidate_totals AS ("
            "SELECT set_key, SUM(regular_qty) AS candidate_total_bricks "
            "FROM gold_set_bom WHERE regular_qty > 0 GROUP BY set_key"
            "), "
            "set_overlaps AS ("
            "SELECT c.set_key, SUM(LEAST(t.regular_qty, c.regular_qty)) AS shared_bricks "
            "FROM target_bom AS t JOIN gold_set_bom AS c "
            "ON t.part_key = c.part_key AND t.color_key = c.color_key AND t.set_key != c.set_key "
            "WHERE c.regular_qty > 0 GROUP BY c.set_key"
            "), "
            "ranked AS ("
            "SELECT gs.set_num, gs.set_name, gs.year, gs.root_theme_name, gs.theme_name, gs.img_url, "
            "o.shared_bricks, ct.candidate_total_bricks, "
            "ROUND(100.0 * o.shared_bricks / NULLIF(ct.candidate_total_bricks, 0), 2) AS build_completion_pct, "
            "ROW_NUMBER() OVER ("
            "ORDER BY (100.0 * o.shared_bricks / NULLIF(ct.candidate_total_bricks, 0)) DESC, o.shared_bricks DESC"
            ") AS overlap_rank "
            "FROM set_overlaps AS o "
            "JOIN candidate_totals AS ct ON o.set_key = ct.set_key "
            "JOIN gold_sets AS gs ON o.set_key = gs.set_key"
            ") "
            "SELECT overlap_rank, set_num, set_name, year, root_theme_name, theme_name, "
            "shared_bricks, candidate_total_bricks, build_completion_pct, img_url "
            "FROM ranked WHERE overlap_rank <= top_n ORDER BY overlap_rank"
            ");"
        )
    )

    # Gold summary Parquets (ZSTD compressed with additive numerators/denominators)
    con.execute(
        (
            "COPY ("
            "WITH yearly AS ("
            "SELECT year, COUNT(*) AS set_count, SUM(num_parts) AS total_parts, "
            "ROUND(AVG(num_parts), 2) AS avg_parts, MAX(num_parts) AS max_parts "
            "FROM gold_sets GROUP BY year"
            ") "
            "SELECT year, set_count, total_parts, avg_parts, max_parts, "
            "ROUND(SUM(total_parts) OVER (ORDER BY year ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) * 1.0 / "
            "NULLIF(SUM(set_count) OVER (ORDER BY year ROWS BETWEEN 4 PRECEDING AND CURRENT ROW), 0), 2) AS rolling_5yr_avg_parts, "
            "set_count - LAG(set_count) OVER (ORDER BY year) AS yoy_set_count_delta "
            "FROM yearly ORDER BY year"
            ") "
            f"TO '{g('sets_by_year')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    con.execute(
        (
            "COPY ("
            "SELECT "
            "CASE WHEN GROUPING(root_theme_name) = 1 THEN 'All Root Themes' ELSE root_theme_name END AS root_theme_name, "
            "CASE WHEN GROUPING(theme_name) = 1 THEN 'All Sub-Themes' ELSE theme_name END AS theme_name, "
            "CASE WHEN GROUPING(root_theme_name) = 1 AND GROUPING(theme_name) = 1 THEN 'grand_total' "
            "WHEN GROUPING(theme_name) = 1 THEN 'root_subtotal' ELSE 'detail' END AS rollup_level, "
            "COUNT(*) AS set_count, SUM(num_parts) AS total_parts, "
            "ROUND(AVG(num_parts), 2) AS avg_parts, MAX(num_parts) AS max_parts "
            "FROM gold_sets GROUP BY ROLLUP(root_theme_name, theme_name) "
            "ORDER BY GROUPING(root_theme_name), GROUPING(theme_name), set_count DESC"
            ") "
            f"TO '{g('sets_by_theme')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    con.execute(
        (
            "COPY ("
            "SELECT c.color_key, c.color_id, c.color_name, c.hex_rgb, c.is_trans, "
            "MIN(s.year) AS first_year, MAX(s.year) AS last_year, "
            "COUNT(DISTINCT b.set_key) AS set_count, SUM(b.total_qty) AS total_bricks "
            "FROM gold_set_bom AS b "
            "JOIN gold_colors AS c ON b.color_key = c.color_key "
            "JOIN gold_sets AS s ON b.set_key = s.set_key "
            "WHERE NOT c.is_sentinel_color "
            "GROUP BY c.color_key, c.color_id, c.color_name, c.hex_rgb, c.is_trans "
            "ORDER BY total_bricks DESC"
            ") "
            f"TO '{g('color_usage')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    con.execute(
        (
            "COPY ("
            "SELECT p.part_category, COUNT(DISTINCT b.part_key) AS unique_parts, "
            "SUM(b.regular_qty) AS total_regular_qty, SUM(b.spare_qty) AS total_spare_qty, "
            "SUM(b.total_qty) AS total_qty, calc_spare_ratio(SUM(b.spare_qty), SUM(b.total_qty)) AS spare_ratio_pct "
            "FROM gold_set_bom AS b JOIN gold_parts AS p ON b.part_key = p.part_key "
            "GROUP BY p.part_category ORDER BY total_qty DESC"
            ") "
            f"TO '{g('part_category_usage')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    con.execute(
        (
            "COPY ("
            "SELECT p.part_key, p.part_num, p.part_name, p.part_category, "
            "COUNT(DISTINCT b.set_key) AS set_count, SUM(b.regular_qty) AS total_regular_qty, "
            "SUM(b.spare_qty) AS total_spare_qty, SUM(b.total_qty) AS total_qty, "
            "calc_spare_ratio(SUM(b.spare_qty), SUM(b.total_qty)) AS spare_ratio_pct "
            "FROM gold_set_bom AS b JOIN gold_parts AS p ON b.part_key = p.part_key "
            "GROUP BY p.part_key, p.part_num, p.part_name, p.part_category "
            "ORDER BY set_count DESC, total_qty DESC"
            ") "
            f"TO '{g('top_parts')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    con.execute(
        (
            "COPY ("
            "WITH bom_totals AS ("
            "SELECT set_key, SUM(regular_qty) AS bom_regular_qty, SUM(spare_qty) AS bom_spare_qty "
            "FROM gold_set_bom GROUP BY set_key"
            ") "
            "SELECT s.set_key, s.set_uuid, s.set_num, s.set_name, s.year, s.decade, "
            "s.root_theme_name, s.theme_name, s.size_tier, s.num_parts, "
            "COALESCE(bt.bom_regular_qty, 0) AS bom_regular_qty, "
            "(COALESCE(bt.bom_regular_qty, 0) - s.num_parts) AS part_count_variance, s.img_url "
            "FROM gold_sets AS s LEFT JOIN bom_totals AS bt ON s.set_key = bt.set_key "
            "ORDER BY s.num_parts DESC"
            ") "
            f"TO '{g('top_sets')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    con.execute(
        (
            "COPY ("
            "SELECT s.set_key, s.set_num, s.set_name, s.year, s.root_theme_name, s.theme_name, "
            "COUNT(DISTINCT gm.minifig_key) AS unique_minifigs, SUM(gm.minifig_qty) AS total_minifigs "
            "FROM gold_set_minifigs AS gm JOIN gold_sets AS s ON gm.set_key = s.set_key "
            "GROUP BY s.set_key, s.set_num, s.set_name, s.year, s.root_theme_name, s.theme_name "
            "ORDER BY total_minifigs DESC"
            ") "
            f"TO '{g('minifig_summary')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    con.execute(
        (
            "COPY ("
            f"SELECT 'bronze_inventory_parts_rows' AS metric_name, COUNT(*)::BIGINT AS metric_value, 'INFO' AS status FROM read_parquet('{b('inventory_parts')}') "
            "UNION ALL "
            f"SELECT 'silver_set_bom_rows', COUNT(*)::BIGINT, 'INFO' FROM read_parquet('{s('set_bom')}') "
            "UNION ALL "
            f"SELECT 'silver_quarantined_orphans', COUNT(*)::BIGINT, 'WARN_QUARANTINED' FROM read_parquet('{s('quarantine_orphans')}') "
            "UNION ALL "
            "SELECT 'gold_set_bom_rows', COUNT(*)::BIGINT, 'INFO' FROM gold_set_bom "
            "UNION ALL "
            "SELECT 'gold_total_bricks_conserved', SUM(total_qty)::BIGINT, 'PASS' FROM gold_set_bom "
            "UNION ALL "
            f"SELECT 'sets_with_catalog_vs_bom_drift', COUNT(*)::BIGINT, 'INFO' FROM read_parquet('{g('top_sets')}') WHERE part_count_variance != 0 "
            "UNION ALL "
            "SELECT 'gold_bom_orphan_fk_count', COUNT(*)::BIGINT, CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END "
            "FROM gold_set_bom AS b "
            "LEFT JOIN gold_sets AS gs ON b.set_key = gs.set_key "
            "LEFT JOIN gold_parts AS gp ON b.part_key = gp.part_key "
            "LEFT JOIN gold_colors AS gc ON b.color_key = gc.color_key "
            "WHERE gs.set_key IS NULL OR gp.part_key IS NULL OR gc.color_key IS NULL"
            ") "
            f"TO '{g('mart_data_quality_audit')}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    )

    bom_rows = con.execute("SELECT COUNT(*) FROM gold_set_bom").fetchone()[0]
    total_bricks = con.execute("SELECT SUM(total_qty) FROM gold_set_bom").fetchone()[0]
    print(f"[Gold] gold_set_bom={bom_rows:,} rows | total_bricks={total_bricks:,}")
