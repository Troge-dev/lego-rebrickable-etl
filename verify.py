# verify.py - checks for the Silver layer
# Run from the project root (after silver.py):  py verify.py
# Every line runs ONE small query. The comment above it says what to expect.

import duckdb

con = duckdb.connect()


# 1. Row counts: the Bronze number and the Silver number must be the same 
con.sql("SELECT 'themes - bronze (expect 499)' AS check_name, COUNT(*) AS total FROM 'data/bronze/themes.parquet'").show()
con.sql("SELECT 'themes - silver' AS check_name, COUNT(*) AS total FROM 'data/silver/themes.parquet'").show()

con.sql("SELECT 'colors - bronze' AS check_name, COUNT(*) AS total FROM 'data/bronze/colors.parquet'").show()
con.sql("SELECT 'colors - silver' AS check_name, COUNT(*) AS total FROM 'data/silver/colors.parquet'").show()

con.sql("SELECT 'part_categories - bronze' AS check_name, COUNT(*) AS total FROM 'data/bronze/part_categories.parquet'").show()
con.sql("SELECT 'part_categories - silver' AS check_name, COUNT(*) AS total FROM 'data/silver/part_categories.parquet'").show()

con.sql("SELECT 'parts - bronze' AS check_name, COUNT(*) AS total FROM 'data/bronze/parts.parquet'").show()
con.sql("SELECT 'parts - silver' AS check_name, COUNT(*) AS total FROM 'data/silver/parts.parquet'").show()

con.sql("SELECT 'part_relationships - bronze' AS check_name, COUNT(*) AS total FROM 'data/bronze/part_relationships.parquet'").show()
con.sql("SELECT 'part_relationships - silver' AS check_name, COUNT(*) AS total FROM 'data/silver/part_relationships.parquet'").show()

con.sql("SELECT 'elements - bronze' AS check_name, COUNT(*) AS total FROM 'data/bronze/elements.parquet'").show()
con.sql("SELECT 'elements - silver' AS check_name, COUNT(*) AS total FROM 'data/silver/elements.parquet'").show()

con.sql("SELECT 'sets - bronze' AS check_name, COUNT(*) AS total FROM 'data/bronze/sets.parquet'").show()
con.sql("SELECT 'sets - silver' AS check_name, COUNT(*) AS total FROM 'data/silver/sets.parquet'").show()

con.sql("SELECT 'minifigs - bronze' AS check_name, COUNT(*) AS total FROM 'data/bronze/minifigs.parquet'").show()
con.sql("SELECT 'minifigs - silver' AS check_name, COUNT(*) AS total FROM 'data/silver/minifigs.parquet'").show()


# 2. Missing keys: every number below must be 0 
con.sql("SELECT 'themes without id' AS check_name, COUNT(*) AS total FROM 'data/silver/themes.parquet' WHERE id IS NULL").show()
con.sql("SELECT 'colors without hex_rgb' AS check_name, COUNT(*) AS total FROM 'data/silver/colors.parquet' WHERE hex_rgb IS NULL").show()
con.sql("SELECT 'parts without part_num' AS check_name, COUNT(*) AS total FROM 'data/silver/parts.parquet' WHERE part_num IS NULL").show()
con.sql("SELECT 'sets without set_num' AS check_name, COUNT(*) AS total FROM 'data/silver/sets.parquet' WHERE set_num IS NULL").show()
con.sql("SELECT 'minifigs without fig_num' AS check_name, COUNT(*) AS total FROM 'data/silver/minifigs.parquet' WHERE fig_num IS NULL").show()


# 3. Latest inventory version
# Bronze has 48333 inventories (all versions, sets and minifigs).
# Silver keeps only the latest inventory of each set (expect 28890).
con.sql("SELECT 'inventories - bronze (all)' AS check_name, COUNT(*) AS total FROM 'data/bronze/inventories.parquet'").show()
con.sql("SELECT 'set_inventories - silver (latest only)' AS check_name, COUNT(*) AS total FROM 'data/silver/set_inventories.parquet'").show()

# A set must appear only once. This table must be EMPTY (no rows).
con.sql("SELECT set_num, COUNT(*) AS times_found FROM 'data/silver/set_inventories.parquet' GROUP BY set_num HAVING COUNT(*) > 1").show()


# 4. Orphans and the set BOM 
# Orphans are saved, not deleted (expect 6)
con.sql("SELECT 'quarantine_orphans' AS check_name, COUNT(*) AS total FROM 'data/silver/quarantine_orphans.parquet'").show()

# These two numbers must be the same (expect 1363554)
con.sql("SELECT 'set_bom rows' AS check_name, COUNT(*) AS total FROM 'data/silver/set_bom.parquet'").show()
con.sql("SELECT 'silver.parquet rows' AS check_name, COUNT(*) AS total FROM 'silver.parquet'").show()


# 5. Colors 
# Hex codes that are not like #XXXXXX (expect 0)
con.sql("SELECT 'bad hex codes' AS check_name, COUNT(*) AS total FROM 'data/silver/colors.parquet' WHERE hex_rgb NOT LIKE '#______'").show()

# Special colors (expect 2)
con.sql("SELECT 'sentinel colors' AS check_name, COUNT(*) AS total FROM 'data/silver/colors.parquet' WHERE is_sentinel_color").show()

con.close()


# Gold layer checks (run after gold.py)
con = duckdb.connect("gold_warehouse.duckdb")


# 6. Gold table row counts
con.sql("SELECT 'gold_themes (expect 499)' AS check_name, COUNT(*) AS total FROM gold_themes").show()
con.sql("SELECT 'gold_colors (expect 275)' AS check_name, COUNT(*) AS total FROM gold_colors").show()
con.sql("SELECT 'gold_parts (expect 65077)' AS check_name, COUNT(*) AS total FROM gold_parts").show()
con.sql("SELECT 'gold_sets (expect 28891)' AS check_name, COUNT(*) AS total FROM gold_sets").show()
con.sql("SELECT 'gold_minifigs (expect 17421)' AS check_name, COUNT(*) AS total FROM gold_minifigs").show()
con.sql("SELECT 'gold_set_bom (expect 1264025)' AS check_name, COUNT(*) AS total FROM gold_set_bom").show()


# 7. Total brick quantity (Silver and Gold must match, expect 4734101)
con.sql("SELECT 'silver set_bom quantity' AS check_name, SUM(quantity) AS total FROM 'data/silver/set_bom.parquet'").show()
con.sql("SELECT 'gold_set_bom total_qty' AS check_name, SUM(total_qty) AS total FROM gold_set_bom").show()


# 8. Missing UUID checks (expect 0)
con.sql("SELECT 'gold_sets without set_uuid' AS check_name, COUNT(*) AS total FROM gold_sets WHERE set_uuid IS NULL").show()
con.sql("SELECT 'gold_minifigs without minifig_uuid' AS check_name, COUNT(*) AS total FROM gold_minifigs WHERE minifig_uuid IS NULL").show()


# 9. Gold summary Parquet row counts
con.sql("SELECT 'sets_by_year.parquet' AS check_name, COUNT(*) AS total FROM 'data/gold/sets_by_year.parquet'").show()
con.sql("SELECT 'sets_by_theme.parquet' AS check_name, COUNT(*) AS total FROM 'data/gold/sets_by_theme.parquet'").show()
con.sql("SELECT 'color_usage.parquet' AS check_name, COUNT(*) AS total FROM 'data/gold/color_usage.parquet'").show()
con.sql("SELECT 'part_category_usage.parquet' AS check_name, COUNT(*) AS total FROM 'data/gold/part_category_usage.parquet'").show()
con.sql("SELECT 'top_parts.parquet' AS check_name, COUNT(*) AS total FROM 'data/gold/top_parts.parquet'").show()
con.sql("SELECT 'top_sets.parquet' AS check_name, COUNT(*) AS total FROM 'data/gold/top_sets.parquet'").show()
con.sql("SELECT 'minifig_summary.parquet' AS check_name, COUNT(*) AS total FROM 'data/gold/minifig_summary.parquet'").show()


# 10. Sample rows from Gold summary Parquets
con.sql("SELECT * FROM 'data/gold/sets_by_year.parquet' ORDER BY year DESC LIMIT 5").show()
con.sql("SELECT * FROM 'data/gold/sets_by_theme.parquet' LIMIT 5").show()
con.sql("SELECT * FROM 'data/gold/color_usage.parquet' LIMIT 5").show()

con.close()
