# verify.py - Bronze -> Silver section (Silver role)
# Run from the project root after silver.py:  py verify.py
#
# Part 1: the Bronze and Silver row counts must match.
#         Read the count in the footer of each table, e.g. "499 rows (20 shown)".
# Part 2: key columns must not be NULL.
#         Each check must print ONE row containing only false.

import duckdb

con = duckdb.connect()

print("========== PART 1: Row counts, Bronze vs Silver ==========")

print("themes (bronze, then silver)")
con.sql("SELECT id FROM 'data/bronze/themes.parquet'").show()
con.sql("SELECT id FROM 'data/silver/themes.parquet'").show()

print("colors (bronze, then silver)")
con.sql("SELECT id FROM 'data/bronze/colors.parquet'").show()
con.sql("SELECT id FROM 'data/silver/colors.parquet'").show()

print("part_categories (bronze, then silver)")
con.sql("SELECT id FROM 'data/bronze/part_categories.parquet'").show()
con.sql("SELECT id FROM 'data/silver/part_categories.parquet'").show()

print("parts (bronze, then silver)")
con.sql("SELECT part_num FROM 'data/bronze/parts.parquet'").show()
con.sql("SELECT part_num FROM 'data/silver/parts.parquet'").show()

print("part_relationships (bronze, then silver)")
con.sql("SELECT rel_type FROM 'data/bronze/part_relationships.parquet'").show()
con.sql("SELECT rel_type FROM 'data/silver/part_relationships.parquet'").show()

print("elements (bronze, then silver)")
con.sql("SELECT element_id FROM 'data/bronze/elements.parquet'").show()
con.sql("SELECT element_id FROM 'data/silver/elements.parquet'").show()

print("sets (bronze, then silver)")
con.sql("SELECT set_num FROM 'data/bronze/sets.parquet'").show()
con.sql("SELECT set_num FROM 'data/silver/sets.parquet'").show()

print("minifigs (bronze, then silver)")
con.sql("SELECT fig_num FROM 'data/bronze/minifigs.parquet'").show()
con.sql("SELECT fig_num FROM 'data/silver/minifigs.parquet'").show()

print("bronze.parquet vs silver.parquet")
con.sql("SELECT inventory_id FROM 'bronze.parquet'").show()
con.sql("SELECT inventory_id FROM 'silver.parquet'").show()

print("========== PART 2: NULL checks on Silver keys (expect false) ==========")

print("themes.id")
con.sql("SELECT DISTINCT id IS NULL AS id_is_null FROM 'data/silver/themes.parquet'").show()

print("colors.id and colors.hex_rgb")
con.sql("""
    SELECT DISTINCT
        id IS NULL AS id_is_null,
        hex_rgb IS NULL AS hex_rgb_is_null
    FROM 'data/silver/colors.parquet'
""").show()

print("parts.part_num")
con.sql("SELECT DISTINCT part_num IS NULL AS part_num_is_null FROM 'data/silver/parts.parquet'").show()

print("sets.set_num")
con.sql("SELECT DISTINCT set_num IS NULL AS set_num_is_null FROM 'data/silver/sets.parquet'").show()

print("minifigs.fig_num")
con.sql("SELECT DISTINCT fig_num IS NULL AS fig_num_is_null FROM 'data/silver/minifigs.parquet'").show()

con.close()