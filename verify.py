from pathlib import Path
import re
import duckdb

BASE_DIR = Path(__file__).resolve().parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"
SILVER_DIR = BASE_DIR / "data" / "silver"
GOLD_DIR = BASE_DIR / "data" / "gold"
BRONZE_PARQUET = BASE_DIR / "bronze.parquet"
SILVER_PARQUET = BASE_DIR / "silver.parquet"
WAREHOUSE_PATH = BASE_DIR / "gold_warehouse.duckdb"


# Return the Bronze Parquet path for a table.
def b(name):
    return (BRONZE_DIR / f"{name}.parquet").as_posix()


# Return the Silver Parquet path for a table.
def s(name):
    return (SILVER_DIR / f"{name}.parquet").as_posix()


# Return the Gold Parquet path for a mart.
def g(name):
    return (GOLD_DIR / f"{name}.parquet").as_posix()


# Assert exact equality between actual and expected integer counts.
def check_eq(label, actual, expected):
    status = "PASS" if actual == expected else "FAIL"
    print(f"[{status}] {label}: actual={actual:,}, expected={expected:,}")
    assert actual == expected, f"{label} failed: got {actual}, expected {expected}"


# Assert actual value meets a minimum threshold.
def check_ge(label, actual, minimum):
    status = "PASS" if actual >= minimum else "FAIL"
    print(f"[{status}] {label}: actual={actual:,}, minimum={minimum:,}")
    assert actual >= minimum, f"{label} failed: got {actual}, expected >= {minimum}"


# Verify zero pandas imports across all pipeline scripts and requirements.
def check_zero_pandas():
    forbidden = re.compile(r"^\s*(import\s+pandas|from\s+pandas\s+import)\b", re.MULTILINE)
    for fname in ("bronze.py", "silver.py", "gold.py", "verify.py", "app.py", "requirements.txt"):
        fpath = BASE_DIR / fname
        if not fpath.exists():
            continue
        text = fpath.read_text(encoding="utf-8")
        has_pandas = (
            any(line.strip().lower().startswith("pandas") for line in text.splitlines())
            if fname == "requirements.txt"
            else bool(forbidden.search(text))
        )
        assert not has_pandas, f"Forbidden pandas dependency found in {fname}"
    print("[PASS] Zero-Pandas check across all scripts and requirements.txt")


# Run all Bronze, Silver, and Gold verification checks.
def main():
    check_zero_pandas()

    with duckdb.connect() as con:
        for tbl in ("themes", "colors", "part_categories", "parts", "part_relationships", "elements", "sets", "minifigs"):
            b_cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet('{b(tbl)}')").fetchone()[0]
            s_cnt = con.execute(f"SELECT COUNT(*) FROM read_parquet('{s(tbl)}')").fetchone()[0]
            check_eq(f"Bronze == Silver ({tbl})", s_cnt, b_cnt)

        check_eq("Silver themes without root_theme_id", con.execute(f"SELECT COUNT(*) FROM read_parquet('{s('themes')}') WHERE root_theme_id IS NULL").fetchone()[0], 0)
        check_ge("Recursive theme max_depth", con.execute(f"SELECT MAX(theme_depth) FROM read_parquet('{s('themes')}')").fetchone()[0], 2)
        check_eq("Colors failing #RRGGBB regex", con.execute(f"SELECT COUNT(*) FROM read_parquet('{s('colors')}') WHERE NOT regexp_matches(hex_rgb, '^#[0-9A-F]{{6}}$')").fetchone()[0], 0)
        check_eq("Sentinel colors flagged", con.execute(f"SELECT COUNT(*) FROM read_parquet('{s('colors')}') WHERE is_sentinel_color").fetchone()[0], 2)
        check_eq("Duplicate set_num in set_inventories", con.execute(f"SELECT COUNT(*) FROM (SELECT set_num FROM read_parquet('{s('set_inventories')}') GROUP BY set_num HAVING COUNT(*) > 1)").fetchone()[0], 0)
        check_eq("Quarantined orphan inventory_parts", con.execute(f"SELECT COUNT(*) FROM read_parquet('{s('quarantine_orphans')}')").fetchone()[0], 6)
        check_eq("silver.parquet == silver/set_bom.parquet", con.execute(f"SELECT COUNT(*) FROM read_parquet('{SILVER_PARQUET.as_posix()}')").fetchone()[0], con.execute(f"SELECT COUNT(*) FROM read_parquet('{s('set_bom')}')").fetchone()[0])
        check_eq("bronze.parquet == bronze/inventory_parts.parquet", con.execute(f"SELECT COUNT(*) FROM read_parquet('{BRONZE_PARQUET.as_posix()}')").fetchone()[0], con.execute(f"SELECT COUNT(*) FROM read_parquet('{b('inventory_parts')}')").fetchone()[0])

    with duckdb.connect(str(WAREHOUSE_PATH), read_only=True) as con:
        null_keys = con.execute(
            "SELECT "
            "(SELECT COUNT(*) FROM gold_themes WHERE theme_key IS NULL OR root_theme_name IS NULL) + "
            "(SELECT COUNT(*) FROM gold_colors WHERE color_key IS NULL) + "
            "(SELECT COUNT(*) FROM gold_parts WHERE part_key IS NULL) + "
            "(SELECT COUNT(*) FROM gold_sets WHERE set_key IS NULL OR set_uuid IS NULL) + "
            "(SELECT COUNT(*) FROM gold_minifigs WHERE minifig_key IS NULL OR minifig_uuid IS NULL)"
        ).fetchone()[0]
        check_eq("Missing BIGINT surrogate keys or UUIDv7s", null_keys, 0)

        check_eq("Silver quantity == Gold total_qty", con.execute("SELECT SUM(total_qty) FROM gold_set_bom").fetchone()[0], con.execute(f"SELECT SUM(quantity) FROM read_parquet('{s('set_bom')}')").fetchone()[0])
        check_eq("Duplicate PKs in gold_set_bom", con.execute("SELECT COUNT(*) FROM (SELECT set_key, part_key, color_key FROM gold_set_bom GROUP BY 1, 2, 3 HAVING COUNT(*) > 1)").fetchone()[0], 0)
        check_eq("FK orphans in gold_set_bom", con.execute("SELECT COUNT(*) FROM gold_set_bom b LEFT JOIN gold_sets gs ON b.set_key = gs.set_key LEFT JOIN gold_parts gp ON b.part_key = gp.part_key LEFT JOIN gold_colors gc ON b.color_key = gc.color_key WHERE gs.set_key IS NULL OR gp.part_key IS NULL OR gc.color_key IS NULL").fetchone()[0], 0)
        check_eq("FK orphans in gold_set_minifigs", con.execute("SELECT COUNT(*) FROM gold_set_minifigs sm LEFT JOIN gold_sets gs ON sm.set_key = gs.set_key LEFT JOIN gold_minifigs gm ON sm.minifig_key = gm.minifig_key WHERE gs.set_key IS NULL OR gm.minifig_key IS NULL").fetchone()[0], 0)
        check_eq("FK orphans in gold_sub_sets", con.execute("SELECT COUNT(*) FROM gold_sub_sets ss LEFT JOIN gold_sets gp ON ss.parent_set_key = gp.set_key LEFT JOIN gold_sets gc ON ss.child_set_key = gc.set_key WHERE gp.set_key IS NULL OR gc.set_key IS NULL").fetchone()[0], 0)

        total_sets = con.execute("SELECT COUNT(*) FROM gold_sets").fetchone()[0]
        check_eq("ROLLUP grand_total == COUNT(gold_sets)", con.execute(f"SELECT set_count FROM read_parquet('{g('sets_by_theme')}') WHERE rollup_level = 'grand_total'").fetchone()[0], total_sets)
        check_ge("v_gold_theme_reliable HAVING MIN(set_count)", con.execute("SELECT MIN(set_count) FROM v_gold_theme_reliable").fetchone()[0], 5)
        assert float(con.execute("SELECT calc_spare_ratio(5, 100)").fetchone()[0]) == 5.0
        print("[PASS] DuckDB SQL Macro calc_spare_ratio(5, 100) = 5.0")
        check_eq("find_similar_sets('75192-1', 5) rows", con.execute("SELECT COUNT(*) FROM find_similar_sets('75192-1', 5)").fetchone()[0], 5)
        check_eq("mart_data_quality_audit FAIL count", con.execute(f"SELECT COUNT(*) FROM read_parquet('{g('mart_data_quality_audit')}') WHERE status = 'FAIL'").fetchone()[0], 0)

    print("ALL BRONZE -> SILVER -> GOLD VERIFICATION CHECKS PASSED.")


if __name__ == "__main__":
    main()
