# 🔗 LEGO Rebrickable Analytics Warehouse

Final project namo ni for **DS313: Advanced Database Management Systems** (BSDS 3A, CITC USTP) — a complete **Medallion ETL pipeline** using **pure raw DuckDB SQL**, **ZSTD Apache Parquet**, and a **Pandas-free Streamlit** dashboard. Zero `pandas` gyud ni tibuok codebase kay gusto namo diretso sa SQL ang tanan transformations para paspas ang queries ug plastar kaayo ang storage.

<br>

## 🔗 Pipeline Flow

1. **Bronze (`bronze.py`):** Ingests all 12 Rebrickable raw files (`11` CSVs + `inventory_parts.csv.gz` aron GitHub-safe gyapon) into lossless ZSTD Parquet tables, then merges them via `N:1` `LEFT JOIN`s into `bronze.parquet` (**1,577,505 rows**, verified 0 join fan-out).
2. **Silver (`silver.py`):** Deduplicates `inventories` first using CTE `ROW_NUMBER()` so old revisions won't cause fan-out, flattens multi-level `themes` via `WITH RECURSIVE`, uppercases `#RRGGBB` hex codes, splits `set_num` via `SPLIT_PART()`, and quarantines the **6 orphan rows** instead of deleting them (`silver.parquet` = **1,363,554 rows**).
3. **Gold (`gold.py`):** Builds `gold_warehouse.duckdb` using **Option 3 Hybrid keys** (`BIGINT` surrogate keys + `uuidv7()`), DuckDB **SQL macros**, a `HAVING >= 5` view, `GROUP BY ROLLUP` + `GROUPING()`, 5-year rolling window functions (`SUM() OVER`, `LAG()`), pure-SQL `find_similar_sets` overlap, and 8 ZSTD Gold marts (**1,264,025** BOM rows / **4,734,101** total bricks conserved).
4. **Verify (`verify.py`):** Runs automated Python `assert`s checking Zero-Pandas compliance, Bronze -> Silver -> Gold row parity, 0 FK orphans across all 3 Gold facts, `ROLLUP` grand-total match (**28,891 sets**), and macro outputs — dili pataka ra og submit kay verified gyud tanan numbers.
5. **Dashboard (`app.py`):** Single-page Streamlit UI querying `gold_warehouse.duckdb` (`read_only=True`) and `data/gold/*.parquet` directly via `.to_arrow_table()` and plain Python dicts.

<br>

## 🔗 Expected Insights

* **Brick Inflation Over Time:** Both annual releases and 5-year rolling average parts per set climb steadily toward modern sets (`1,682` sets in `2026` averaging `260.29` parts/set). Ang `248` pre-announced `2027` sets averaging `0.23` parts/set are excluded by default sa dashboard aron dili mo-drop kalit ang trend line.
* **True Root-Theme Dominance (`WITH RECURSIVE`):** Flattening the 3-level `themes` tree correctly rolls up **733 depth-2 sets** across **34 grandchild themes** under their actual root themes (`ROLLUP` grand total = **28,891 sets**).
* **Catalog vs. BOM Drift:** **9,348 sets (32.4%)** show a variance between printed catalog `num_parts` and actual BOM `regular_qty`, `1` set (`L0002210-1`) has no inventory yet, and `6` orphan BOM lines are isolated cleanly without losing **4,734,101** total bricks.
* **Set Brick Overlap (`find_similar_sets`):** Pure-SQL self-join on `gold_set_bom` lets you pick any LEGO set and immediately see which other sets share the highest percentage of its bricks.

<br>

## 🔗 DS313 ADBMS Topics Covered

* **Columnar Storage & Cloud Economics:** ZSTD Apache Parquet across Bronze, Silver, and Gold.
* **Relational Joins & Subqueries:** `N:1` `LEFT JOIN`s, FK orphan `LEFT JOIN ... WHERE NULL`, `NOT EXISTS` quarantine, `HAVING COUNT(*) >= 5`.
* **Data Cleaning:** `DISTINCT`, `TRIM()`, `UPPER()`, `CONCAT()`, 1-indexed `SPLIT_PART()`, `COALESCE()`, sentinel color flags (`-1`, `9999`).
* **SQL OLAP & Programmability:** `WITH RECURSIVE`, `GROUP BY ROLLUP` + `GROUPING()`, Window Functions (`ROW_NUMBER()`, `SUM() OVER`, `LAG()`), DuckDB SQL Macros, and `mart_data_quality_audit.parquet`.
* **Identifiers:** Option 3 Hybrid (`BIGINT` internal joins + native `uuidv7()` external IDs).

<br>

## 🔗 Contributions

| Member | Role | Contributions |
| :--- | :--- | :--- |
| **Rogelio Q. Mandamian III** | Bronze, Integration, Dashboard & Docs | Built `bronze.py` (12-table ZSTD Parquet ingestion + `inventory_parts.csv.gz` GitHub-safe setup), audited and unified `silver.py`/`gold.py`/`verify.py` against DS313 ADBMS modules, created the Pandas-free LEGO-themed Streamlit dashboard (`app.py`), and wrote the documentation. |
| **Josh T. Ganhinhin** | Silver | Built the Silver layer (`silver.py`): cleaned and standardized tables (`TRIM()`, `DISTINCT`, uppercase `#RRGGBB` hex codes), flattened the `themes` hierarchy with `WITH RECURSIVE`, split `set_num` using `SPLIT_PART()`, kept only the latest inventory per set with `ROW_NUMBER()`, quarantined orphan part rows, and produced `silver.parquet` in ZSTD format. |
| | | |

<br>

## 🔗 How to Run Locally

```powershell
# 1. Install dependencies (zero pandas)
py -m pip install -r requirements.txt

# 2. Run the full Medallion ETL pipeline and verification
py bronze.py
py silver.py
py gold.py
py verify.py

# 3. Launch the Streamlit dashboard
py -m streamlit run app.py
```

*Note: Naka-gitignore ang uncompressed `data/raw/inventory_parts.csv` (128.75 MB kay lapas sa 100 MB GitHub limit) ug `*.duckdb` aron dili mag-bloat ang repo — ma-generate ra dayon ang `gold_warehouse.duckdb` once you run `py gold.py`, and `bronze.py` reads `inventory_parts.csv.gz` automatically.*
