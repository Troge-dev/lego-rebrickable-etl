import base64
from pathlib import Path
import duckdb
import plotly.graph_objects as go
import streamlit as st

BASE_DIR = Path(__file__).resolve().parent
GOLD_DIR = BASE_DIR / "data" / "gold"
WAREHOUSE_PATH = BASE_DIR / "gold_warehouse.duckdb"
LOGO_PATH = BASE_DIR / "assets" / "lego_logo.png"

st.set_page_config(
    page_title="LEGO Rebrickable Warehouse",
    layout="wide",
    initial_sidebar_state="collapsed",
)


def g(name):
    return (GOLD_DIR / f"{name}.parquet").as_posix()


@st.cache_resource
def get_connection():
    return duckdb.connect(str(WAREHOUSE_PATH), read_only=True)


def query_arrow(sql, params=None):
    con = get_connection()
    return con.execute(sql, params or []).to_arrow_table()


def query_dicts(sql, params=None):
    con = get_connection()
    cur = con.execute(sql, params or [])
    cols = [desc[0] for desc in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def brick_card(label, value, bg, text_color):
    stud = f"<span class='brick-stud' style='background-color:{bg};'></span>"
    return (
        "<div class='brick-wrap'>"
        f"<div class='brick-studs'>{stud}{stud}{stud}{stud}</div>"
        f"<div class='brick-body' style='background-color:{bg};color:{text_color};'>"
        f"<div class='brick-label'>{label}</div>"
        f"<div class='brick-val'>{value}</div>"
        "</div>"
        "</div>"
    )


# Main dashboard page
def main():
    st.markdown(
        (
            "<style>"
            "@import url('https://fonts.googleapis.com/css2?family=Fredoka:wght@600;700&display=swap');"
            "* { box-sizing: border-box; }"
            ".block-container { max-width: 1020px; padding: 40px 48px 56px 48px; }"
            "h1, h2, h3 { font-family: 'Fredoka', sans-serif; }"
            ".lego-bar { display: flex; height: 5px; margin-bottom: 14px; }"
            ".lego-seg { flex: 1; }"
            ".hero-row { display: flex; align-items: center; gap: 16px; margin-bottom: 6px; }"
            ".hero-logo { height: 68px; width: 68px; border-radius: 6px; }"
            ".hero-title { margin: 0; padding: 0; font-size: 44px; font-weight: 700; line-height: 1.1; color: #111827; }"
            ".hero-desc { font-size: 18px; line-height: 1.6; color: #374151; margin-top: 8px; margin-bottom: 20px; }"
            ".brick-wrap { padding-top: 10px; }"
            ".brick-studs { display: flex; justify-content: space-evenly; padding: 0 12px; }"
            ".brick-stud { width: 24px; height: 9px; border-radius: 3px 3px 0 0; border-top: 2px solid rgba(255,255,255,0.35); }"
            ".brick-body { border-radius: 4px; padding: 14px 16px; border-top: 2px solid rgba(255,255,255,0.25); border-bottom: 4px solid rgba(0,0,0,0.20); }"
            ".brick-label { font-size: 13px; font-weight: 600; margin-bottom: 4px; }"
            ".brick-val { font-family: 'Fredoka', sans-serif; font-size: 30px; font-weight: 700; line-height: 1.15; }"
            "[data-testid='collapsedControl'] { display: none; }"
            "</style>"
            "<div class='lego-bar'>"
            "<div class='lego-seg' style='background-color:#D01012;'></div>"
            "<div class='lego-seg' style='background-color:#F2CD37;'></div>"
            "<div class='lego-seg' style='background-color:#0055BF;'></div>"
            "<div class='lego-seg' style='background-color:#237841;'></div>"
            "</div>"
        ),
        unsafe_allow_html=True,
    )
    logo_b64 = base64.b64encode(LOGO_PATH.read_bytes()).decode("ascii")
    st.markdown(
        (
            "<div class='hero-row'>"
            f"<img class='hero-logo' src='data:image/png;base64,{logo_b64}' alt='LEGO'>"
            "<h1 class='hero-title'>LEGO Rebrickable Analytics Warehouse</h1>"
            "</div>"
        ),
        unsafe_allow_html=True,
    )
    st.markdown(
        (
            "<p class='hero-desc'>"
            "This dashboard explores official LEGO set, part, and color data from Rebrickable. "
            "It turns raw data files into a clean database so we can track how LEGO sets have grown over time, "
            "find sets that share the same bricks, and check that our data is accurate."
            "</p>"
        ),
        unsafe_allow_html=True,
    )

    f_col1, f_col2 = st.columns([3, 1])
    with f_col2:
        include_2027 = st.checkbox("Include pre-announced 2027 sets", value=False)
        max_year = 2027 if include_2027 else 2026
    with f_col1:
        year_range = st.slider("Release Year", min_value=1949, max_value=max_year, value=(1949, max_year))

    start_yr, end_yr = year_range

    kpi = query_dicts(
        (
            "SELECT "
            "COUNT(*) AS total_sets, "
            "COALESCE(SUM(num_parts), 0) AS total_catalog_parts, "
            "COUNT(DISTINCT root_theme_name) AS root_themes "
            "FROM gold_sets "
            "WHERE year BETWEEN ? AND ?"
        ),
        [start_yr, end_yr],
    )[0]
    active_colors = query_dicts(
        f"SELECT COUNT(*) AS cnt FROM read_parquet('{g('color_usage')}') WHERE last_year >= 2023"
    )[0]["cnt"]

    c1, c2, c3, c4 = st.columns(4)
    c1.markdown(brick_card("Cataloged Sets", f"{kpi['total_sets']:,}", "#D01012", "#FFFFFF"), unsafe_allow_html=True)
    c2.markdown(brick_card("Catalog Parts", f"{kpi['total_catalog_parts']:,}", "#F2CD37", "#FFFFFF"), unsafe_allow_html=True)
    c3.markdown(brick_card("Root Themes", f"{kpi['root_themes']:,}", "#0055BF", "#FFFFFF"), unsafe_allow_html=True)
    c4.markdown(brick_card("Active Colors (2023+)", f"{active_colors:,}", "#237841", "#FFFFFF"), unsafe_allow_html=True)

    st.divider()
    st.header("1. Overview & Trends")
    yearly = query_dicts(
        (
            f"SELECT year, set_count, avg_parts, rolling_5yr_avg_parts "
            f"FROM read_parquet('{g('sets_by_year')}') "
            f"WHERE year BETWEEN ? AND ? "
            f"ORDER BY year"
        ),
        [start_yr, end_yr],
    )
    years = [r["year"] for r in yearly]
    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            x=years,
            y=[r["set_count"] for r in yearly],
            name="Sets Released",
            marker_color="#0055BF",
            opacity=0.6,
        )
    )
    fig.add_trace(
        go.Scatter(
            x=years,
            y=[r["rolling_5yr_avg_parts"] for r in yearly],
            name="5-Yr Rolling Avg Parts",
            yaxis="y2",
            line={"width": 3, "color": "#D01012"},
        )
    )
    fig.update_layout(
        title="Annual Set Releases vs. 5-Year Rolling Average Parts",
        template="plotly_white",
        yaxis={"title": "Sets Released"},
        yaxis2={"title": "Avg Parts / Set", "overlaying": "y", "side": "right"},
        legend={"orientation": "h", "y": 1.12},
        height=420,
        margin={"l": 20, "r": 20, "t": 60, "b": 20},
    )

    col_chart, col_themes = st.columns([1.6, 1])
    with col_chart:
        st.plotly_chart(fig, use_container_width=True)
    with col_themes:
        st.subheader("Top Root Themes")
        st.dataframe(
            query_arrow(
                (
                    f"SELECT root_theme_name AS theme, set_count AS sets, avg_parts "
                    f"FROM read_parquet('{g('sets_by_theme')}') "
                    f"WHERE rollup_level = 'root_subtotal' "
                    f"ORDER BY set_count DESC "
                    f"LIMIT 12"
                )
            ),
            use_container_width=True,
            hide_index=True,
            height=360,
        )

    st.divider()
    st.header("2. Set Inspector & Overlap")
    search = st.text_input("Search set name or number", value="Millennium Falcon")
    matches = query_dicts(
        (
            "SELECT set_num, set_name, year, root_theme_name, theme_path, num_parts, img_url "
            "FROM gold_sets "
            "WHERE set_name ILIKE ? OR set_num ILIKE ? "
            "ORDER BY num_parts DESC "
            "LIMIT 25"
        ),
        [f"%{search}%", f"%{search}%"],
    )
    if not matches:
        st.info("No matching sets found.")
    else:
        options = {f"{m['set_num']} — {m['set_name']} ({m['year']})": m for m in matches}
        selected_label = st.selectbox("Select a set", list(options.keys()))
        chosen = options[selected_label]

        left, right = st.columns([1, 2])
        with left:
            if chosen["img_url"]:
                st.image(chosen["img_url"], width=260)
            st.write(f"**Theme:** {chosen['theme_path']}")
            st.write(f"**Catalog Parts:** {chosen['num_parts']:,}")

        with right:
            st.subheader("Top 5 Similar Sets (Pure-SQL Overlap)")
            st.dataframe(
                query_arrow(
                    (
                        "SELECT overlap_rank, set_num, set_name, year, shared_bricks, "
                        "candidate_total_bricks, build_completion_pct "
                        "FROM find_similar_sets(?, 5)"
                    ),
                    [chosen["set_num"]],
                ),
                use_container_width=True,
                hide_index=True,
            )

        st.subheader("Set Bill of Materials")
        st.dataframe(
            query_arrow(
                (
                    "SELECT p.part_num, p.part_name, c.color_name, c.hex_rgb, "
                    "b.regular_qty, b.spare_qty, b.total_qty "
                    "FROM gold_set_bom AS b "
                    "JOIN gold_parts AS p ON b.part_key = p.part_key "
                    "JOIN gold_colors AS c ON b.color_key = c.color_key "
                    "JOIN gold_sets AS s ON b.set_key = s.set_key "
                    "WHERE s.set_num = ? "
                    "ORDER BY b.total_qty DESC"
                ),
                [chosen["set_num"]],
            ),
            use_container_width=True,
            hide_index=True,
        )

    st.divider()
    st.header("3. Pipeline & Data Quality Audit")
    st.dataframe(
        query_arrow(f"SELECT metric_name, metric_value, status FROM read_parquet('{g('mart_data_quality_audit')}')"),
        use_container_width=True,
        hide_index=True,
    )


if __name__ == "__main__":
    main()
