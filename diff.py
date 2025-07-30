import streamlit as st
from sqlalchemy import create_engine, text
import polars as pl
import duckdb
import io
import json

st.set_page_config(page_title="Data Comparison Tool", layout="wide")
st.title("🔍 Data Comparison Tool - File or DB vs DB")

# Setup DuckDB
if "duckdiffDB" not in st.session_state:
    st.session_state.duckdiffDB = duckdb.connect(database=":memory:")
duckdiffDB = st.session_state.duckdiffDB

# Initialize session state
for key in ["source_df", "target_df"]:
    if key not in st.session_state:
        st.session_state[key] = None

# Layout
left_col, right_col = st.columns(2)

# ------------------- SOURCE -------------------
with left_col:
    st.subheader("🟩 Source")
    source_input_type = st.selectbox("Source Type", ["CSV", "JSON", "Database"], key="source_type")

    if source_input_type == "CSV":
        uploaded_file = st.file_uploader("Upload Source CSV", type=["csv"], key="source_csv")
    elif source_input_type == "JSON":
        uploaded_file = st.file_uploader("Upload Source JSON", type=["json"], key="source_json")
    elif source_input_type == "Database":
        source_db_url = st.text_input("Source DB URL", placeholder="e.g., sqlite:///source.db", key="src_url")

    if source_input_type == "Database" or uploaded_file:
        source_query = st.text_area("Source SQL", "SELECT * FROM uploaded_source_data", key="src_query")

    if st.button("Load Source"):
        if source_input_type in ["CSV", "JSON"] and uploaded_file:
            content = uploaded_file.read()
            uploaded_file.seek(0)
            if source_input_type == "CSV":
                df = pl.read_csv(io.BytesIO(content))
            else:
                records = json.load(io.BytesIO(content))
                if not isinstance(records, list):
                    st.error("Uploaded JSON must be an array of records.")
                    st.stop()
                df = pl.DataFrame(records)

            df = df.rename({col: col.strip().lower() for col in df.columns})
            duckdiffDB.register("uploaded_source_data", df)

            if source_query.strip():
                try:
                    result_df = duckdiffDB.execute(source_query).pl()
                    duckdiffDB.register("source_table", result_df)
                    st.session_state.source_df = result_df
                except Exception as e:
                    st.error(f"❌ Source query error: {e}")

        elif source_input_type == "Database" and source_db_url.strip() and source_query.strip():
            try:
                engine = create_engine(source_db_url)
                with engine.connect() as conn:
                    df = pl.read_database(query=text(source_query), connection=conn)
                df = df.rename({col: col.strip().lower() for col in df.columns})
                duckdiffDB.register("source_table", df)
                st.session_state.source_df = df
            except Exception as e:
                st.error(f"❌ Source DB error: {e}")

# ------------------- TARGET -------------------
with right_col:
    st.subheader("🗭 Target")
    target_input_type = st.selectbox("Target Type", ["CSV", "JSON", "Database"], key="target_type")

    if target_input_type == "CSV":
        uploaded_target_file = st.file_uploader("Upload Target CSV", type=["csv"], key="target_csv")
    elif target_input_type == "JSON":
        uploaded_target_file = st.file_uploader("Upload Target JSON", type=["json"], key="target_json")
    elif target_input_type == "Database":
        target_db_url = st.text_input("Target DB URL", placeholder="e.g., sqlite:///target.db", key="tgt_url")

    if target_input_type == "Database" or uploaded_target_file:
        target_query = st.text_area("Target SQL", "SELECT * FROM uploaded_target_data", key="tgt_query")

    if st.button("Load Target"):
        if target_input_type in ["CSV", "JSON"] and uploaded_target_file:
            content = uploaded_target_file.read()
            uploaded_target_file.seek(0)
            if target_input_type == "CSV":
                df = pl.read_csv(io.BytesIO(content))
            else:
                records = json.load(io.BytesIO(content))
                if not isinstance(records, list):
                    st.error("Uploaded JSON must be an array of records.")
                    st.stop()
                df = pl.DataFrame(records)

            df = df.rename({col: col.strip().lower() for col in df.columns})
            duckdiffDB.register("uploaded_target_data", df)

            if target_query.strip():
                try:
                    result_df = duckdiffDB.execute(target_query).pl()
                    duckdiffDB.register("target_table", result_df)
                    st.session_state.target_df = result_df
                except Exception as e:
                    st.error(f"❌ Target query error: {e}")

        elif target_input_type == "Database" and target_db_url.strip() and target_query.strip():
            try:
                engine = create_engine(target_db_url)
                with engine.connect() as conn:
                    df = pl.read_database(query=text(target_query), connection=conn)
                df = df.rename({col: col.strip().lower() for col in df.columns})
                duckdiffDB.register("target_table", df)
                st.session_state.target_df = df
            except Exception as e:
                st.error(f"❌ Target DB error: {e}")

# ------------------- PREVIEW -------------------
with st.container():
    col_a, col_b = st.columns(2)
    if st.session_state.source_df is not None:
        with col_a:
            st.subheader("📘 Source Preview")
            preview_df = st.session_state.source_df.head(10).with_row_index("Index", offset=1)
            # Move 'Index' to the front
            cols = ["Index"] + [col for col in preview_df.columns if col != "Index"]
            preview_df = preview_df.select(cols)
            st.dataframe(preview_df, use_container_width=True, hide_index=True)

    if st.session_state.target_df is not None:
        with col_b:
            st.subheader("📙 Target Preview")
            preview_df = st.session_state.target_df.head(10).with_row_index("Index", offset=1)
            cols = ["Index"] + [col for col in preview_df.columns if col != "Index"]
            preview_df = preview_df.select(cols)
            st.dataframe(preview_df, use_container_width=True, hide_index=True)

# ------------------- DIFF SETTINGS -------------------
st.markdown("### ⚙️ Diff Settings")

diff_cols = []
common_columns = []
# Only fetch columns if both tables exist in DuckDB
duck_tables = duckdiffDB.execute("SHOW TABLES").fetchdf()['name'].tolist()
if "source_table" in duck_tables and "target_table" in duck_tables:
    source_cols = duckdiffDB.execute("PRAGMA table_info('source_table')").fetchdf()['name'].tolist()
    target_cols = duckdiffDB.execute("PRAGMA table_info('target_table')").fetchdf()['name'].tolist()
    common_columns = [col for col in source_cols if col in target_cols]

# UI for matching columns and types (always runs if common_columns found)
if common_columns:
    col1, col2 = st.columns([2, 2])
    col1.markdown("**Matching Columns**")
    col2.markdown("**Type (Dimension/Metric)**")

    for i, col in enumerate(common_columns):
        c1, c2 = st.columns([2, 2])
        match_col = c1.text_input("", value=col, key=f"match_col_{i}")
        col_type = c2.selectbox("", options=["Dimension", "Metric"], index=0, key=f"col_type_{i}")
        diff_cols.append((match_col.strip(), col_type))

if st.button("Run Diff"):
    if not diff_cols:
        st.warning("⚠️ No matching columns selected.")
        st.stop()

    try:
        dim_cols = [col for col, typ in diff_cols if typ == "Dimension"]
        metric_cols = [col for col, typ in diff_cols if typ == "Metric"]

        if not dim_cols:
            st.warning("⚠️ Please select at least one dimension column.")
            st.stop()

        # Build SQL SELECT fields
        select_dim_cols = ",\n    ".join([f"COALESCE(SRC.{col}, TGT.{col}) AS {col}" for col in dim_cols])

        if metric_cols:
            select_metric_cols = ",\n    ".join([
                f"SRC.{col} AS {col}_SRC,\n    TGT.{col} AS {col}_TGT" for col in metric_cols
            ])
        else:
            select_metric_cols = ""

        source_null_check = " AND ".join([f"SRC.{col} IS NULL" for col in dim_cols])
        target_null_check = " AND ".join([f"TGT.{col} IS NULL" for col in dim_cols])

        select_flags = (
            f"CASE WHEN ({source_null_check}) THEN 'False' ELSE 'True' END AS SOURCE,\n    "
            f"CASE WHEN ({target_null_check}) THEN 'False' ELSE 'True' END AS TARGET"
        )
        join_condition = " AND ".join([f"SRC.{col} = TGT.{col}" for col in dim_cols])
        order_by = ", ".join(dim_cols)

        if metric_cols:
            where_condition = (
                f"({source_null_check}) OR\n        ({target_null_check}) OR\n        " +
                " OR\n        ".join([f"SRC.{col} <> TGT.{col}" for col in metric_cols])
            )
        else:
            where_condition = f"({source_null_check}) OR ({target_null_check})"

        # Compose select fields to avoid trailing comma
        select_fields = select_dim_cols
        if select_metric_cols:
            select_fields += ",\n    " + select_metric_cols
        select_fields += ",\n    " + select_flags

        sql = f"""
        SELECT
            {select_fields}
        FROM source_table SRC
        FULL OUTER JOIN target_table TGT
          ON {join_condition}
        WHERE
            {where_condition}
        ORDER BY {order_by}
        """

        diff_df = duckdiffDB.execute(sql).pl()

        #1. Add index starting from 1
        diff_df = diff_df.with_row_index("Index", offset=1)
        #Move 'Index' to the front
        cols = ["Index"] + [col for col in diff_df.columns if col != "Index"]
        diff_df = diff_df.select(cols)

        # If no differences, display a message and skip table display
        if diff_df.is_empty():
            st.success("No differences found between source and target!")
        else:
            #2. Convert flags to booleans and rename for checkboxes
            diff_df = diff_df.with_columns([
                pl.col("SOURCE").map_elements(
                    lambda x: True if x in [True, 'True', 1] else False,
                    return_dtype=pl.Boolean,
                    skip_nulls=False
                ).alias("Source"),
                pl.col("TARGET").map_elements(
                    lambda x: True if x in [True, 'True', 1] else False,
                    return_dtype=pl.Boolean,
                    skip_nulls=False
                ).alias("Target"),
            ]).drop(["SOURCE", "TARGET"])

            st.subheader("🔍 Differences")
            st.dataframe(diff_df, use_container_width=True, hide_index=True)

    except Exception as e:
        st.error(f"❌ Diff failed: {e}")