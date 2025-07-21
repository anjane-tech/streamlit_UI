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
            st.dataframe(st.session_state.source_df, use_container_width=True)

    if st.session_state.target_df is not None:
        with col_b:
            st.subheader("📙 Target Preview")
            st.dataframe(st.session_state.target_df, use_container_width=True)

# ------------------- DIFF SETTINGS -------------------
st.markdown("### ⚙️ Diff Settings")

diff_cols = []
common_columns = []
if st.session_state.source_df is not None and st.session_state.target_df is not None:
    common_columns = list(set(st.session_state.source_df.columns) & set(st.session_state.target_df.columns))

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
        source_df = st.session_state.source_df
        target_df = st.session_state.target_df

        dim_cols = [col for col, typ in diff_cols if typ == "Dimension"]
        metric_cols = [col for col, typ in diff_cols if typ == "Metric"]

        # Rename metric columns before join
        source_renamed = source_df.rename({col: f"{col}_source" for col in metric_cols})
        target_renamed = target_df.rename({col: f"{col}_target" for col in metric_cols})

        # Perform outer join on dimension columns
        joined = source_renamed.join(
            target_renamed,
            on=dim_cols,
            how="outer"
        )

        # Add Source/Target presence flags
        joined = joined.with_columns([
            pl.when(pl.all_horizontal([joined.get_column(f"{col}_source").is_not_null() for col in metric_cols]))
              .then(True).otherwise(False).alias("Source"),
            pl.when(pl.all_horizontal([joined.get_column(f"{col}_target").is_not_null() for col in metric_cols]))
              .then(True).otherwise(False).alias("Target")
        ])

        st.subheader("🔍 Differences")
        st.dataframe(joined, use_container_width=True)

    except Exception as e:
        st.error(f"❌ Diff failed: {e}")
