import os
from pathlib import Path
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Book Recs Pipeline — Reports & Metrics", layout="wide")


REPORTS_ROOT = Path(os.environ.get("REPORTS_ROOT", "out/reports")).resolve()
EXPORTS_ROOT = Path(os.environ.get("EXPORTS_ROOT", "out/exports")).resolve()

st.title("Book Recs Pipeline — Reports & Metrics")
st.caption(f"Reports root: {REPORTS_ROOT}")

if not REPORTS_ROOT.exists():
    st.error(f"Reports root not found: {REPORTS_ROOT}")
    st.stop()


def list_runs():
    if not REPORTS_ROOT.exists():
        return []
    runs = [p.name for p in REPORTS_ROOT.iterdir() if p.is_dir()]
    runs.sort(reverse=True)
    return runs


def read_csv_safe(path: Path):
    if not path.exists():
        return None
    try:
        return pd.read_csv(path)
    except Exception as e:
        st.warning(f"Failed to read {path}: {e}")
        return None


runs = list_runs()
if not runs:
    st.info("Нет запусков. Запусти пайплайн и проверь out/reports/<run_id>/")
    st.stop()

run_id = st.selectbox("Run", runs, index=0)

run_dir = REPORTS_ROOT / run_id

# ---------- Summary ----------
st.subheader("Dataset summary")
col1, col2 = st.columns(2)

a_summary = run_dir / "Summary" / "dataset_summary_csv" / "dataset_summary.csv"
a_dist = run_dir / "Summary" / "ratings_distribution_csv" / "ratings_distribution.csv"

with col1:
    df = read_csv_safe(a_summary)
    if df is None:
        st.info("Нет dataset_summary.csv")
    else:
        st.dataframe(df, width='stretch')

with col2:
    df = read_csv_safe(a_dist)
    if df is None:
        st.info("Нет ratings_distribution.csv")
    else:
        st.dataframe(df, width='stretch')

# ---------- Reports ----------
st.subheader("Reports")

tab1, tab2, tab3 = st.tabs(["top_books", "top_users", "sample_recommendations"])

b_top_books = run_dir / "Reports" / "top_books_csv" / "top_books.csv"
b_top_users = run_dir / "Reports" / "top_users_csv" / "top_users.csv"
b_sample = run_dir / "Reports" / "sample_recommendations_csv" / "sample_recommendations.csv"

with tab1:
    df = read_csv_safe(b_top_books)
    if df is None:
        st.info("Нет top_books.csv")
    else:
        q = st.text_input("Фильтр по названию книги", "")
        if q.strip():
            df2 = df[df["book_title"].astype(str).str.contains(q, case=False, na=False)]
        else:
            df2 = df
        st.dataframe(df2, width='stretch')

with tab2:
    df = read_csv_safe(b_top_users)
    if df is None:
        st.info("Нет top_users.csv")
    else:
        q = st.text_input("Фильтр по user_id", "")
        if q.strip():
            df2 = df[df["user_id"].astype(str).str.contains(q, case=False, na=False)]
        else:
            df2 = df
        st.dataframe(df2, width='stretch')

with tab3:
    df = read_csv_safe(b_sample)
    if df is None:
        st.info("Нет sample_recommendations.csv")
    else:
        q = st.text_input("Фильтр по user_id (sample)", "")
        if q.strip():
            df2 = df[df["user_id"].astype(str).str.contains(q, case=False, na=False)]
        else:
            df2 = df
        st.dataframe(df2, width='stretch')
