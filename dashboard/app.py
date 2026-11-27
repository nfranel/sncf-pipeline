import streamlit as st

from db import run_query

st.set_page_config(page_title="Pipeline_SNCF", layout="wide")
st.title("Pipeline données ferroviaires SNCF")

# Query the db and loads the result in a metric
nb_rows = run_query("SELECT count(*) AS n FROM analytics.mart_flux_daily")
st.metric("Numer of rows in mart_flux_daily", int(nb_rows.iloc[0, 0]))

st.subheader("Ingestion cover")
st.dataframe(run_query("SELECT * FROM analytics.mart_ingestion_coverage LIMIT 10"))