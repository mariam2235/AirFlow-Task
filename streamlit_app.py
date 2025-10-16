import streamlit as st
import pandas as pd
import psycopg2

st.title("Flights Dashboard (Demo)")

conn = psycopg2.connect(host="postgres", port=5432, dbname="flights_project", user="admin", password="admin")
df = pd.read_sql("SELECT flight_id, origin, destination, status, departure_time, arrival_time FROM flights LIMIT 200", conn)
conn.close()

st.write("Total flights:", len(df))
st.dataframe(df)
