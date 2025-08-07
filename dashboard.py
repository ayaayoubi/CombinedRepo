import streamlit as st
import pandas as pd
import os
import matplotlib.pyplot as plt

CSV_EXPORT_FILE = "semantic_alerts.csv"

# === Page config ===
st.set_page_config(page_title="Semantic Health Alert Dashboard", layout="wide")
st.title("🩺 Semantic Health Risk Alerts")
st.markdown("Real-time analysis of patient risk based on disease similarity to Heart Failure and comorbidities.")

# === Load CSV Safely ===
if os.path.exists(CSV_EXPORT_FILE):
    try:
        df = pd.read_csv(CSV_EXPORT_FILE)
    except Exception as e:
        st.error(f"Failed to load alert data: {e}")
        st.stop()
else:
    st.warning("No alert data available yet.")
    st.stop()

# === Column Fallbacks ===
# NOTE: Match CSV header EXACTLY!
for col in ["Circulatory System Comorbidities", "Reason"]:
    if col not in df.columns:
        df[col] = ""

# === Sidebar Filters ===
with st.sidebar:
    st.header("🔍 Filters")
    patient_filter = st.multiselect("Patient ID", options=df["Patient ID"].unique())
    disease_filter = st.multiselect("Disease", options=df["Disease"].unique())
    comorbidity_filter = st.multiselect(
        "Comorbidities",
        options=df["Circulatory System Comorbidities"].unique()
    )
    reason_filter = st.multiselect("Reason for Alert", options=df["Reason"].unique())

# === Filtered View ===
filtered_df = df.copy()
if patient_filter:
    filtered_df = filtered_df[filtered_df["Patient ID"].isin(patient_filter)]
if disease_filter:
    filtered_df = filtered_df[filtered_df["Disease"].isin(disease_filter)]
if comorbidity_filter:
    filtered_df = filtered_df[filtered_df["Circulatory System Comorbidities"].isin(comorbidity_filter)]
if reason_filter:
    filtered_df = filtered_df[filtered_df["Reason"].isin(reason_filter)]

# === Plot: Number of Alerts by Age and Sex ===
st.subheader("📊 Number of Alerts by Age and Sex")

# Convert 'Age' to numeric safely
filtered_df['Age'] = pd.to_numeric(filtered_df['Age'], errors='coerce')

age_gender_counts = filtered_df.groupby(['Age', 'Sex']).size().reset_index(name='Alert Count')

fig, ax = plt.subplots(figsize=(10, 6))

# Female bars
female_data = age_gender_counts[age_gender_counts['Sex'] == 'Female']
ax.bar(female_data['Age'], female_data['Alert Count'], color='pink', label='Female')

# Male bars
male_data = age_gender_counts[age_gender_counts['Sex'] == 'Male']
ax.bar(male_data['Age'], male_data['Alert Count'], color='blue', label='Male', alpha=0.7)

ax.set_xlabel('Age')
ax.set_ylabel('Number of Alerts')
ax.set_title('Number of Alerts by Age and Sex')
ax.legend()

st.pyplot(fig)

# === Table ===
st.subheader("📋 Alert Log")
st.dataframe(
    filtered_df[
        ["Patient ID", "Heart Rate", "Disease", "Disease Match Status",
         "Age", "Sex", "Circulatory System Comorbidities", "Reason"]
    ],
    use_container_width=True
)

# === Explanation Section ===
st.subheader("🧠 Explanation Viewer")
if not filtered_df.empty:
    selected = st.selectbox("Select a row to view full details:", filtered_df.index)
    row = filtered_df.loc[selected]

    st.markdown(f"**Patient ID**: {row['Patient ID']}")
    st.markdown(f"**Heart Rate**: {row['Heart Rate']} bpm")
    st.markdown(f"**Disease**: {row['Disease']}")
    st.markdown(f"**Disease Match Status**: {row['Disease Match Status']}")
    st.markdown(f"**Reason for Alert**: {row['Reason']}")

    st.markdown("**Comorbidities:**")
    for comorbidity in str(row["Circulatory System Comorbidities"]).split(','):
        st.write("\u27A1", comorbidity.strip())

else:
    st.info("No alerts to display. Waiting for new data.")

# === Export CSV ===
st.sidebar.download_button(
    "⬇ Download CSV",
    data=df.to_csv(index=False).encode('utf-8'),
    file_name="semantic_alerts.csv",
    mime="text/csv"
)
