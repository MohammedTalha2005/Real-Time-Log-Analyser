import streamlit as st
import pandas as pd
import sqlite3
import time
import altair as alt
from datetime import datetime

# Configuration
DB_PATH = 'logs_analytics.db'

# Page settings
st.set_page_config(
    page_title="StreamLog | Real-Time Analytics",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="collapsed"
)

# --- CUSTOM CSS FOR PREMIUM LOOK ---
st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;600;700&display=swap');
    
    html, body, [class*="css"] {
        font-family: 'Inter', sans-serif;
    }

    /* Main background */
    .stApp {
        background: radial-gradient(circle at top right, #1a1a2e, #16213e, #0f3460);
    }

    /* Glassmorphism containers */
    div[data-testid="stMetric"] {
        background: rgba(255, 255, 255, 0.05);
        border: 1px solid rgba(255, 255, 255, 0.1);
        padding: 15px 20px;
        border-radius: 15px;
        backdrop-filter: blur(10px);
        box-shadow: 0 8px 32px 0 rgba(0, 0, 0, 0.37);
        transition: transform 0.3s ease;
    }
    
    div[data-testid="stMetric"]:hover {
        transform: translateY(-5px);
        border: 1px solid rgba(0, 210, 255, 0.5);
    }

    /* Titles and Headers */
    h1, h2, h3 {
        color: #ffffff !important;
        font-weight: 700 !important;
        letter-spacing: -0.5px;
    }

    .main-title {
        font-size: 3rem !important;
        background: -webkit-linear-gradient(#00d2ff, #3a7bd5);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        margin-bottom: 0;
    }

    /* Hide streamlit clutter */
    #MainMenu {visibility: hidden;}
    footer {visibility: hidden;}
    header {visibility: hidden;}

    /* Sidebar/Divider styling */
    hr {
        border-top: 1px solid rgba(255, 255, 255, 0.1);
    }
</style>
""", unsafe_allow_html=True)

def load_data(query):
    try:
        conn = sqlite3.connect(DB_PATH)
        df = pd.read_sql_query(query, conn)
        conn.close()
        return df
    except Exception:
        return pd.DataFrame()

# --- HEADER SECTION ---
st.markdown('<h1 class="main-title">⚡ StreamLog Pro</h1>', unsafe_allow_html=True)
st.markdown("<p style='color: #8892b0; font-size: 1.1rem; margin-top: -10px;'>Real-time log intelligence powered by Apache Kafka & Spark</p>", unsafe_allow_html=True)

# Main placeholder for live updates
placeholder = st.empty()

while True:
    with placeholder.container():
        # Fetch Data
        status_df = load_data("SELECT * FROM status_counts")
        url_df = load_data("SELECT * FROM url_counts ORDER BY count DESC LIMIT 10")


        # --- METRICS SECTION ---
        if not status_df.empty:
            total_req = status_df['count'].sum()
            error_req = status_df[status_df['status_code'].astype(int) >= 400]['count'].sum()
            err_rate = (error_req / total_req * 100) if total_req > 0 else 0
            
            # Using custom columns for spacing
            m1, m2, m3 = st.columns(3)
            m1.metric("Total Requests", f"{total_req:,}", delta="Live Stream")
            m2.metric("Error Count", f"{error_req:,}", delta=f"-{100-err_rate:.1f}% Health", delta_color="inverse")
            m3.metric("Error Rate", f"{err_rate:.1f}%", delta="Critical" if err_rate > 50 else "Stable", delta_color="inverse")
        else:
            st.info("📡 Connecting to Spark pipeline... Please ensure analyzer.py is running.")
            time.sleep(2)
            continue

        st.markdown("<br>", unsafe_allow_html=True)

        # --- CHARTS SECTION ---
        row2_col1, row2_col2 = st.columns([1, 1.2])

        with row2_col1:
            st.markdown("### 📊 Status Distribution")
            status_df['status_code'] = status_df['status_code'].astype(str)
            pie = alt.Chart(status_df).mark_arc(innerRadius=60, stroke="#16213e").encode(
                theta=alt.Theta(field="count", type="quantitative"),
                color=alt.Color(field="status_code", type="nominal", 
                               scale=alt.Scale(scheme='spectral'),
                               legend=alt.Legend(title="Status", orient="right")),
                tooltip=['status_code', 'count']
            ).properties(height=350)
            st.altair_chart(pie, use_container_width=True)

        with row2_col2:
            st.markdown("### 🚀 High-Traffic Endpoints")
            bar = alt.Chart(url_df).mark_bar(
                cornerRadiusTopRight=10,
                cornerRadiusBottomRight=10,
                color='#3a7bd5'
            ).encode(
                x=alt.X('count:Q', title=None),
                y=alt.Y('url:N', sort='-x', title=None),
                color=alt.Color('count:Q', scale=alt.Scale(range=['#3a7bd5', '#00d2ff']), legend=None),
                tooltip=['url', 'count']
            ).properties(height=350)
            st.altair_chart(bar, use_container_width=True)



    time.sleep(0.5)
