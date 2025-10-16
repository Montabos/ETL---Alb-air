# dashboard.py
# Streamlit live map for AirTrack (reads Snowflake PROD.V_FLIGHT_LIVE)
# Run: streamlit run dashboard.py

import os
import time
from datetime import datetime, timezone
import pandas as pd
import pydeck as pdk
import streamlit as st
from dotenv import load_dotenv
import snowflake.connector
from streamlit_autorefresh import st_autorefresh

# -------------------------
# Config UI
# -------------------------
st.set_page_config(page_title="Alb'Air – Live Flights", page_icon="✈️", layout="wide")
st.title("✈️ Alb'Air — Live Flights Map")

# -------------------------
# Load env (supports .env)
# -------------------------
load_dotenv()

SF_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT", "")
SF_USER = os.getenv("SNOWFLAKE_USER", "")
SF_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD", "")
SF_ROLE = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SF_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "ALBAIR")
SF_SCHEMA_PROD = os.getenv("SNOWFLAKE_SCHEMA_PROD", "PROD")

# -------------------------
# Sidebar controls
# -------------------------
with st.sidebar:
    st.header("⚙️ Settings")
    refresh_sec = st.slider("Auto-refresh (seconds)", 2, 30, 2, step=1)
    paused = st.toggle("Pause auto-refresh", value=False)
    st.caption("💡 Refresh toutes les 2s - synchronisé avec les événements Kafka")
    st.divider()
    
    # Bouton de réinitialisation
    st.subheader("🔄 Simulation Control")
    if st.button("🔁 Reset & Regenerate Flights", type="primary", use_container_width=True):
        with st.spinner("Regenerating flight data..."):
            try:
                import data_gen
                data_gen.main()
                st.success("✅ Flight data regenerated! New simulation started.")
                st.info("💡 Wait a few seconds for the producer to pick up the new data.")
                time.sleep(2)
                st.rerun()
            except Exception as e:
                st.error(f"❌ Error: {e}")
    
    st.caption("⚠️ This will reset all flights and restart the simulation from scratch.")
    
    st.divider()
    st.subheader("🗄️ Snowflake")
    st.text_input("Account", SF_ACCOUNT, key="acc", disabled=True)
    st.text_input("Database", SF_DATABASE, key="db", disabled=True)
    st.text_input("Schema (PROD)", SF_SCHEMA_PROD, key="sch", disabled=True)
    
# System stats will be added to sidebar after data load
sidebar_stats_placeholder = st.sidebar.container()

# -------------------------
# Snowflake connection
# -------------------------
@st.cache_resource(show_spinner=False)
def sf_connect():
    if not (SF_ACCOUNT and SF_USER and SF_PASSWORD):
        st.error("❌ Missing Snowflake credentials. Set SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD in your environment or .env.")
        st.stop()
    return snowflake.connector.connect(
        account=SF_ACCOUNT,
        user=SF_USER,
        password=SF_PASSWORD,
        role=SF_ROLE,
        warehouse=SF_WAREHOUSE,
        database=SF_DATABASE,
        schema=SF_SCHEMA_PROD,
    )

def query_live(conn) -> pd.DataFrame:
    """Récupère tous les vols actifs ET les vols arrivés récemment depuis les tables PROD"""
    sql = f"""
    SELECT
      flight_id, origin, destination, std, sta,
      current_phase, lat, lon, eta, delay_min, route, is_delayed, phase_color
    FROM {SF_SCHEMA_PROD}.PROD_FLIGHTS
    WHERE current_phase IS NOT NULL
    ORDER BY last_updated DESC
    """
    with conn.cursor() as cs:
        cs.execute(sql)
        rows = cs.fetchall()
        cols = [c[0] for c in cs.description]
    df = pd.DataFrame(rows, columns=cols)
    
    # Rename columns to lowercase first
    df.rename(columns=str.lower, inplace=True)
    
    # Then enforce numeric dtype for map
    if not df.empty:
        df["lat"] = pd.to_numeric(df["lat"], errors="coerce")
        df["lon"] = pd.to_numeric(df["lon"], errors="coerce")
        df["delay_min"] = (pd.to_datetime(df["eta"]) - pd.to_datetime(df["sta"])).dt.total_seconds() / 60.0
    return df

def query_system_stats(conn) -> dict:
    """Query system-wide statistics"""
    stats = {}
    with conn.cursor() as cs:
        # Total flights today (FLIGHTS_SCHEDULE is in RAW schema)
        cs.execute("""
        SELECT COUNT(*) FROM RAW.FLIGHTS_SCHEDULE
        WHERE DATE(std) = CURRENT_DATE()
        """)
        stats["total_flights_today"] = cs.fetchone()[0] or 0
        
        # Total events in Kafka/Snowflake (FLIGHT_EVENTS is in RAW schema)
        cs.execute("SELECT COUNT(*) FROM RAW.FLIGHT_EVENTS")
        stats["total_events"] = cs.fetchone()[0] or 0
        
        # Arrived flights today (depuis PROD)
        cs.execute(f"""
        SELECT COUNT(DISTINCT flight_id)
        FROM {SF_SCHEMA_PROD}.PROD_FLIGHTS
        WHERE current_phase = 'ARRIVED'
        """)
        stats["arrived_today"] = cs.fetchone()[0] or 0
        
    return stats

# Phase → color mapping (RGBA)
# Ordre logique : TAKEOFF → CRUISE → DESCENT → ARRIVED
PHASE_COLORS = {
    "TAKEOFF":   [  0, 150, 255, 200],  # Bleu ciel - décollage
    "CRUISE":    [  0, 200,   0, 200],  # Vert - en vol
    "DESCENT":   [255, 140,   0, 200],  # Orange - descente
    "ARRIVED":   [120, 120, 120, 160],  # Gris foncé - au sol destination
}

def add_colors(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    # Map phase to color, use default gray for unknown phases
    default_color = [100, 100, 100, 160]
    df["color"] = df["current_phase"].apply(lambda x: PHASE_COLORS.get(x, default_color))
    return df

# -------------------------
# Auto-refresh ticker
# -------------------------
if not paused:
    # triggers a re-run every refresh_sec seconds (requires: pip install streamlit-autorefresh)
    st_autorefresh(interval=refresh_sec * 1000, key="albair_autorefresh", debounce=True)

# -------------------------
# Load data
# -------------------------
conn = sf_connect()
df = query_live(conn)
df = add_colors(df)

# Load system stats
try:
    system_stats = query_system_stats(conn)
except Exception as e:
    st.sidebar.warning(f"Could not load system stats: {e}")
    system_stats = {"total_flights_today": 0, "total_events": 0, "arrived_today": 0}

# Display system stats in sidebar
with sidebar_stats_placeholder:
    st.divider()
    st.subheader("📡 System Health")
    st.metric("Total Flights Today", system_stats["total_flights_today"])
    st.metric("Arrived Flights", system_stats["arrived_today"])
    st.metric("Total Events Processed", f"{system_stats['total_events']:,}")
    st.caption(f"Active in flight: {len(df)}")

# -------------------------
# Header stats - Enhanced KPIs
# -------------------------
kpi1, kpi2, kpi3, kpi4, kpi5 = st.columns(5)

with kpi1:
    # Compter les vols en l'air (TAKEOFF, CRUISE, DESCENT)
    if not df.empty:
        in_flight = df[df["current_phase"].isin(["TAKEOFF", "CRUISE", "DESCENT"])]
        arrived_count = len(df[df["current_phase"] == "ARRIVED"])
        st.metric("✈️ In Flight", len(in_flight), f"{arrived_count} arrived")
    else:
        st.metric("✈️ In Flight", 0)

with kpi2:
    # Calculer retard moyen sur les vols en vol
    if not df.empty:
        flights_with_eta = df[df["delay_min"].notna()]
        if not flights_with_eta.empty:
            avg_delay = flights_with_eta["delay_min"].mean()
            st.metric("⏱️ Avg Delay", f"{avg_delay:.1f} min")
        else:
            st.metric("⏱️ Avg Delay", "—")
    else:
        st.metric("⏱️ Avg Delay", "—")

with kpi3:
    # Calculer % de retard sur les vols en vol
    if not df.empty:
        flights_with_eta = df[df["delay_min"].notna()]
        if not flights_with_eta.empty:
            delayed_count = len(flights_with_eta[flights_with_eta["delay_min"] > 15])
            delayed_pct = (delayed_count / len(flights_with_eta) * 100)
            st.metric("🔴 Delayed (>15min)", f"{delayed_pct:.0f}%", f"{delayed_count} flights")
        else:
            st.metric("🔴 Delayed (>15min)", "—")
    else:
        st.metric("🔴 Delayed (>15min)", "—")

with kpi4:
    # Max retard sur les vols en vol
    if not df.empty:
        flights_with_eta = df[df["delay_min"].notna()]
        if not flights_with_eta.empty:
            max_delay = flights_with_eta["delay_min"].max()
            st.metric("⚠️ Max Delay", f"{max_delay:.0f} min")
        else:
            st.metric("⚠️ Max Delay", "—")
    else:
        st.metric("⚠️ Max Delay", "—")

with kpi5:
    # Taux de ponctualité sur les vols en vol
    if not df.empty:
        flights_with_eta = df[df["delay_min"].notna()]
        if not flights_with_eta.empty:
            on_time = len(flights_with_eta[flights_with_eta["delay_min"] <= 15])
            on_time_pct = (on_time / len(flights_with_eta) * 100)
            st.metric("✅ On-Time Rate", f"{on_time_pct:.0f}%")
        else:
            st.metric("✅ On-Time Rate", "—")
    else:
        st.metric("✅ On-Time Rate", "—")

st.caption(
    f"Last updated: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC"
    + (" • Auto-refresh paused" if paused else f" • Auto-refresh {refresh_sec}s")
)

st.divider()

# -------------------------
# Map
# -------------------------
st.subheader("🗺️ Live Flights Map")
if df.empty:
    st.info("🌅 **Début de journée** - Aucun vol n'a encore décollé. Attendez quelques secondes pour voir les premiers décollages...")
else:
    # Compute a reasonable initial view (center on mean of points, fallback to Europe)
    try:
        init_lat = float(df["lat"].mean())
        init_lon = float(df["lon"].mean())
    except Exception:
        init_lat, init_lon = 48.5, 6.5  # Europe-ish fallback

    # Préparer les données avec ETA et delay formatés pour le tooltip
    df_tooltip = df.copy()
    df_tooltip["eta_formatted"] = df_tooltip["eta"].apply(
        lambda x: x.strftime("%H:%M") if pd.notna(x) and x is not None else "N/A"
    )
    df_tooltip["delay_formatted"] = df_tooltip["delay_min"].apply(
        lambda x: f"{x:.0f}" if pd.notna(x) and x is not None else "N/A"
    )
    
    tooltip = {
        "html": (
            "<b>{flight_id}</b><br/>"
            "{origin} → {destination}<br/>"
            "Phase: {current_phase}<br/>"
            "ETA: {eta_formatted}<br/>"
            "Delay: {delay_formatted} min"
        ),
        "style": {"backgroundColor": "rgba(30,30,30,0.85)", "color": "white"}
    }

    # Préparer les données pour la carte : séparer par statut
    df_map = df_tooltip.copy()  # Utiliser les données avec formatage
    df_in_flight = df_map[df_map["current_phase"].isin(["TAKEOFF", "CRUISE", "DESCENT"])]
    df_arrived = df_map[df_map["current_phase"] == "ARRIVED"]
    
    layers = []
    
    if not df_in_flight.empty:
        layer_in_flight = pdk.Layer(
            "ScatterplotLayer",
            data=df_in_flight,
            get_position=["lon", "lat"],
            get_fill_color="color",
            get_radius=40000,  # Vols en vol (gros)
            pickable=True,
        )
        layers.append(layer_in_flight)
    
    if not df_arrived.empty:
        layer_arrived = pdk.Layer(
            "ScatterplotLayer",
            data=df_arrived,
            get_position=["lon", "lat"],
            get_fill_color="color",
            get_radius=25000,  # Vols arrivés (petits)
            pickable=True,
        )
        layers.append(layer_arrived)

    # Créer le deck avec toutes les couches
    deck = pdk.Deck(
        map_style="https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
        initial_view_state=pdk.ViewState(latitude=init_lat, longitude=init_lon, zoom=4, bearing=0, pitch=0),
        layers=layers,
        tooltip=tooltip,
    )

    st.pydeck_chart(deck, use_container_width=True)
    
    # Légende des couleurs sous la carte
    st.markdown("### 🎨 Flight Phase Legend")
    legend_cols = st.columns(4)
    
    with legend_cols[0]:
        st.markdown("🔵 **TAKEOFF**<br/>Take-off & Climb", unsafe_allow_html=True)
    with legend_cols[1]:
        st.markdown("🟢 **CRUISE**<br/>In Flight", unsafe_allow_html=True)
    with legend_cols[2]:
        st.markdown("🟠 **DESCENT**<br/>Approach & Landing", unsafe_allow_html=True)
    with legend_cols[3]:
        st.markdown("⚫ **ARRIVED**<br/>At Gate", unsafe_allow_html=True)

st.divider()

# -------------------------
# Critical Alerts
# -------------------------
if not df.empty and df["delay_min"].notna().any():
    critical_delays = df[df["delay_min"] > 60]
    if not critical_delays.empty:
        st.error(f"🚨 **ALERT**: {len(critical_delays)} flight(s) with critical delay (>60min)")
        alert_cols = st.columns(len(critical_delays) if len(critical_delays) <= 4 else 4)
        for idx, (_, flight) in enumerate(critical_delays.head(4).iterrows()):
            with alert_cols[idx]:
                st.warning(
                    f"**{flight['flight_id']}**\n\n"
                    f"{flight['origin']} → {flight['destination']}\n\n"
                    f"⏱️ **{flight['delay_min']:.0f} min delay**"
                )

st.divider()

# -------------------------
# Stats Row: Phases & Routes
# -------------------------
stat_col1, stat_col2 = st.columns([1, 1])

with stat_col1:
    st.subheader("📊 Flight Phases Distribution")
    if not df.empty:
        phase_counts = df["current_phase"].value_counts()
        # Créer un dataframe pour affichage
        phase_df = pd.DataFrame({
            "Phase": phase_counts.index,
            "Count": phase_counts.values
        })
        st.bar_chart(phase_df.set_index("Phase"))
    else:
        st.info("No data available")

with stat_col2:
    st.subheader("📈 Delay Distribution")
    if not df.empty and df["delay_min"].notna().any():
        delay_data = df[df["delay_min"].notna()].copy()
        # Créer des bins pour l'histogramme
        delay_data["delay_category"] = pd.cut(
            delay_data["delay_min"],
            bins=[-float('inf'), 0, 15, 30, 60, float('inf')],
            labels=["Early", "On-time", "15-30min", "30-60min", ">60min"]
        )
        delay_dist = delay_data["delay_category"].value_counts().sort_index()
        st.bar_chart(delay_dist)
    else:
        st.info("No delay data")

st.divider()

# -------------------------
# Top 5 Active Routes & Flight Details
# -------------------------
routes_col, flights_col = st.columns([1, 2])

with routes_col:
    st.subheader("🛫 Top 5 Active Routes")
    if not df.empty:
        df_temp = df.copy()
        df_temp["route"] = df_temp["origin"] + " → " + df_temp["destination"]
        top_routes = df_temp["route"].value_counts().head(5)
        st.dataframe(
            top_routes.reset_index().rename(columns={"index": "Route", "route": "Flights"}),
            use_container_width=True,
            hide_index=True
        )
    else:
        st.info("No routes available")

with flights_col:
    st.subheader("✈️ Flights & Delays")
    if not df.empty and df["delay_min"].notna().any():
        # Créer un tableau avec flight_id, route et delay
        flights_table = df[["flight_id", "origin", "destination", "current_phase", "delay_min"]].copy()
        flights_table["route"] = flights_table["origin"] + " → " + flights_table["destination"]
        flights_table = flights_table[["flight_id", "route", "current_phase", "delay_min"]]
        flights_table["delay_min"] = flights_table["delay_min"].round(1)
        
        # Trier par retard décroissant
        flights_table = flights_table.sort_values("delay_min", ascending=False)
        
        # Renommer les colonnes pour l'affichage
        flights_table = flights_table.rename(columns={
            "flight_id": "Flight ID",
            "route": "Route",
            "current_phase": "Phase",
            "delay_min": "Delay (min)"
        })
        
        st.dataframe(
            flights_table,
            use_container_width=True,
            hide_index=True,
            height=400
        )
    else:
        st.info("No flight data available")

# -------------------------
# Table (optional)
# -------------------------
with st.expander("See raw live data"):
    if df.empty:
        st.write("—")
    else:
        show = df[["flight_id", "origin", "destination", "current_phase", "eta", "delay_min", "lat", "lon"]].copy()
        show["delay_min"] = show["delay_min"].map(lambda x: None if pd.isna(x) else round(x, 1))
        st.dataframe(show, use_container_width=True)
