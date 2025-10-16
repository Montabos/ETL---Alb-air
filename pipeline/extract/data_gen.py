import os
import random
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from dotenv import load_dotenv
import snowflake.connector

load_dotenv()

SF_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SF_USER = os.getenv("SNOWFLAKE_USER")
SF_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SF_ROLE = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SF_DB = os.getenv("SNOWFLAKE_DATABASE", "ALBAIR")
SF_SCHEMA_RAW = os.getenv("SNOWFLAKE_SCHEMA_RAW", "RAW")
SF_SCHEMA_STAGING = os.getenv("SNOWFLAKE_SCHEMA_STAGING", "STAGING")
SF_SCHEMA_PROD = os.getenv("SNOWFLAKE_SCHEMA_PROD", "PROD")

AIRPORTS = [
    ("CDG", "Paris Charles de Gaulle", 49.0097, 2.5479),
    ("ORY", "Paris Orly", 48.7233, 2.3794),
    ("LHR", "London Heathrow", 51.4700, -0.4543),
    ("FRA", "Frankfurt", 50.0379, 8.5622),
    ("AMS", "Amsterdam Schiphol", 52.3105, 4.7683),
    ("MAD", "Madrid Barajas", 40.4720, -3.5608),
    ("BCN", "Barcelona El Prat", 41.2974, 2.0833),
    ("FCO", "Rome Fiumicino", 41.8003, 12.2389),
    ("ZRH", "Zurich", 47.4581, 8.5555),
    ("BRU", "Brussels", 50.9010, 4.4844),
]

def connect_sf():
    return snowflake.connector.connect(
        account=SF_ACCOUNT,
        user=SF_USER,
        password=SF_PASSWORD,
        role=SF_ROLE,
        warehouse=SF_WAREHOUSE,
    )

def main():
    cnx = connect_sf()
    cs = cnx.cursor()
    try:
        cs.execute(f"CREATE DATABASE IF NOT EXISTS {SF_DB}")
        cs.execute(f"USE DATABASE {SF_DB}")
        cs.execute(f"CREATE SCHEMA IF NOT EXISTS {SF_SCHEMA_RAW}")
        cs.execute(f"CREATE SCHEMA IF NOT EXISTS {SF_SCHEMA_STAGING}")
        cs.execute(f"CREATE SCHEMA IF NOT EXISTS {SF_SCHEMA_PROD}")
        cs.execute(f"USE SCHEMA {SF_SCHEMA_RAW}")

        # Tables RAW
        cs.execute("""
        CREATE OR REPLACE TABLE AIRPORTS (
          airport_code STRING PRIMARY KEY,
          name STRING,
          lat FLOAT,
          lon FLOAT
        )
        """)
        cs.execute("""
        CREATE OR REPLACE TABLE FLIGHTS_SCHEDULE (
          flight_id STRING PRIMARY KEY,
          origin STRING,
          destination STRING,
          std TIMESTAMP_TZ,
          sta TIMESTAMP_TZ
        )
        """)
        cs.execute("""
        CREATE OR REPLACE TABLE FLIGHT_EVENTS (
          event_ts TIMESTAMP_TZ,
          flight_id STRING,
          phase STRING,
          lat FLOAT,
          lon FLOAT,
          eta TIMESTAMP_TZ
        )
        """)

        # ===== STAGING SCHEMA =====
        cs.execute(f"USE SCHEMA {SF_SCHEMA_STAGING}")
        
        # Table STAGING simplifiée - seulement les vols enrichis
        cs.execute("""
        CREATE OR REPLACE TABLE STAGING_FLIGHTS (
          flight_id STRING,
          origin STRING,
          destination STRING,
          std TIMESTAMP_TZ,
          sta TIMESTAMP_TZ,
          current_phase STRING,
          lat FLOAT,
          lon FLOAT,
          eta TIMESTAMP_TZ,
          delay_min INTEGER,
          route STRING,
          is_delayed BOOLEAN,
          phase_color STRING,
          last_updated TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
        )
        """)

        # ===== PROD SCHEMA =====
        cs.execute(f"USE SCHEMA {SF_SCHEMA_PROD}")
        
        # Table PROD simplifiée - directement pour le dashboard
        cs.execute("""
        CREATE OR REPLACE TABLE PROD_FLIGHTS (
          flight_id STRING,
          origin STRING,
          destination STRING,
          std TIMESTAMP_TZ,
          sta TIMESTAMP_TZ,
          current_phase STRING,
          lat FLOAT,
          lon FLOAT,
          eta TIMESTAMP_TZ,
          delay_min INTEGER,
          route STRING,
          is_delayed BOOLEAN,
          phase_color STRING,
          last_updated TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
        )
        """)

        # Retour au schéma RAW pour les données initiales
        cs.execute(f"USE SCHEMA {SF_SCHEMA_RAW}")

        # Seed airports
        cs.execute("TRUNCATE TABLE AIRPORTS")
        cs.execute("BEGIN")
        for a in AIRPORTS:
            cs.execute("INSERT INTO AIRPORTS (airport_code,name,lat,lon) VALUES (%s,%s,%s,%s)", a)
        cs.execute("COMMIT")

        # Generate today's flights (Paris time)
        # DÉMO 5 MINUTES : Simulation "Un matin à l'aéroport" - début de journée
        # Accélération 8x : 5 min réelles = 40 min simulées
        # TRÈS RALENTI pour voir les avions bouger progressivement
        # Scénario : 6h00 du matin → 6h40, début du rush matinal
        paris_tz = ZoneInfo("Europe/Paris")
        now = datetime.now(paris_tz)
        flights = []
        
        # STRATÉGIE : 20 vols échelonnés sur 40 min pour mouvement fluide
        # - Décollages réguliers toutes les 1-2 min simulées
        # - Durée de vol : 20-30 min (courts pour voir cycle complet)
        # - MOUVEMENT FLUIDE : avions bougent visiblement à chaque refresh
        
        for i in range(20):
            origin, dest = random.sample(AIRPORTS, 2)
            
            # Décollages échelonnés pour avoir un flux continu
            # Les vols décollent toutes les ~2 min simulées (15s réelles avec 8x)
            std = now + timedelta(minutes=i * 2)
            
            # Durée de vol : 20-30 min pour voir le cycle complet
            duration_min = random.randint(20, 30)
            
            sta = std + timedelta(minutes=duration_min)
            flight_id = f"AB{100+i}"
            flights.append((flight_id, origin[0], dest[0], std.isoformat(), sta.isoformat()))
        
        print(f"✅ Generated {len(flights)} flights | Time acceleration: 8x | Demo duration: ~5min")

        cs.execute("TRUNCATE TABLE FLIGHTS_SCHEDULE")
        cs.execute("BEGIN")
        for f in flights:
            cs.execute("""
                INSERT INTO FLIGHTS_SCHEDULE (flight_id,origin,destination,std,sta)
                VALUES (%s,%s,%s,%s,%s)
            """, f)
        cs.execute("COMMIT")

        # ===== VUES PROD SIMPLIFIÉES =====
        cs.execute(f"USE SCHEMA {SF_SCHEMA_PROD}")
        
        # Vue simple pour le dashboard - lit directement PROD_FLIGHTS
        cs.execute(f"""
        CREATE OR REPLACE VIEW V_FLIGHT_LIVE AS
        SELECT 
          flight_id,
          origin,
          destination,
          std,
          sta,
          current_phase,
          lat,
          lon,
          eta,
          delay_min,
          route,
          is_delayed,
          phase_color
        FROM {SF_SCHEMA_PROD}.PROD_FLIGHTS
        WHERE current_phase IS NOT NULL
        ORDER BY last_updated DESC
        """)
        print("✅ Snowflake ready | RAW → STAGING → PROD schemas created")
    finally:
        cs.close()
        cnx.close()

if __name__ == "__main__":
    main()
