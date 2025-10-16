"""
ETL Processor - Alb'Air
Transfère les données entre RAW → STAGING → PROD
S'exécute en continu toutes les 2 secondes (synchronisé avec le pipeline)
"""

import os
import time
from datetime import datetime, timezone
from dotenv import load_dotenv
import snowflake.connector

load_dotenv()

# Configuration Snowflake
SF_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SF_USER = os.getenv("SNOWFLAKE_USER")
SF_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SF_ROLE = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SF_DB = os.getenv("SNOWFLAKE_DATABASE", "ALBAIR")
SF_SCHEMA_RAW = os.getenv("SNOWFLAKE_SCHEMA_RAW", "RAW")
SF_SCHEMA_STAGING = os.getenv("SNOWFLAKE_SCHEMA_STAGING", "STAGING")
SF_SCHEMA_PROD = os.getenv("SNOWFLAKE_SCHEMA_PROD", "PROD")

# Configuration ETL
ETL_INTERVAL = 2  # Secondes entre chaque exécution ETL

def connect_sf():
    return snowflake.connector.connect(
        account=SF_ACCOUNT,
        user=SF_USER,
        password=SF_PASSWORD,
        role=SF_ROLE,
        warehouse=SF_WAREHOUSE,
        database=SF_DB
    )

def etl_raw_to_staging(cs):
    """
    ETL RAW → STAGING
    Enrichit directement les vols avec le dernier événement
    """
    # Silencieux - logs uniquement en cas d'erreur
    
    # Synchroniser directement STAGING_FLIGHTS avec les derniers événements
    cs.execute(f"""
    MERGE INTO {SF_SCHEMA_STAGING}.STAGING_FLIGHTS AS target
    USING (
        WITH latest_events AS (
            SELECT 
                flight_id,
                phase,
                lat,
                lon,
                eta,
                ROW_NUMBER() OVER (PARTITION BY flight_id ORDER BY event_ts DESC) AS rn
            FROM {SF_SCHEMA_RAW}.FLIGHT_EVENTS
        )
        SELECT 
            f.flight_id,
            f.origin,
            f.destination,
            f.std,
            f.sta,
            e.phase AS current_phase,
            e.lat,
            e.lon,
            e.eta,
            CASE 
                WHEN e.eta IS NULL THEN NULL
                ELSE DATEDIFF('minute', f.sta, e.eta)
            END AS delay_min,
            f.origin || ' → ' || f.destination AS route,
            CASE 
                WHEN e.eta IS NULL THEN FALSE
                ELSE DATEDIFF('minute', f.sta, e.eta) > 15
            END AS is_delayed,
            CASE
                WHEN e.phase = 'TAKEOFF' THEN '#4A90E2'
                WHEN e.phase = 'CRUISE' THEN '#7ED321'
                WHEN e.phase = 'DESCENT' THEN '#F5A623'
                WHEN e.phase = 'ARRIVED' THEN '#9B9B9B'
                ELSE '#9B9B9B'
            END AS phase_color,
            CURRENT_TIMESTAMP() AS last_updated
        FROM {SF_SCHEMA_RAW}.FLIGHTS_SCHEDULE f
        LEFT JOIN latest_events e ON f.flight_id = e.flight_id AND e.rn = 1
    ) AS source
    ON target.flight_id = source.flight_id
    WHEN MATCHED THEN UPDATE SET
        current_phase = source.current_phase,
        lat = source.lat,
        lon = source.lon,
        eta = source.eta,
        delay_min = source.delay_min,
        is_delayed = source.is_delayed,
        phase_color = source.phase_color,
        last_updated = source.last_updated
    WHEN NOT MATCHED THEN INSERT 
        (flight_id, origin, destination, std, sta, current_phase, lat, lon, eta, delay_min, route, is_delayed, phase_color, last_updated)
    VALUES 
        (source.flight_id, source.origin, source.destination, source.std, source.sta, 
         source.current_phase, source.lat, source.lon, source.eta, source.delay_min, 
         source.route, source.is_delayed, source.phase_color, source.last_updated)
    """)
    
    pass  # Silencieux

def etl_staging_to_prod(cs):
    """
    ETL STAGING → PROD
    Copie simple STAGING → PROD (même structure)
    """
    # Silencieux
    
    # Copie simple STAGING → PROD (même structure)
    cs.execute(f"""
    MERGE INTO {SF_SCHEMA_PROD}.PROD_FLIGHTS AS target
    USING (
        SELECT *
        FROM {SF_SCHEMA_STAGING}.STAGING_FLIGHTS
        WHERE current_phase IS NOT NULL
    ) AS source
    ON target.flight_id = source.flight_id
    WHEN MATCHED THEN UPDATE SET
        current_phase = source.current_phase,
        lat = source.lat,
        lon = source.lon,
        eta = source.eta,
        delay_min = source.delay_min,
        is_delayed = source.is_delayed,
        phase_color = source.phase_color,
        last_updated = source.last_updated
    WHEN NOT MATCHED THEN INSERT 
        (flight_id, origin, destination, std, sta, current_phase, lat, lon, eta, delay_min, route, is_delayed, phase_color, last_updated)
    VALUES 
        (source.flight_id, source.origin, source.destination, source.std, source.sta,
         source.current_phase, source.lat, source.lon, source.eta, source.delay_min,
         source.route, source.is_delayed, source.phase_color, source.last_updated)
    """)
    
    pass  # Silencieux

def cleanup_old_data(cs):
    """
    Nettoyage des données anciennes pour éviter l'accumulation
    """
    # Garder seulement les 500 derniers événements dans RAW
    try:
        cs.execute(f"""
        DELETE FROM {SF_SCHEMA_RAW}.FLIGHT_EVENTS 
        WHERE event_ts NOT IN (
            SELECT event_ts 
            FROM {SF_SCHEMA_RAW}.FLIGHT_EVENTS 
            ORDER BY event_ts DESC 
            LIMIT 500
        )
        """)
        pass  # Silencieux sauf erreur
    except Exception as e:
        print(f"⚠️  ETL cleanup error: {e}")
    
    # Nettoyer les métriques (garder seulement la dernière du jour)
    try:
        cs.execute(f"""
        DELETE FROM {SF_SCHEMA_PROD}.PROD_FLIGHT_METRICS 
        WHERE metric_date = CURRENT_DATE() 
        AND created_at NOT IN (
            SELECT created_at 
            FROM {SF_SCHEMA_PROD}.PROD_FLIGHT_METRICS 
            WHERE metric_date = CURRENT_DATE()
            ORDER BY created_at DESC 
            LIMIT 1
        )
        """)
        pass  # Silencieux
    except Exception as e:
        print(f"⚠️  ETL metrics cleanup error: {e}")

def main():
    print(f"✅ ETL Processor ready | RAW → STAGING → PROD | {ETL_INTERVAL}s interval")
    
    cnx = connect_sf()
    cs = cnx.cursor()
    
    try:
        # Silencieux après le démarrage
        processed_count = 0
        
        while True:
            try:
                start_time = time.time()
                
                # Étape 1: RAW → STAGING
                etl_raw_to_staging(cs)
                cnx.commit()
                
                # Étape 2: STAGING → PROD  
                etl_staging_to_prod(cs)
                cnx.commit()
                
                # Étape 3: Nettoyage (toutes les 10 cycles)
                if processed_count % 10 == 0:
                    cleanup_old_data(cs)
                    cnx.commit()
                    pass  # Silencieux
                
                processed_count += 1
                # Pas de log par cycle pour réduire le bruit
                
                # Attendre le prochain cycle
                time.sleep(ETL_INTERVAL)
                
            except Exception as e:
                print(f"❌ ETL error (cycle {processed_count}): {e}")
                cnx.rollback()
                time.sleep(ETL_INTERVAL)  # Continue malgré l'erreur
                
    except KeyboardInterrupt:
        print("\n🛑 ETL Processor stopped")
    except Exception as e:
        print(f"❌ ETL fatal error: {e}")
    finally:
        cs.close()
        cnx.close()
        pass  # Silencieux à la fermeture

if __name__ == "__main__":
    main()
