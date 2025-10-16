"""
Script de vérification : attend que les données soient prêtes dans Snowflake
Utilisé dans Docker pour s'assurer que data_gen.py a terminé
"""

import os
import time
import sys
from pathlib import Path
from dotenv import load_dotenv
import snowflake.connector

# Load .env from project root
project_root = Path(__file__).parent.parent
load_dotenv(project_root / ".env")

SF_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SF_USER = os.getenv("SNOWFLAKE_USER")
SF_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SF_ROLE = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SF_DB = os.getenv("SNOWFLAKE_DATABASE", "ALBAIR")
SF_SCHEMA_RAW = os.getenv("SNOWFLAKE_SCHEMA_RAW", "RAW")

MAX_RETRIES = 30  # 30 secondes max

def check_data_ready():
    """Vérifie que les vols sont présents dans FLIGHTS_SCHEDULE"""
    try:
        cnx = snowflake.connector.connect(
            account=SF_ACCOUNT,
            user=SF_USER,
            password=SF_PASSWORD,
            role=SF_ROLE,
            warehouse=SF_WAREHOUSE,
            database=SF_DB,
            schema=SF_SCHEMA_RAW
        )
        cs = cnx.cursor()
        
        cs.execute("SELECT COUNT(*) FROM FLIGHTS_SCHEDULE")
        count = cs.fetchone()[0]
        
        cs.close()
        cnx.close()
        
        return count > 0
        
    except Exception:
        return False

def main():
    print("⏳ Waiting for flight data to be ready...")
    
    for attempt in range(MAX_RETRIES):
        if check_data_ready():
            print("✅ Flight data ready!")
            return 0
        
        time.sleep(1)
        if (attempt + 1) % 5 == 0:
            print(f"   Still waiting... ({attempt + 1}s)")
    
    print("❌ Timeout: Flight data not ready after 30s")
    return 1

if __name__ == "__main__":
    sys.exit(main())

