import os, time, json, random
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from dotenv import load_dotenv
import snowflake.connector
from kafka import KafkaProducer

load_dotenv()

# Env
SF_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SF_USER = os.getenv("SNOWFLAKE_USER")
SF_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SF_ROLE = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SF_DB = os.getenv("SNOWFLAKE_DATABASE", "ALBAIR")
SF_SCHEMA_RAW = os.getenv("SNOWFLAKE_SCHEMA_RAW", "RAW")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "flight.events")

# Configuration de la simulation - DÉMO 5 MINUTES "Un matin à l'aéroport"
# OPTIMISÉ pour mouvement fluide et visible
# - Accélération RALENTIE (8x) pour voir les avions bouger progressivement
# - Tick rapide (2s) pour avoir beaucoup de points de données
# - Synchronisé avec Streamlit (refresh 2s)
TICK_SECONDS = int(os.getenv("TICK_SECONDS", "2"))  # Événements toutes les 2 secondes (synchronisé avec Streamlit)
TIME_ACCELERATION = float(os.getenv("TIME_ACCELERATION", "8.0"))  # 8x : 5 min réelles = 40 min simulées
STARTUP_DELAY = int(os.getenv("STARTUP_DELAY", "10"))  # Délai de 10s au démarrage pour laisser le dashboard démarrer

def connect_sf():
    return snowflake.connector.connect(
        account=SF_ACCOUNT,
        user=SF_USER,
        password=SF_PASSWORD,
        role=SF_ROLE,
        warehouse=SF_WAREHOUSE,
        database=SF_DB,
        schema=SF_SCHEMA_RAW
    )

def load_airports(cs):
    cs.execute("SELECT airport_code, lat, lon FROM AIRPORTS")
    return {row[0]: (float(row[1]), float(row[2])) for row in cs.fetchall()}

def load_flights_today(cs):
    # garde tous les vols d’aujourd’hui (déjà chargés par data_gen.py)
    cs.execute("SELECT flight_id, origin, destination, std, sta FROM FLIGHTS_SCHEDULE ORDER BY std")
    flights = []
    for r in cs.fetchall():
        flights.append({
            "flight_id": r[0],
            "origin": r[1],
            "destination": r[2],
            "std": r[3],  # timezone aware
            "sta": r[4],
        })
    return flights

def phase_from_progress(p):
    """
    Phases de vol dans l'ordre logique
    TAKEOFF → CRUISE → DESCENT → ARRIVED
    """
    if p < 0.15:
        return "TAKEOFF"  # 15% du vol = décollage et montée initiale
    elif p < 0.85:
        return "CRUISE"   # 70% du vol = croisière
    elif p < 1.0:
        return "DESCENT"  # 15% du vol = descente et approche
    else:
        return "ARRIVED"  # Au sol à destination

def interpolate(a, b, p):
    return a + (b - a) * max(0.0, min(1.0, p))

def main():
    # Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=0,
        retries=3,
    )

    # Load Snowflake data
    cnx = connect_sf()
    cs = cnx.cursor()
    try:
        airports = load_airports(cs)
        flights = load_flights_today(cs)
        if not flights:
            print("⚠️  No flights found - run data_gen.py first")
            return

        paris_tz = ZoneInfo("Europe/Paris")
        
        # Tracker les vols ARRIVED pour ne les envoyer qu'une seule fois
        arrived_flights = set()
        
        print(f"✅ Producer ready | {len(flights)} flights | {TICK_SECONDS}s interval")
        print(f"⏱️  Waiting {STARTUP_DELAY}s for services to start...")
        
        time.sleep(STARTUP_DELAY)
        simulation_start = datetime.now(paris_tz)
        
        print(f"🚀 Simulation started | Refresh every {TICK_SECONDS}s")
        
        while True:
            # Temps réel écoulé depuis le démarrage
            real_elapsed = (datetime.now(paris_tz) - simulation_start).total_seconds()
            # Temps simulé avec accélération
            simulated_elapsed = real_elapsed * TIME_ACCELERATION
            # Heure simulée actuelle
            now = simulation_start + timedelta(seconds=simulated_elapsed)
            
            # LOGIQUE CLAIRE :
            # 1. Vol EN COURS (std ≤ now ≤ sta) → envoyer événement à CHAQUE TICK (toutes les 2s)
            # 2. Vol VIENT D'ARRIVER (sta < now) → envoyer ARRIVED UNE SEULE FOIS
            # 3. Vol PAS ENCORE PARTI (now < std) → ne rien envoyer
            
            events_to_send = []
            in_flight_count = 0
            
            for f in flights:
                std, sta = f["std"], f["sta"]
                flight_id = f["flight_id"]
                
                # CAS 1 : Vol EN COURS → envoyer à chaque tick
                is_in_progress = std <= now <= sta
                
                # CAS 2 : Vol VIENT D'ARRIVER → envoyer UNE fois
                just_arrived = sta < now and flight_id not in arrived_flights
                
                # CAS 3 : Vol pas encore parti → skip
                if not (is_in_progress or just_arrived):
                    continue
                
                # Calculer la progression et la phase
                if just_arrived:
                    # Vol qui vient d'arriver : envoyer ARRIVED une seule fois
                    progress = 1.0
                    phase = "ARRIVED"
                    arrived_flights.add(flight_id)  # Marquer comme déjà envoyé
                else:
                    # Vol EN COURS : on envoie sa position actuelle
                    in_flight_count += 1
                    total = (sta - std).total_seconds()
                    elapsed = (now - std).total_seconds()
                    progress = elapsed / total if total > 0 else 1.0
                    progress = max(0.0, min(1.0, progress))
                    phase = phase_from_progress(progress)

                # Position interpolée
                o_lat, o_lon = airports.get(f["origin"], (None, None))
                d_lat, d_lon = airports.get(f["destination"], (None, None))
                if None in (o_lat, o_lon, d_lat, d_lon):
                    continue
                
                # Position selon la phase
                if phase == "ARRIVED":
                    # Vol arrivé : position = destination
                    lat, lon = d_lat, d_lon
                else:
                    # Vol en cours : interpolation (TAKEOFF, CRUISE, DESCENT)
                    lat = interpolate(o_lat, d_lat, progress)
                    lon = interpolate(o_lon, d_lon, progress)

                # ETA simulée (drift entre -5 et +25 min) seulement pour les vols en cours
                eta = None
                if phase in ("TAKEOFF", "CRUISE", "DESCENT"):
                    drift_min = random.randint(-5, 25)
                    eta = f["sta"] + timedelta(minutes=drift_min)

                event = {
                    "event_ts": now.isoformat(),
                    "flight_id": flight_id,
                    "phase": phase,
                    "lat": round(lat, 5),
                    "lon": round(lon, 5),
                    "eta": eta.isoformat() if eta else None
                }
                events_to_send.append(event)

            # Envoyer TOUS les événements (pas de limite)
            # GARANTIE : Chaque vol en cours envoie sa position toutes les 2s
            events_to_send.sort(key=lambda e: e["flight_id"])
            
            for event in events_to_send:
                producer.send(KAFKA_TOPIC, event)
            
            producer.flush()
            
            # Logs clairs : montrer le nombre de vols actifs
            if events_to_send:
                phases = {}
                for e in events_to_send:
                    phases[e['phase']] = phases.get(e['phase'], 0) + 1
                phase_str = " | ".join([f"{p}:{c}" for p, c in sorted(phases.items())])
                print(f"📡 {in_flight_count} active | {len(arrived_flights)} arrived | {phase_str}")
            else:
                print(f"⏳ Waiting for first takeoff...")
            
            # Sleep EXACTEMENT 2s pour synchronisation parfaite
            time.sleep(TICK_SECONDS)

    finally:
        cs.close()
        cnx.close()

if __name__ == "__main__":
    main()
