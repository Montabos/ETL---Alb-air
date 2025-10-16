import os, json, time
from datetime import datetime
from dotenv import load_dotenv
import snowflake.connector
from kafka import KafkaConsumer

load_dotenv()

SF_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SF_USER = os.getenv("SNOWFLAKE_USER")
SF_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SF_ROLE = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
SF_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SF_DB = os.getenv("SNOWFLAKE_DATABASE", "ALBAIR")
SF_SCHEMA_RAW = os.getenv("SNOWFLAKE_SCHEMA_RAW", "RAW")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "flight.events")
GROUP_ID = "albair-consumer-1"

BATCH_SIZE = 50       # Batch plus petit pour flush plus rapide
FLUSH_SECONDS = 2     # Flush toutes les 2 secondes (synchronisé avec producer et Streamlit)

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

def main():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=GROUP_ID,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        consumer_timeout_ms=10000
    )

    cnx = connect_sf()
    cs = cnx.cursor()
    buffer = []
    last_flush = time.time()

    # Option: créer une contrainte unique logique via streamlit/SQL si besoin.
    # Simplicité: on insère tout (démos). Tu peux dédupliquer en SQL si nécessaire.

    try:
        print(f"✅ Consumer ready | Batch: {BATCH_SIZE} | Flush: {FLUSH_SECONDS}s")
        while True:
            msg = consumer.poll(timeout_ms=500)
            if msg is None:
                # Pas de message → flush conditionnel
                if buffer and (time.time() - last_flush > FLUSH_SECONDS):
                    flush_batch(cs, buffer)
                    cnx.commit()
                    consumer.commit()
                    buffer.clear()
                    last_flush = time.time()
                continue

            # kafka-python renvoie soit un dict de partitions, soit un record direct (selon version).
            # Normaliser:
            if isinstance(msg, dict):
                records = []
                for tp, msgs in msg.items():
                    records.extend(msgs)
            else:
                records = [msg]

            for record in records:
                v = record.value
                buffer.append((
                    v.get("event_ts"),
                    v.get("flight_id"),
                    v.get("phase"),
                    v.get("lat"),
                    v.get("lon"),
                    v.get("eta")
                ))

                if len(buffer) >= BATCH_SIZE or (time.time() - last_flush > FLUSH_SECONDS):
                    flush_batch(cs, buffer)
                    cnx.commit()
                    consumer.commit()
                    buffer.clear()
                    last_flush = time.time()

    except KeyboardInterrupt:
        print("🛑 Consumer stopped")
    finally:
        if buffer:
            flush_batch(cs, buffer)
            cnx.commit()
            consumer.commit()
        cs.close()
        cnx.close()
        consumer.close()

def flush_batch(cs, rows):
    if not rows:
        return
    sql = """
    INSERT INTO FLIGHT_EVENTS (event_ts, flight_id, phase, lat, lon, eta)
    SELECT TO_TIMESTAMP_TZ(column1), column2, column3, column4, column5, TO_TIMESTAMP_TZ(column6)
    FROM VALUES {}
    """.format(", ".join(["(%s,%s,%s,%s,%s,%s)"] * len(rows)))
    flat = [item for row in rows for item in row]
    cs.execute(sql, flat)
    print(f"💾 Inserted {len(rows)} events → Snowflake RAW")

if __name__ == "__main__":
    main()
