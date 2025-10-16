#!/bin/bash
# Docker entrypoint pour Alb'Air
# Lance tous les services dans le bon ordre avec vérifications

set -e

echo "============================================================"
echo "✈️  Alb'Air - Docker Container Starting"
echo "============================================================"
echo ""

# Attendre que Kafka soit prêt
echo "⏳ Waiting for Kafka to be ready..."
timeout=60
elapsed=0
while ! nc -z redpanda 9092; do
    sleep 1
    elapsed=$((elapsed + 1))
    if [ $elapsed -gt $timeout ]; then
        echo "❌ Kafka timeout after ${timeout}s"
        exit 1
    fi
done
echo "✅ Kafka is ready"
echo ""

# Générer les données de vols
echo "⏳ Initializing database..."
cd /app
python pipeline/extract/data_gen.py
if [ $? -ne 0 ]; then
    echo "❌ Database initialization failed"
    exit 1
fi
echo ""

# Attendre que les données soient vraiment disponibles
python pipeline/wait_for_data.py
if [ $? -ne 0 ]; then
    echo "❌ Flight data not available"
    exit 1
fi
echo ""

# Lancer le Consumer en arrière-plan
echo "Starting Consumer..."
python -u pipeline/extract/consumer.py 2>&1 &
CONSUMER_PID=$!
sleep 3

# Lancer l'ETL en arrière-plan
echo "Starting ETL Processor..."
python -u pipeline/transform/etl_processor.py 2>&1 &
ETL_PID=$!
sleep 3

# Lancer le Producer en arrière-plan
echo "Starting Producer..."
python -u pipeline/extract/producer.py 2>&1 &
PRODUCER_PID=$!
sleep 3

# Lancer le Dashboard en premier plan (pour garder le container actif)
echo "Starting Dashboard..."
echo ""
echo "============================================================"
echo "✅ All services started successfully!"
echo "============================================================"
echo "🌐 Dashboard: http://localhost:8501"
echo "🎛️  Kafka UI: http://localhost:8080"
echo "📊 Press Ctrl+C to stop"
echo "============================================================"
echo ""

# Lancer Streamlit en premier plan
exec python -m streamlit run pipeline/load/dashboard.py --server.headless=true

# Si Streamlit s'arrête, arrêter les autres processus
kill $CONSUMER_PID $ETL_PID $PRODUCER_PID 2>/dev/null

