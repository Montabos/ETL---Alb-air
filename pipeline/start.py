"""
Alb'Air - Launcher Script
Lance automatiquement le producer et le consumer en parallèle
"""

import subprocess
import sys
import time
from pathlib import Path

def generate_flight_data():
    """Génère les données de vols pour la simulation"""
    print("⏳ Initializing database...")
    try:
        from extract import data_gen
        data_gen.main()
        return True
    except Exception as e:
        print(f"❌ Database initialization failed: {e}")
        return False

def main():
    print("=" * 60)
    print("✈️  Alb'Air - Real-Time Flight Tracking System")
    print("=" * 60)
    print()
    
    # ÉTAPE 1: Générer les données de vols
    if not generate_flight_data():
        print("\n❌ Cannot continue without database")
        return
    
    print()
    
    # Vérifier que les scripts existent
    script_dir = Path(__file__).parent
    producer_path = script_dir / "extract" / "producer.py"
    consumer_path = script_dir / "extract" / "consumer.py"
    etl_path = script_dir / "transform" / "etl_processor.py"
    dashboard_path = script_dir / "load" / "dashboard.py"
    
    if not producer_path.exists():
        print("❌ Erreur: producer.py introuvable")
        return
    
    if not consumer_path.exists():
        print("❌ Erreur: consumer.py introuvable")
        return
    
    if not etl_path.exists():
        print("❌ Erreur: etl_processor.py introuvable")
        return
    
    if not dashboard_path.exists():
        print("⚠️  Warning: dashboard.py not found - dashboard will not start")
        dashboard_path = None
    
    # Liste des processus lancés
    processes = []
    
    try:
        # Lancer le consumer
        print("Starting Consumer...")
        consumer_process = subprocess.Popen([sys.executable, "-u", str(consumer_path)])
        processes.append(("Consumer", consumer_process))
        time.sleep(1)
        
        # Lancer l'ETL processor
        print("Starting ETL Processor...")
        etl_process = subprocess.Popen([sys.executable, "-u", str(etl_path)])
        processes.append(("ETL", etl_process))
        time.sleep(1)
        
        # Lancer le producer
        print("Starting Producer...")
        producer_process = subprocess.Popen([sys.executable, "-u", str(producer_path)])
        processes.append(("Producer", producer_process))
        time.sleep(1)
        
        # Lancer le dashboard
        if dashboard_path:
            print("Starting Dashboard...")
            dashboard_process = subprocess.Popen(
                [sys.executable, "-m", "streamlit", "run", str(dashboard_path), "--server.headless", "true"]
            )
            processes.append(("Dashboard", dashboard_process))
        
        print()
        print("=" * 60)
        print("✅ All services started successfully!")
        print("=" * 60)
        if dashboard_path:
            print("🌐 Dashboard: http://localhost:8501")
        print("🎛️  Kafka UI: http://localhost:8080")
        print("📊 Press Ctrl+C to stop")
        print("=" * 60)
        print()
        
        # Surveiller les processus sans capturer leurs sorties
        while True:
            for name, process in processes:
                if process.poll() is not None:
                    # Le processus s'est arrêté
                    print(f"\n⚠️  {name} s'est arrêté (code: {process.returncode})")
                    raise KeyboardInterrupt
            
            time.sleep(1)
    
    except KeyboardInterrupt:
        print("\n🛑 Stopping all services...")
        for name, process in processes:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
        print("✅ All services stopped")
    
    except Exception as e:
        print(f"\n❌ Erreur: {e}")
        # Arrêter tous les processus en cas d'erreur
        for name, process in processes:
            if process.poll() is None:
                process.terminate()

if __name__ == "__main__":
    main()

