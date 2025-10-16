# ✈️ Alb'Air - Real-Time Flight Tracking Pipeline

Real-time ETL pipeline for flight tracking using Kafka, Snowflake, and Streamlit.

## 🚀 Quick Start (Docker - Recommended)

```bash
# 1. Configure Snowflake credentials
cp env.example .env
# Edit .env with your Snowflake account details

# 2. Launch everything with ONE command
#(Linux/Mac)
docker-compose up -d && docker-compose logs -f albair-app
# Windows PowerShell
docker-compose up -d; docker-compose logs -f albair-app

# That's it! Everything starts automatically.

# 3. Open your browser
# Dashboard: http://localhost:8501
# Kafka UI:  http://localhost:8080
```

## 🛠️ Manual Mode (Development)

```bash
# 1. Start Kafka only
docker-compose up -d redpanda console

# 2. Run application locally
python run.py

# 3. Open dashboard
# http://localhost:8501
```

## 📊 Architecture

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│   EXTRACT   │ →  │  TRANSFORM  │ →  │    LOAD     │
│   (Kafka)   │    │    (ETL)    │    │ (Dashboard) │
└─────────────┘    └─────────────┘    └─────────────┘
```

### Pipeline Structure

```
pipeline/
├── extract/          # EXTRACT - Data generation and ingestion
│   ├── data_gen.py   # Generate initial flight schedules
│   ├── producer.py   # Simulate flight events → Kafka
│   └── consumer.py   # Kafka → Snowflake RAW
│
├── transform/        # TRANSFORM - Data enrichment
│   └── etl_processor.py   # RAW → STAGING → PROD
│
└── load/             # LOAD - Visualization
    └── dashboard.py  # Streamlit dashboard
```

### Snowflake Schema

```
RAW         # Raw data from Kafka
├── FLIGHT_EVENTS
├── FLIGHTS_SCHEDULE
└── AIRPORTS

STAGING     # Enriched data
└── STAGING_FLIGHTS

PROD        # Optimized for dashboard
├── PROD_FLIGHTS
└── V_FLIGHT_LIVE
```

## 🔧 Technologies

- **Kafka (Redpanda)** - Event streaming
- **Snowflake** - Data warehouse (RAW → STAGING → PROD)
- **Streamlit** - Interactive dashboard
- **Docker** - Containerization
- **Python** - Pipeline orchestration

## 📦 Project Structure

```
albair/
├── pipeline/              # ETL pipeline (Extract → Transform → Load)
├── docker-compose.yml     # Container orchestration
├── Dockerfile             # Application image
├── docker-entrypoint.sh   # Container startup script
├── run.py                 # Main entry point
├── requirements.txt       # Python dependencies
├── env.example            # Configuration template
└── README.md              # This file
```

## 🌐 Access the Application

Once `docker-compose up` is running:
- **Dashboard (Main)**: http://localhost:8501
- **Kafka UI (Monitoring)**: http://localhost:8080

## 🎯 Features

- ✅ Real-time flight simulation (20 flights)
- ✅ Event streaming with Kafka
- ✅ 3-tier Snowflake architecture (RAW/STAGING/PROD)
- ✅ Interactive map with live updates
- ✅ Auto-refresh every 2 seconds
- ✅ One-command deployment with Docker

## 📝 Configuration

Edit `.env` file with your Snowflake credentials:

```env
SNOWFLAKE_ACCOUNT=your-account
SNOWFLAKE_USER=your-username
SNOWFLAKE_PASSWORD=your-password
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=ALBAIR
```

## 📊 View Application Logs Only

```bash
# Launch in background and see only Alb'Air logs (recommended)
docker-compose up -d
docker-compose logs -f albair-app

# Or in one command (Linux/Mac)
docker-compose up -d && docker-compose logs -f albair-app

# Windows PowerShell
docker-compose up -d; docker-compose logs -f albair-app
```

## 🛑 Stop the Application

```bash
docker-compose down
```

## 🎓 ETL Pipeline

This project implements a complete ETL (Extract, Transform, Load) pipeline:

1. **EXTRACT**: Producer simulates flights → Kafka → Consumer inserts to RAW
2. **TRANSFORM**: ETL enriches RAW → STAGING → PROD (delay calculations, routing, coloring)
3. **LOAD**: Streamlit dashboard queries PROD and displays real-time map

---

**Built with ❤️ for real-time data processing**
