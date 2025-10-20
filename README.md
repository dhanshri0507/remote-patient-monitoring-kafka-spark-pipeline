# Remote Patient Monitoring (RPM) – Real-time Big Data Pipeline

A comprehensive end-to-end demo showcasing real-time patient monitoring using FastAPI → Kafka → Spark Structured Streaming. This project simulates a healthcare monitoring system that processes patient vital signs data and detects anomalies in real-time.

## 🏗️ Architecture Overview

```
Patient Data Simulator → FastAPI Ingestion Service → Kafka → Spark Streaming → Real-time Alerts
                                    ↓
                              Alert Consumer (JSON)
```

### Data Flow
1. **Simulator** reads patient vitals from CSV and posts to FastAPI
2. **FastAPI** ingests data and publishes to Kafka topic `patient_vitals`
3. **Spark Streaming** processes data and detects anomalies
4. **Alert Consumer** provides JSON-formatted alerts for downstream systems

## 📁 Project Structure

```
MP/
├── fastapi_ingest/
│   └── app.py                 # FastAPI ingestion service
├── simulator/
│   └── send_vitals.py         # Patient data simulator
├── spark_stream/
│   └── spark_stream.py        # Spark Structured Streaming job
├── infra/
│   └── docker-compose.yml     # Kafka infrastructure setup
├── data/
│   └── patient_vitals.csv     # Sample patient data
├── alert_consumer.py          # Kafka consumer for JSON alerts
├── requirements.txt           # Python dependencies
└── README.md                 # This file

Root level:
├── visualization.py           # Data visualization scripts
└── patient_vitals.csv        # Additional patient data
```

## 🚀 Quick Start

### Prerequisites
- **Windows 10/11** with PowerShell
- **Docker Desktop** (for Kafka infrastructure)
- **Python 3.10+**
- **Java 8+** (for Spark)

### 1. Start Kafka Infrastructure
```powershell
cd MP/infra
docker compose up -d
```
Kafka broker will be available at `localhost:19092` with auto-topic creation enabled.

### 2. Setup Python Environment
```powershell
cd MP
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 3. Start FastAPI Ingestion Service
```powershell
uvicorn fastapi_ingest.app:app --reload --port 8004
```
Service exposes `POST http://localhost:8004/v1/vitals` endpoint.

### 4. Start Alert Consumer (Recommended)
```powershell
python alert_consumer.py
```
This provides JSON-formatted alerts with detailed anomaly information.

### 5. Run Patient Data Simulator
```powershell
python simulator/send_vitals.py --csv data/patient_vitals.csv --url http://localhost:8004/v1/vitals --rate 1
```

**Parameters:**
- `--csv`: Path to patient vitals CSV file
- `--url`: FastAPI endpoint URL
- `--rate`: Records per second (default: 1)
- `--limit`: Optional row limit (0 = all records)

### 6. Optional: Spark Streaming Console Output
```powershell
docker run --rm -it -v ${PWD}:/app -w /app `
  -e KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:19092 `
  bitnami/spark:3.5.1 spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 `
  spark_stream/spark_stream.py
```

## 📊 Data Processing

### Input Data Format
The system expects CSV files with the following columns:
- `Patient_ID`: Unique patient identifier
- `Blood_Pressure`: Blood pressure reading
- `Heart_Rate`: Heart rate in BPM
- `Temperature`: Body temperature
- Additional columns are passed through

### Synthetic Data Enhancement
The simulator automatically adds:
- **SpO2 (Oxygen Saturation)**: Random values between 88-100%
- **Server-side timestamps**: UTC timestamps for each record

### Anomaly Detection Rules
Real-time alerts are triggered when:
- **Heart Rate > 120 BPM** OR
- **SpO2 < 92%**

Alert severity levels:
- **HIGH**: Both heart rate and SpO2 anomalies
- **MEDIUM**: Single parameter anomaly

## 🔍 Monitoring & Outputs

### Alert Consumer Output
JSON-formatted alerts with:
```json
{
  "ALERT": true,
  "patient_id": "123",
  "reason": "high_hr_low_spo2",
  "heart_rate": 125.5,
  "spo2": 89.2,
  "blood_pressure": "120/80",
  "temperature": 98.6,
  "timestamp": "2024-01-15T10:30:00Z",
  "severity": "HIGH"
}
```

### Spark Console Output
Real-time anomaly detection results displayed in console with patient details and timestamps.

## 📈 Data Visualization

Run visualization scripts to analyze patterns:
```powershell
python visualization.py
```

**Visualizations include:**
- Blood Pressure vs Heart Rate scatter plot
- Heart Rate distribution histogram
- Alert type breakdown
- Severity distribution pie chart
- Blood Pressure by Gender box plot
- Insurance Type distribution

## 🛠️ Configuration

### Environment Variables
- `KAFKA_BOOTSTRAP_SERVERS`: Kafka broker address (default: localhost:19092)
- `KAFKA_TOPIC`: Kafka topic name (default: patient_vitals)
- `KAFKA_MAVEN_PACKAGE`: Spark-Kafka integration package

### Docker Compose Configuration
- **Kafka Version**: 3.6 (KRaft mode)
- **Port**: 19092 (mapped from container 9092)
- **Auto-topic creation**: Enabled
- **Single-node setup**: Suitable for development

## 🛑 Stopping Services

```powershell
# Stop individual services with Ctrl+C
# Stop Kafka infrastructure
cd MP/infra
docker compose down
```

## 📋 Dependencies

### Python Packages
- `fastapi==0.111.0` - Web API framework
- `uvicorn[standard]==0.30.0` - ASGI server
- `kafka-python==2.0.2` - Kafka client
- `requests==2.32.3` - HTTP client
- `pandas==2.2.2` - Data manipulation
- `pyarrow==16.1.0` - Columnar data format
- `pyspark==3.5.1` - Apache Spark Python API

### Infrastructure
- **Docker**: Kafka containerization
- **Apache Kafka 3.6**: Message streaming platform
- **Apache Spark 3.5.1**: Stream processing engine

## 🎯 Key Features

- **Real-time Processing**: Sub-second anomaly detection
- **Scalable Architecture**: Microservices-based design
- **Fault Tolerance**: Kafka persistence and Spark checkpointing
- **Flexible Data Sources**: CSV-based simulation with synthetic enhancements
- **Multiple Output Formats**: Console logs and JSON alerts
- **Comprehensive Monitoring**: Visualization and analytics tools

## 🔧 Troubleshooting

### Common Issues
1. **Kafka Connection Failed**: Ensure Docker is running and Kafka container is up
2. **FastAPI Connection Error**: Check if service is running on port 8004
3. **Spark Job Fails**: Verify Java installation and Docker volume mounting
4. **No Data Flow**: Check CSV file path and column names

### Logs and Debugging
- FastAPI logs: Check terminal output for HTTP requests
- Kafka logs: `docker logs rpm-kafka`
- Spark logs: Console output shows processing status
- Alert consumer: Real-time connection status and data flow

## 📚 Use Cases

This project demonstrates:
- **Healthcare IoT**: Real-time patient monitoring
- **Stream Processing**: Kafka + Spark integration
- **Microservices**: FastAPI service architecture
- **Data Pipeline**: End-to-end data flow
- **Anomaly Detection**: Real-time alerting systems
- **Big Data Analytics**: Scalable processing frameworks

Perfect for learning modern data engineering patterns, healthcare technology applications, and real-time streaming architectures.
