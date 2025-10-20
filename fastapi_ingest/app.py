from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, ConfigDict
from typing import Optional
from kafka import KafkaProducer
import json
import os
import time
from datetime import datetime, timezone


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "patient_vitals")


def create_kafka_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        api_version_auto_timeout_ms=10000,
    )


producer: Optional[KafkaProducer] = None


class VitalsPayload(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="allow")
    patient_id: str = Field(..., alias="Patient_ID")
    blood_pressure: Optional[str] = Field(None, alias="Blood_Pressure")
    heart_rate: Optional[float] = Field(None, alias="Heart_Rate")
    temperature: Optional[float] = Field(None, alias="Temperature")
    spo2: Optional[float] = Field(None, alias="SpO2")


app = FastAPI(title="RPM Ingestion Service")


@app.on_event("startup")
def on_startup() -> None:
    # Try once at startup, but don't fail app if Kafka is not yet ready
    global producer
    try:
        producer = create_kafka_producer()
    except Exception as exc:
        producer = None
        print(f"[WARN] Kafka not available at startup: {exc}")


@app.on_event("shutdown")
def on_shutdown() -> None:
    global producer
    if producer is not None:
        producer.flush()
        producer.close()


def _ensure_producer_with_retry(max_retries: int = 3, delay_seconds: float = 1.0) -> Optional[KafkaProducer]:
    global producer
    if producer is not None:
        return producer
    last_err = None
    for _ in range(max_retries):
        try:
            producer = create_kafka_producer()
            return producer
        except Exception as exc:
            last_err = exc
            time.sleep(delay_seconds)
    print(f"[ERROR] Could not create Kafka producer after retries: {last_err}")
    return None


@app.post("/v1/vitals")
def ingest_vitals(payload: VitalsPayload):
    p = _ensure_producer_with_retry()
    if p is None:
        raise HTTPException(status_code=503, detail="Kafka producer unavailable")

    event_time = datetime.now(timezone.utc).isoformat()
    message = {
        "patient_id": payload.patient_id,
        "blood_pressure": payload.blood_pressure,
        "heart_rate": payload.heart_rate,
        "temperature": payload.temperature,
        "spo2": payload.spo2,
        "ts": event_time,
    }

    p.send(KAFKA_TOPIC, message)
    return {"status": "ok", "published_to": KAFKA_TOPIC}


