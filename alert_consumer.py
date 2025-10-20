import json
from kafka import KafkaConsumer

# Configuration
BOOTSTRAP_SERVERS = 'localhost:19092'
TOPIC = 'patient_vitals'

def reason(hr, spo2):
    """Determine alert reason"""
    if hr and hr > 120 and spo2 and spo2 < 92:
        return "high_hr_low_spo2"
    elif hr and hr > 120:
        return "high_hr"
    elif spo2 and spo2 < 92:
        return "low_spo2"
    return None

def main():
    print(f"Starting Alert Consumer...")
    print(f"Listening to Kafka topic: {TOPIC}")
    print(f"Bootstrap servers: {BOOTSTRAP_SERVERS}")
    print(f"Alert rules: Heart Rate > 120 OR SpO2 < 92")
    print("-" * 50)
    
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            auto_offset_reset='latest',  # Start from latest messages
            enable_auto_commit=True,
            value_deserializer=lambda v: json.loads(v.decode('utf-8'))
        )
        
        print("✅ Connected to Kafka successfully!")
        print("Waiting for patient data... (Press Ctrl+C to stop)")
        print("-" * 50)
        
        for msg in consumer:
            data = msg.value
            hr = data.get('heart_rate')
            spo2 = data.get('spo2')
            
            # Check for anomalies
            alert_reason = reason(hr, spo2)
            
            if alert_reason:
                # Create alert JSON
                alert = {
                    "ALERT": True,
                    "patient_id": data.get('patient_id'),
                    "reason": alert_reason,
                    "heart_rate": hr,
                    "spo2": spo2,
                    "blood_pressure": data.get('blood_pressure'),
                    "temperature": data.get('temperature'),
                    "timestamp": data.get('ts'),
                    "severity": "HIGH" if alert_reason == "high_hr_low_spo2" else "MEDIUM"
                }
                
                print("🚨 ANOMALY DETECTED:")
                print(json.dumps(alert, indent=2))
                print("-" * 50)
            else:
                # Optional: print normal readings
                print(f"✅ Normal: Patient {data.get('patient_id')} - HR: {hr}, SpO2: {spo2}")
                
    except KeyboardInterrupt:
        print("\n🛑 Alert consumer stopped by user")
    except Exception as e:
        print(f"❌ Error: {e}")
        print("Make sure Kafka is running and FastAPI is sending data")

if __name__ == "__main__":
    main()
