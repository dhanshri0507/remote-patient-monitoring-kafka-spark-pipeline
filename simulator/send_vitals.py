import argparse
import time
import random
import math
import pandas as pd
import requests
from typing import Dict, Any


def _to_float_or_none(value: Any) -> Any:
    try:
        # Coerce using pandas first to handle strings nicely
        num = pd.to_numeric(value, errors="coerce")
        if pd.isna(num) or (isinstance(num, float) and (math.isnan(num) or math.isinf(num))):
            return None
        return float(num)
    except Exception:
        return None


def _map_row(row: pd.Series) -> Dict[str, Any]:
    # Only include required fields to avoid NaN pollution from extra columns
    patient_id = row.get("Patient_ID")
    bp_raw = row.get("Blood_Pressure")
    hr_raw = row.get("Heart_Rate")
    temp_raw = row.get("Temperature")

    bp_val = None if pd.isna(bp_raw) else str(bp_raw)
    hr_val = _to_float_or_none(hr_raw)
    temp_val = _to_float_or_none(temp_raw)

    payload = {
        "Patient_ID": "" if pd.isna(patient_id) else str(patient_id),
        "Blood_Pressure": bp_val,
        "Heart_Rate": hr_val,
        "Temperature": temp_val,
        "SpO2": round(random.uniform(88, 100), 1),
    }
    return payload


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", required=True, help="Path to Kaggle CSV with patient vitals")
    parser.add_argument("--url", default="http://localhost:8000/v1/vitals", help="FastAPI endpoint")
    parser.add_argument("--rate", type=float, default=1.0, help="Rows per second")
    parser.add_argument("--limit", type=int, default=0, help="Optional limit of rows to send (0 = all)")
    args = parser.parse_args()

    df = pd.read_csv(args.csv)
    sleep_secs = 1.0 / max(args.rate, 0.01)
    count = 0
    for _, row in df.iterrows():
        payload = _map_row(row)
        try:
            resp = requests.post(args.url, json=payload, timeout=5)
            resp.raise_for_status()
        except Exception as exc:
            print(f"POST failed: {exc}")
        count += 1
        if args.limit and count >= args.limit:
            break
        time.sleep(sleep_secs)


if __name__ == "__main__":
    main()


