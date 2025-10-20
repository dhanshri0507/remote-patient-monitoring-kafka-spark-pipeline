import pandas as pd
import matplotlib.pyplot as plt

# Load saved alerts (make sure your CSV has Heart_Rate and Blood_Pressure columns)
df = pd.read_csv("patient_vitals.csv")

# 🔹 Scatter Plot: Blood Pressure vs Heart Rate
plt.figure(figsize=(7,5))
plt.scatter(df["Heart_Rate"], df["Blood_Pressure"], 
            alpha=0.7, color="steelblue", edgecolors="k")

# Add threshold lines
plt.axvline(x=120, color="red", linestyle="--", label="HR > 120 (High)")
plt.axhline(y=140, color="orange", linestyle="--", label="BP Systolic > 140")
plt.axhline(y=90, color="green", linestyle="--", label="BP Diastolic > 90")

plt.title("Blood Pressure vs Heart Rate (with thresholds)")
plt.xlabel("Heart Rate (bpm)")
plt.ylabel("Blood Pressure (mmHg)")
plt.legend()
plt.grid(True)
plt.show()

# 🔹 Breakdown by Alert Reason (if present in CSV)
if "reason" in df.columns:
    plt.figure(figsize=(6,4))
    df["reason"].value_counts().plot(kind="bar", color="tomato")
    plt.title("Types of Alerts")
    plt.xlabel("Alert Reason")
    plt.ylabel("Count")
    plt.show()

# 🔹 Severity Distribution (if present in CSV)
if "severity" in df.columns:
    plt.figure(figsize=(6,4))
    df["severity"].value_counts().plot(kind="pie", autopct="%1.1f%%", startangle=90)
    plt.title("Alert Severity Distribution")
    plt.ylabel("")
    plt.show()


plt.figure(figsize=(7,5))
plt.hist(df["Heart_Rate"], bins=20, color="teal", edgecolor="black")
plt.axvline(x=120, color="red", linestyle="--", label="HR > 120 threshold")
plt.title("Distribution of Heart Rates")
plt.xlabel("Heart Rate (bpm)")
plt.ylabel("Number of Patients")
plt.legend()
plt.show()


plt.figure(figsize=(7,5))
df.boxplot(column="Blood_Pressure", by="Gender", grid=False, patch_artist=True)
plt.title("Blood Pressure by Gender")
plt.suptitle("")  # removes extra title
plt.xlabel("Gender")
plt.ylabel("Blood Pressure (mmHg)")
plt.show()


plt.figure(figsize=(6,6))
df["Insurance_Type"].value_counts().plot(kind="pie", autopct="%1.1f%%", startangle=90)
plt.title("Insurance Type Distribution")
plt.ylabel("")
plt.show()
