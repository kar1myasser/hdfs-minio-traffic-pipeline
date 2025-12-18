import pandas as pd
import numpy as np
import random
from datetime import datetime, timedelta

# --- CONFIGURATION ---
NUM_ROWS = 5500
START_DATE = datetime(2024, 1, 1)


# Function to generate a date range
def generate_dates(start_date, num_rows):
    return [start_date + timedelta(hours=i) for i in range(num_rows)]


print("🚀 Generating SMART Synthetic Data...")

# --- 1. GENERATE BASE TIMELINE ---
dates = generate_dates(START_DATE, NUM_ROWS)

# --- 2. GENERATE WEATHER (The Driver) ---
# We create weather first because it influences traffic
weather_data = {"date_time": dates, "city": ["London"] * NUM_ROWS}

# Generate Seasonality-aware Temperature
# Winter (Jan) is colder, Summer (July) is hotter
months = [d.month for d in dates]
base_temps = [
    5 if m in [12, 1, 2] else 15 if m in [3, 4, 5] else 25 if m in [6, 7, 8] else 12
    for m in months
]
weather_data["temperature_c"] = [t + np.random.normal(0, 3) for t in base_temps]

# Generate Rain (Correlated with Temp - Colder often wetter in London)
weather_data["rain_mm"] = [
    max(0, np.random.normal(2, 5)) if np.random.rand() > 0.6 else 0
    for _ in range(NUM_ROWS)
]

# Generate Visibility (Correlated with Rain)
# Heavy rain = Low visibility. Clear day = 10km (10000m)
weather_data["visibility_m"] = [
    10000 - (r * 500) + np.random.normal(0, 500) for r in weather_data["rain_mm"]
]
weather_data["visibility_m"] = [
    max(50, min(10000, v)) for v in weather_data["visibility_m"]
]

# Generate Wind & Humidity (Random-ish)
weather_data["wind_speed_kmh"] = np.random.normal(15, 10, NUM_ROWS)
weather_data["humidity"] = np.random.normal(70, 15, NUM_ROWS)
weather_data["weather_condition"] = [
    "Rain" if r > 0 else "Clear" for r in weather_data["rain_mm"]
]

weather_df = pd.DataFrame(weather_data)

# --- 3. GENERATE TRAFFIC (The Reactor) ---
# Traffic is now MATHEMATICALLY dependent on the weather above
traffic_data = {
    "date_time": dates,
    "city": ["London"] * NUM_ROWS,
    "area": [
        random.choice(["Westminster", "Camden", "Greenwich"]) for _ in range(NUM_ROWS)
    ],
}

# Vehicle Count (Daily Cycle: Rush hour peaks at 8am and 5pm)
hours = [d.hour for d in dates]
base_traffic = [
    4000 if h in [8, 9, 17, 18] else 1000 if h in [0, 1, 2, 3, 4] else 2500
    for h in hours
]
traffic_data["vehicle_count"] = [
    max(100, t + np.random.normal(0, 200)) for t in base_traffic
]

# Speed (Dependent on Rain and Traffic)
# Base speed 50. Minus 10 if traffic is heavy. Minus 15 if raining.
speeds = []
accidents = []
for i in range(NUM_ROWS):
    speed = 50
    # Traffic Impact
    if traffic_data["vehicle_count"][i] > 3000:
        speed -= 15
    # Weather Impact (The key correlation!)
    if weather_data["rain_mm"][i] > 5:
        speed -= 10
    if weather_data["visibility_m"][i] < 2000:
        speed -= 10

    # Add noise
    speed += np.random.normal(0, 5)
    speeds.append(max(5, speed))

    # Accident Generation (Dependent on Conditions)
    # High Traffic + Bad Weather = High Accident Risk
    risk = 0
    if traffic_data["vehicle_count"][i] > 3500:
        risk += 0.3
    if weather_data["rain_mm"][i] > 5:
        risk += 0.4
    if speed > 60:
        risk += 0.2

    # Probability check
    if np.random.rand() < (risk * 0.1):  # Low base probability
        accidents.append(random.randint(1, 3))
    else:
        accidents.append(0)

traffic_data["avg_speed_kmh"] = speeds
traffic_data["accident_count"] = accidents
traffic_data["congestion_level"] = [
    "High" if v > 3000 else "Medium" if v > 1500 else "Low"
    for v in traffic_data["vehicle_count"]
]
traffic_data["road_condition"] = [
    "Wet" if r > 0 else "Dry" for r in weather_data["rain_mm"]
]
traffic_data["visibility_m"] = weather_data["visibility_m"]  # Shared variable

traffic_df = pd.DataFrame(traffic_data)

# --- 4. ADD "MESSY" DATA (The Requirements) ---
# Now we break things so Phase 2 has work to do


def inject_noise(df, col, noise_type):
    indices = df.sample(frac=0.05).index  # 5% of data
    if noise_type == "null":
        df.loc[indices, col] = np.nan
    elif noise_type == "outlier_high":
        df.loc[indices, col] = df[col] * 10
    elif noise_type == "outlier_neg":
        df.loc[indices, col] = df[col] * -1


# Mess up Weather
inject_noise(weather_df, "temperature_c", "outlier_high")  # 300°C temps
inject_noise(weather_df, "humidity", "outlier_neg")  # Negative humidity
weather_df.loc[weather_df.sample(50).index, "date_time"] = "Not-a-Date"  # Broken dates

# Mess up Traffic
inject_noise(traffic_df, "vehicle_count", "outlier_high")  # 50,000 cars
inject_noise(traffic_df, "avg_speed_kmh", "outlier_neg")  # -50 km/h
traffic_df.loc[traffic_df.sample(50).index, "congestion_level"] = (
    "TBD"  # Invalid Category
)

# --- 5. SAVE RAW FILES ---
import os

# Get the directory where this script is located
script_dir = os.path.dirname(os.path.abspath(__file__))
# Go up one level to project root, then into data/raw
data_raw_path = os.path.join(script_dir, "..", "data", "raw")

os.makedirs(data_raw_path, exist_ok=True)  # Ensure folder exists

weather_csv = os.path.join(data_raw_path, "raw_weather_dataset.csv")
traffic_csv = os.path.join(data_raw_path, "raw_traffic_dataset.csv")

weather_df.to_csv(weather_csv, index=False)
traffic_df.to_csv(traffic_csv, index=False)

print(f"✅ Generated {len(weather_df)} Weather rows.")
print(f"✅ Generated {len(traffic_df)} Traffic rows.")
print(f"💾 Saved to {os.path.abspath(data_raw_path)}")
