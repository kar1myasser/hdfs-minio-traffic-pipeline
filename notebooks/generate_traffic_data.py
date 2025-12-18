import pandas as pd
import numpy as np
import random
from datetime import datetime, timedelta

# --- Configuration ---
NUM_RECORDS = 5500  # Generate slightly more than 5000 records
CITY_NAME = "London"
START_DATE = datetime(2024, 1, 1)
# Example areas in London for the 'area' column
AREAS = [
    "Camden",
    "Chelsea",
    "Islington",
    "Southwark",
    "Kensington",
    "Westminster",
    "Richmond",
    "Hackney",
]

# --- 1. Generate Base Data (Date, Time, and Area) ---

# Generate hourly timestamps to match the weather data
dates = [START_DATE + timedelta(hours=i) for i in range(NUM_RECORDS)]

data = {
    "date_time": dates,
    # Standard: 9001, 9002, 9003...
    "traffic_id": [9000 + i for i in range(NUM_RECORDS)],
    "city": [CITY_NAME] * NUM_RECORDS,  # Same city: London
    "area": np.random.choice(
        AREAS, size=NUM_RECORDS
    ),  # Examples: Camden, Chelsea, etc.
}

df = pd.DataFrame(data)

# --- 2. Generate Realistic Traffic Features ---


def generate_traffic_data(row):
    dt = row["date_time"]
    hour = dt.hour

    # Base Vehicle Count (Expected: 0-5,000)
    # Peak traffic hours (e.g., 8-9am, 5-6pm)
    if 7 <= hour <= 9 or 16 <= hour <= 18:
        vehicle_count = np.random.randint(1500, 5000)
    # Off-peak hours
    else:
        vehicle_count = np.random.randint(100, 1500)

    # Average Speed (km/h) (Expected: 3-120)
    # Speed is lower during peak congestion
    if vehicle_count > 3000:
        avg_speed = np.random.normal(20, 10)
    else:
        avg_speed = np.random.normal(50, 20)

    # Accident Count (Expected: 0-10)
    # Higher chance of accidents with high traffic or low speed
    accident_prob = 0.05 if vehicle_count > 4000 or avg_speed < 10 else 0.01
    accident_count = np.random.choice(
        [0, 1, 2, 3],
        p=[
            1 - accident_prob,
            accident_prob * 0.7,
            accident_prob * 0.2,
            accident_prob * 0.1,
        ],
    )

    # Congestion Level (Low / Medium / High)
    if vehicle_count > 4000:
        congestion = "High"
    elif vehicle_count > 2000:
        congestion = "Medium"
    else:
        congestion = "Low"

    # Road Condition (Standard: Dry, Wet, Snowy, Damaged)
    road_condition = random.choice(
        ["Dry"] * 80 + ["Wet"] * 15 + ["Snowy"] * 3 + ["Damaged"] * 2
    )

    # Visibility (m) (Typical: 50-10,000)
    visibility = np.random.randint(500, 10000)

    return pd.Series(
        [
            vehicle_count,
            avg_speed,
            accident_count,
            congestion,
            road_condition,
            visibility,
        ]
    )


# Apply generation function
df[
    [
        "vehicle_count",
        "avg_speed_kmh",
        "accident_count",
        "congestion_level",
        "road_condition",
        "visibility_m",
    ]
] = df.apply(generate_traffic_data, axis=1)


# --- 3. Inject Messy Scenarios (Required by Project) ---

# 3.1. Missing values (NULLS)
cols_to_null = [
    "vehicle_count",
    "avg_speed_kmh",
    "accident_count",
    "congestion_level",
    "road_condition",
    "visibility_m",
    "city",
    "area",
    "traffic_id",
]
for col in cols_to_null:
    df.loc[df.sample(frac=0.03).index, col] = np.nan  # Some NULLS

# 3.2. Extreme Outliers
# Extreme Vehicle Counts: 20,000+
df.loc[df.sample(frac=0.005).index, "vehicle_count"] = np.random.randint(20000, 25000)

# Rare extreme accident values: 50+
df.loc[df.sample(frac=0.002).index, "accident_count"] = np.random.randint(50, 60)

# 3.3. Invalid Values
# Invalid values included: negative speeds
df.loc[df.sample(frac=0.01).index, "avg_speed_kmh"] = np.random.uniform(-50, -1)

# Incorrect congestion categories (Standard categories present, but add some garbage)
df.loc[df.sample(frac=0.01).index, "congestion_level"] = random.choice(
    ["Extreme", "Unknown", "TBD"]
)

# 3.4. Duplicated rows
# Duplicate 5% of the data
duplicates = df.sample(frac=0.05)
df = (
    pd.concat([df, duplicates], ignore_index=True).sample(frac=1).reset_index(drop=True)
)

# 3.5. Mixed date formats and garbage
num_mix = int(len(df) * 0.05)
mix_indices = np.random.choice(df.index, num_mix, replace=False)

for i in mix_indices:
    original_dt = df.loc[i, "date_time"]
    choice = random.choice([1, 2, 3])
    if choice == 1:
        # Format variation: 15/01/2024 8AM
        df.loc[i, "date_time"] = original_dt.strftime("%d/%m/%Y %I%p").replace(
            " 0", " "
        )
    elif choice == 2:
        # Format variation: 2024-01-15T08:00Z
        df.loc[i, "date_time"] = original_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    elif choice == 3:
        # Invalid / garbage: TBD, 2099-00-00 99:99
        df.loc[i, "date_time"] = random.choice(["TBD", "2099-00-00 99:99"])


# --- 4. Final Save ---

# Convert the 'date_time' column to string type to preserve the mixed formats and garbage strings.
df["date_time"] = df["date_time"].astype(str)

# Sort by the date column (now sorted alphabetically as strings)
df = df.sort_values(by="date_time", ignore_index=True)

# Save the final RAW CSV file
df.to_csv("raw_traffic_dataset.csv", index=False)

print(f"Synthetic Traffic Dataset created with {len(df)} records.")
print("File saved as: raw_traffic_dataset.csv")
