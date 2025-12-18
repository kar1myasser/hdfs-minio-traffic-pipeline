import pandas as pd
import numpy as np
import random
from datetime import datetime, timedelta

# --- Configuration ---
NUM_RECORDS = 5500  # Generate slightly more than 5000 records
CITY_NAME = "London"
START_DATE = datetime(2024, 1, 1)

# --- 1. Generate Base Data (Date, Time, and Season) ---

# Generate hourly timestamps for the duration
dates = [START_DATE + timedelta(hours=i) for i in range(NUM_RECORDS)]

data = {
    "date_time": dates,
    # Standard: 5001, 5002, 5003...
    "weather_id": [9000 + i for i in range(NUM_RECORDS)],
    "city": [CITY_NAME] * NUM_RECORDS,  # Single city: London
}

df = pd.DataFrame(data)


# Determine season based on month (simplified for the script)
def get_season(date):
    month = date.month
    if month in [12, 1, 2]:
        return "Winter"  # Standard: Winter, Spring, Summer, Autumn [cite: 211]
    elif month in [3, 4, 5]:
        return "Spring"
    elif month in [6, 7, 8]:
        return "Summer"
    else:
        return "Autumn"


df["season"] = df["date_time"].apply(get_season)  # Derive season [cite: 211]


# --- 2. Generate Realistic Features based on Season/Time ---


def generate_weather_data(row):
    season = row["season"]

    # Temperature (°C) [cite: 211]
    if season == "Winter":
        temp = np.random.normal(
            5, 5
        )  # Expected realistic range by season (e.g., Winter: -5-15) [cite: 211]
    elif season == "Summer":
        temp = np.random.normal(
            25, 5
        )  # Expected realistic range by season (e.g., Summer: 10-35) [cite: 211]
    else:
        temp = np.random.normal(15, 5)

    # Humidity (%) [cite: 211]
    humidity = np.random.randint(60, 95)  # Expected: 20-100 [cite: 211]

    # Rainfall (mm) [cite: 211]
    rain_prob = 0.2 if season in ["Autumn", "Winter"] else 0.1
    rainfall = np.random.choice(
        [0, np.random.uniform(0.1, 15)], p=[1 - rain_prob, rain_prob]
    )  # Typical: 0-50 [cite: 211]

    # Wind Speed (km/h) [cite: 211]
    wind = np.random.normal(20, 10)  # Typical: 0-80 [cite: 211]

    # Visibility (m) [cite: 211]
    visibility = np.random.choice(
        [np.random.randint(100, 500), np.random.randint(1000, 10000)], p=[0.1, 0.9]
    )  # Typical: 50-10,000 [cite: 211]

    # Weather Condition [cite: 211]
    if rainfall > 5:
        condition = "Rain"
    elif visibility < 500:
        condition = "Fog"
    elif temp < 0 and rainfall > 0:
        condition = "Snow"
    elif wind > 80:
        condition = "Storm"
    else:
        condition = "Clear"  # Accepted: Clear, Rain, Fog, Storm, Snow [cite: 211]

    # Air Pressure (hPa) [cite: 212]
    air_pressure = np.random.normal(1010, 15)  # Typical: 950-1050 [cite: 212]

    return pd.Series(
        [temp, humidity, rainfall, wind, visibility, condition, air_pressure]
    )


# Apply generation function
df[
    [
        "temperature_c",
        "humidity",
        "rain_mm",
        "wind_speed_kmh",
        "visibility_m",
        "weather_condition",
        "air_pressure_hpa",
    ]
] = df.apply(generate_weather_data, axis=1)


# --- 3. Inject Messy Scenarios (Required by Project) ---

# 3.1. Missing values (NULLS) [cite: 211, 212]
cols_to_null = [
    "temperature_c",
    "humidity",
    "rain_mm",
    "wind_speed_kmh",
    "visibility_m",
    "weather_condition",
    "air_pressure_hpa",
    "city",
    "season",
    "weather_id",
]
for col in cols_to_null:
    df.loc[df.sample(frac=0.03).index, col] = np.nan  # Some NULLS [cite: 211, 212]

# 3.2. Outliers / Extreme values [cite: 211]
# Extreme Temperature: -30 and 60 [cite: 211]
df.loc[df.sample(frac=0.005).index, "temperature_c"] = random.choice([-30.0, 60.0])

# Extreme Humidity: -10 and 150 [cite: 211]
df.loc[df.sample(frac=0.005).index, "humidity"] = random.choice([-10, 150])

# Extreme Rainfall: 120+ [cite: 211]
df.loc[df.sample(frac=0.005).index, "rain_mm"] = np.random.uniform(120, 150)

# Extreme Wind Speed: 200+ [cite: 211]
df.loc[df.sample(frac=0.005).index, "wind_speed_kmh"] = np.random.uniform(200, 250)

# Extreme Visibility: 50,000 [cite: 211]
df.loc[df.sample(frac=0.005).index, "visibility_m"] = 50000

# 3.3. Duplicated records [cite: 211]
# Duplicate 5% of the data
duplicates = df.sample(frac=0.05)
df = (
    pd.concat([df, duplicates], ignore_index=True).sample(frac=1).reset_index(drop=True)
)

# 3.4. Mixed date formats [cite: 211]
num_mix = int(len(df) * 0.05)
mix_indices = np.random.choice(df.index, num_mix, replace=False)

for i in mix_indices:
    original_dt = df.loc[i, "date_time"]
    choice = random.choice([1, 2, 3])
    if choice == 1:
        # Format variation: 15/01/2024 2PM [cite: 211]
        df.loc[i, "date_time"] = original_dt.strftime("%d/%m/%Y %I%p").replace(
            " 0", " "
        )
    elif choice == 2:
        # Format variation: 2024-01-15T14:00Z [cite: 211]
        df.loc[i, "date_time"] = original_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    elif choice == 3:
        # Invalid / garbage: 2099-13-40 25:61, Unknown [cite: 211]
        df.loc[i, "date_time"] = "2099-13-40 25:61"


# --- 4. Final Save (FIX APPLIED) ---

# Convert the 'date_time' column to string type to avoid the TypeError
# when sorting mixed datetime and string objects. This preserves the messiness.
df["date_time"] = df["date_time"].astype(str)

# Sort by the date column (now sorted alphabetically as strings)
df = df.sort_values(by="date_time", ignore_index=True)

# Save the final RAW CSV file
df.to_csv("raw_weather_dataset.csv", index=False)

print(f"Synthetic Weather Dataset created with {len(df)} records.")
print("File saved as: raw_weather_dataset.csv")
