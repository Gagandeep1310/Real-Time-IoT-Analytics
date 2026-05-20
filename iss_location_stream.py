# Real-Time ISS Location Data Pipeline (< 30 lines)
import requests
import time
from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Fetch ISS location and append to Delta table
def fetch_and_store_iss_location():
    schema = StructType([
        StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
        StructField("altitude", DoubleType()), StructField("velocity", DoubleType()),
        StructField("timestamp", TimestampType()), StructField("visibility", StringType())
    ])
    
    for i in range(60):  # Fetch 60 times (10 minutes of data at 10-second intervals)
        try:
            response = requests.get("https://api.wheretheiss.at/v1/satellites/25544")
            data = response.json()
            row = [(
                data['latitude'], data['longitude'], data['altitude'], data['velocity'],
                datetime.fromtimestamp(data['timestamp']), data['visibility']
            )]
            df = spark.createDataFrame(row, schema)
            df.write.format("delta").mode("append").saveAsTable("iss_location_stream")
            print(f"{i+1}/60: ISS at ({data['latitude']:.2f}°, {data['longitude']:.2f}°) - Alt: {data['altitude']:.0f}km")
        except Exception as e:
            print(f"Error: {e}")
        time.sleep(10)  # Wait 10 seconds
    
    print("\n🎉 Data collection complete! Query the table: SELECT * FROM iss_location_stream")

# Run the collector
fetch_and_store_iss_location()