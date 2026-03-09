"""
Run Batch Analytics Pipeline (Pandas-based)
Processes data from MinIO and generates daily aggregations
"""
import os
import sys
from datetime import datetime
from pathlib import Path
import yaml
import pandas as pd
from minio import Minio
from io import BytesIO

print("\n" + "="*60)
print("  📊 BATCH ANALYTICS PIPELINE")
print("="*60)

# Load config
config_path = os.path.join(Path(__file__).parent, "config", "pipeline_config.yaml")
with open(config_path, 'r') as f:
    config = yaml.safe_load(f)

minio_config = config['minio']

print(f"\n✅ Configuration loaded")
print(f"📦 MinIO endpoint: {minio_config['endpoint']}")
print(f"🪣 Bucket: {minio_config['bucket']}")

# Connect to MinIO
client = Minio(
    minio_config['endpoint'],
    access_key=minio_config['access_key'], 
    secret_key=minio_config['secret_key'],
    secure=minio_config['secure']
)

print("✅ Connected to MinIO")

# Read all event data
print("\n📖 Reading data from MinIO...")
objects = list(client.list_objects(minio_config['bucket'], prefix="events/", recursive=True))
print(f"✅ Found {len(objects)} Parquet files")

# Load all data
dfs = []
for obj in objects:
    if obj.object_name.endswith('.parquet'):
        try:
            response = client.get_object(minio_config['bucket'], obj.object_name)
            df = pd.read_parquet(BytesIO(response.read()))
            dfs.append(df)
            print(f"  ✅ Loaded {obj.object_name}: {len(df)} records")
        except Exception as e:
            print(f"  ⚠️  Error loading {obj.object_name}: {e}")

if not dfs:
    print("\n❌ No data found!")
    sys.exit(1)

# Combine all data
df_all = pd.concat(dfs, ignore_index=True)
total_records = len(df_all)
print(f"\n✅ Total records loaded: {total_records:,}")

# Convert timestamp if needed
if 'timestamp' in df_all.columns and df_all['timestamp'].dtype == 'object':
    df_all['timestamp'] = pd.to_datetime(df_all['timestamp'])

print("\n📋 Data Schema:")
print(df_all.dtypes)

print("\n📊 Sample Data:")
print(df_all.head())

# --- ANALYTICS ---

print("\n" + "="*60)
print("  📊 COMPUTING ANALYTICS")
print("="*60)

# 1. Daily Metrics by Event Type and Country
print("\n1️⃣  Daily Metrics by Event Type & Country...")
daily_metrics = (df_all
    .groupby(['date', 'event_type', 'country'])
    .agg({
        'event_id': 'count',
        'user_id': 'nunique',
        'value': ['sum', 'mean', 'min', 'max']
    })
    .reset_index())

daily_metrics.columns = ['date', 'event_type', 'country', 'event_count', 
                         'unique_users', 'total_value', 'avg_value', 'min_value', 'max_value']

print(f"✅ Generated {len(daily_metrics)} daily metric rows")
print(daily_metrics.head(10))

# 2. Event Type Distribution 
print("\n2️⃣  Event Type Distribution...")
event_dist = (df_all
    .groupby('event_type')
    .agg({'event_id': 'count', 'user_id': 'nunique'})
    .rename(columns={'event_id': 'total_events', 'user_id': 'unique_users'})
    .sort_values('total_events', ascending=False))

print(event_dist)

# 3. Country Statistics
print("\n3️⃣  Country Statistics...")
country_stats = (df_all
    .groupby('country')
    .agg({
        'event_id': 'count',
        'user_id': 'nunique',
        'value': 'sum'
    })
    .rename(columns={'event_id': 'events', 'user_id': 'users', 'value': 'total_value'})
    .sort_values('events', ascending=False))

print(country_stats)

# 4. Device Type Analysis
print("\n4️⃣  Device Type Analysis...")
if 'device_type' in df_all.columns:
    device_stats = (df_all
        .groupby('device_type')
        .agg({'event_id': 'count', 'user_id': 'nunique'})
        .rename(columns={'event_id': 'events', 'user_id': 'users'})
        .sort_values('events', ascending=False))
    print(device_stats)

# --- WRITE RESULTS ---

print("\n" + "="*60)
print("  💾 WRITING RESULTS TO MINIO")
print("="*60)

# Write daily metrics
print("\n📝 Writing daily metrics...")
daily_metrics_buffer = BytesIO()
daily_metrics.to_parquet(daily_metrics_buffer, engine='pyarrow', compression='snappy')
daily_metrics_buffer.seek(0)

client.put_object(
    minio_config['bucket'],
    f"batch_results/daily_metrics_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet",
    data=daily_metrics_buffer,
    length=len(daily_metrics_buffer.getvalue()),
    content_type='application/octet-stream'
)
print("✅ Daily metrics written")

# Write event distribution
print("📝 Writing event distribution...")
event_dist_buffer = BytesIO()
event_dist.to_parquet(event_dist_buffer, engine='pyarrow', compression='snappy')
event_dist_buffer.seek(0)

client.put_object(
    minio_config['bucket'],
    f"batch_results/event_distribution_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet",
    data=event_dist_buffer,
    length=len(event_dist_buffer.getvalue()),
    content_type='application/octet-stream'
)
print("✅ Event distribution written")

# Write country stats
print("📝 Writing country statistics...")
country_buffer = BytesIO()
country_stats.to_parquet(country_buffer, engine='pyarrow', compression='snappy')
country_buffer.seek(0)

client.put_object(
    minio_config['bucket'],
    f"batch_results/country_stats_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet",
    data=country_buffer,
    length=len(country_buffer.getvalue()),
    content_type='application/octet-stream'
)
print("✅ Country statistics written")

# Summary
print("\n" + "="*60)
print("  ✅ BATCH JOB COMPLETED SUCCESSFULLY")
print("="*60)
print(f"\n📊 Summary:")
print(f"  • Total events processed: {total_records:,}")
print(f"  • Daily aggregations: {len(daily_metrics)}")
print(f"  • Event types: {len(event_dist)}")
print(f"  • Countries: {len(country_stats)}")
print(f"  • Date range: {df_all['date'].min()} to {df_all['date'].max()}")
print(f"\n📁 Results written to: {minio_config['bucket']}/batch_results/")
print("\n🌐 View results in MinIO Console: http://localhost:9001")
print("="*60 + "\n")
