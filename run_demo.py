# run_demo.py (for repo - no real credentials)
from src.loader import RedshiftS3Loader

loader = RedshiftS3Loader(
    host="your-cluster.xxxx.us-east-1.redshift.amazonaws.com",
    port=5439,
    dbname="dev",
    user="your_user",
    password="your_password",
    iam_role="arn:aws:iam::ACCOUNT_ID:role/YourRedshiftRole",
)

# Direct load
result = loader.load(
    s3_path="s3://your-bucket/pricing-events/sample_data.csv",
    target_table="public.fact_pricing_events",
    file_format="csv",
)
print(f"Direct load: {result}")

# Upsert load (deduplicates by event_id)
result = loader.load(
    s3_path="s3://your-bucket/pricing-events/sample_data.csv",
    target_table="public.fact_pricing_events",
    file_format="csv",
    primary_key="event_id",
)
print(f"Upsert load: {result}")