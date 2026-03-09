"""
Batch Processing Pipeline
Processes historical data in batches for backfilling and batch analytics.
"""
import os
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, count, avg, sum as spark_sum, 
    min as spark_min, max as spark_max, expr, date_trunc
)
import yaml
import logging
from pathlib import Path

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BatchPipeline:
    def __init__(self, config_path: str):
        with open(config_path, 'r') as f:
            self.config = yaml.safe_load(f)
        
        self.spark = self._create_spark_session()
    
    def _create_spark_session(self):
        """Create Spark session for batch processing with S3A support"""
        minio_config = self.config.get('minio', {})
        
        builder = (SparkSession.builder
                .appName(f"{self.config['spark']['app_name']}_Batch")
                .master(self.config['spark']['master'])
                .config("spark.sql.adaptive.enabled", "true")
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
                .config("spark.jars.packages",
                        "org.apache.hadoop:hadoop-aws:3.3.4,"
                        "com.amazonaws:aws-java-sdk-bundle:1.12.262"))
        
        # Configure S3A for MinIO
        if minio_config:
            builder = (builder
                .config("spark.hadoop.fs.s3a.endpoint", f"http://{minio_config['endpoint']}")
                .config("spark.hadoop.fs.s3a.access.key", minio_config['access_key'])
                .config("spark.hadoop.fs.s3a.secret.key", minio_config['secret_key'])
                .config("spark.hadoop.fs.s3a.path.style.access", "true")
                .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
                .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false"))
        
        return builder.getOrCreate()
    
    def read_enriched_data(self, start_date: str, end_date: str):
        """Read enriched data from storage for batch processing"""
        path = "s3a://analytics-data/enriched/"
        
        df = (self.spark.read
              .format("parquet")
              .load(path)
              .filter(
                  (col("date") >= start_date) &
                  (col("date") <= end_date)
              ))
        
        logger.info(f"Loaded {df.count()} records for batch processing")
        return df
    
    def compute_daily_metrics(self, df):
        """Compute daily aggregated metrics"""
        daily_metrics = (df
                         .groupBy(
                             date_trunc("day", col("event_timestamp")).alias("date"),
                             col("event_type"),
                             col("country")
                         )
                         .agg(
                             count("*").alias("total_events"),
                             expr("approx_count_distinct(user_id)").alias("unique_users"),
                             expr("approx_count_distinct(session_id)").alias("unique_sessions"),
                             avg("value").alias("avg_value"),
                             spark_sum("value").alias("total_value"),
                             spark_min("value").alias("min_value"),
                             spark_max("value").alias("max_value")
                         )
                         .orderBy("date", "event_type"))
        
        return daily_metrics
    
    def compute_user_behavior(self, df):
        """Compute user behavior analytics"""
        user_metrics = (df
                        .groupBy("user_id", "date")
                        .agg(
                            count("*").alias("event_count"),
                            expr("approx_count_distinct(session_id)").alias("session_count"),
                            spark_sum("value").alias("total_value"),
                            expr("collect_set(event_type)").alias("event_types"),
                            spark_min("event_timestamp").alias("first_event"),
                            spark_max("event_timestamp").alias("last_event")
                        )
                        .withColumn("session_duration_minutes",
                                    expr("(unix_timestamp(last_event) - unix_timestamp(first_event)) / 60")))
        
        return user_metrics
    
    def compute_funnel_analysis(self, df):
        """Compute conversion funnel metrics"""
        # Define funnel stages
        funnel_stages = ["page_view", "click", "add_to_cart", "purchase"]
        
        funnel_df = df.filter(col("event_type").isin(funnel_stages))
        
        # Count users at each stage
        funnel_metrics = (funnel_df
                          .groupBy("date", "event_type")
                          .agg(expr("approx_count_distinct(user_id)").alias("users"))
                          .orderBy("date", "event_type"))
        
        return funnel_metrics
    
    def detect_anomalies(self, df):
        """Simple anomaly detection based on statistical thresholds"""
        # Calculate statistics for each event type
        stats = (df
                 .groupBy("event_type")
                 .agg(
                     avg("value").alias("mean_value"),
                     expr("stddev(value)").alias("stddev_value")
                 ))
        
        # Join back and flag anomalies (> 3 standard deviations)
        df_with_stats = df.join(stats, "event_type")
        
        anomalies = (df_with_stats
                     .withColumn("zscore",
                                 (col("value") - col("mean_value")) / col("stddev_value"))
                     .filter(expr("abs(zscore) > 3"))
                     .select("event_id", "user_id", "event_type", "value", 
                             "zscore", "event_timestamp")
                     .orderBy(col("zscore").desc()))
        
        return anomalies
    
    def write_results(self, df, output_path: str, partition_cols=None):
        """Write batch results to storage"""
        storage_config = self.config['pipeline']['storage']
        
        writer = (df
                  .write
                  .mode("overwrite")
                  .format(storage_config['format'])
                  .option("compression", storage_config['compression']))
        
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        
        writer.save(output_path)
        logger.info(f"Results written to {output_path}")
    
    def run_batch_job(self, start_date: str, end_date: str):
        """Execute complete batch processing job"""
        logger.info(f"Starting batch job for {start_date} to {end_date}")
        
        # Read data
        df = self.read_enriched_data(start_date, end_date)
        
        # Compute various metrics
        logger.info("Computing daily metrics...")
        daily_metrics = self.compute_daily_metrics(df)
        self.write_results(daily_metrics, "s3a://analytics-data/batch/daily_metrics/")
        
        logger.info("Computing user behavior...")
        user_behavior = self.compute_user_behavior(df)
        self.write_results(user_behavior, "s3a://analytics-data/batch/user_behavior/",
                          partition_cols=["date"])
        
        logger.info("Computing funnel analysis...")
        funnel = self.compute_funnel_analysis(df)
        self.write_results(funnel, "s3a://analytics-data/batch/funnel/")
        
        logger.info("Detecting anomalies...")
        anomalies = self.detect_anomalies(df)
        anomaly_count = anomalies.count()
        
        if anomaly_count > 0:
            logger.warning(f"Found {anomaly_count} anomalies")
            self.write_results(anomalies, "s3a://analytics-data/batch/anomalies/")
        else:
            logger.info("No anomalies detected")
        
        logger.info("Batch job completed successfully")
        
        # Return summary statistics
        return {
            "records_processed": df.count(),
            "daily_metrics_rows": daily_metrics.count(),
            "user_behavior_rows": user_behavior.count(),
            "anomalies_detected": anomaly_count
        }


if __name__ == "__main__":
    config_path = os.path.join(
        Path(__file__).parent.parent.parent,
        "config",
        "pipeline_config.yaml"
    )
    
    # Process yesterday's data
    end_date = datetime.now().date()
    start_date = end_date - timedelta(days=1)
    
    pipeline = BatchPipeline(config_path)
    results = pipeline.run_batch_job(
        start_date.isoformat(),
        end_date.isoformat()
    )
    
    print(f"Batch job results: {results}")
