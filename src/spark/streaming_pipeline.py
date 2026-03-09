"""
Spark Structured Streaming Pipeline
Processes events from Kafka in real-time with watermarking and windowed aggregations.
"""
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count, avg, sum as spark_sum,
    current_timestamp, expr, when, lit
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
import yaml
import logging
from pathlib import Path

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class StreamingPipeline:
    def __init__(self, config_path: str):
        with open(config_path, 'r') as f:
            self.config = yaml.safe_load(f)
        
        self.spark = self._create_spark_session()
        self.schema = self._define_schema()
        
    def _create_spark_session(self):
        """Create Spark session with Kafka and S3A integration"""
        minio_config = self.config.get('minio', {})
        
        builder = (SparkSession.builder
                .appName(self.config['spark']['app_name'])
                .master(self.config['spark']['master'])
                .config("spark.jars.packages", 
                        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                        "org.apache.hadoop:hadoop-aws:3.3.4,"
                        "com.amazonaws:aws-java-sdk-bundle:1.12.262")
                .config("spark.sql.streaming.checkpointLocation", 
                        self.config['spark']['streaming']['checkpoint_location']))
        
        # Configure S3A for MinIO if available
        if minio_config:
            builder = (builder
                .config("spark.hadoop.fs.s3a.endpoint", f"http://{minio_config['endpoint']}")
                .config("spark.hadoop.fs.s3a.access.key", minio_config['access_key'])
                .config("spark.hadoop.fs.s3a.secret.key", minio_config['secret_key'])
                .config("spark.hadoop.fs.s3a.path.style.access", "true")
                .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
                .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false"))
        
        return builder.getOrCreate()
    
    def _define_schema(self):
        """Define event schema"""
        return StructType([
            StructField("event_id", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("event_type", StringType(), False),
            StructField("timestamp", LongType(), False),
            StructField("page_url", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("device_type", StringType(), True),
            StructField("country", StringType(), True),
            StructField("value", DoubleType(), True)
        ])
    
    def read_from_kafka(self):
        """Read streaming data from Kafka"""
        kafka_config = self.config['kafka']
        
        return (self.spark
                .readStream
                .format("kafka")
                .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'])
                .option("subscribe", kafka_config['topics']['events'])
                .option("startingOffsets", "latest")
                .option("failOnDataLoss", "false")
                .load())
    
    def enrich_and_transform(self, df):
        """
        Enrich and transform raw events:
        - Parse JSON
        - Convert timestamps
        - Add derived fields
        - Filter invalid records
        """
        # Parse JSON and extract fields
        parsed_df = (df
                     .selectExpr("CAST(value AS STRING) as json_value")
                     .select(from_json(col("json_value"), self.schema).alias("data"))
                     .select("data.*"))
        
        # Add enrichment and transformations
        enriched_df = (parsed_df
                       .withColumn("event_timestamp", 
                                   to_timestamp(col("timestamp") / 1000))
                       .withColumn("processing_timestamp", current_timestamp())
                       .withColumn("date", expr("date(event_timestamp)"))
                       .withColumn("hour", expr("hour(event_timestamp)"))
                       .withColumn("is_mobile", 
                                   when(col("device_type").isin(["mobile", "tablet"]), True)
                                   .otherwise(False))
                       .withColumn("value_category",
                                   when(col("value") < 10, "low")
                                   .when(col("value") < 50, "medium")
                                   .otherwise("high")))
        
        # Filter out invalid records
        valid_df = enriched_df.filter(
            (col("event_id").isNotNull()) &
            (col("user_id").isNotNull()) &
            (col("event_timestamp").isNotNull())
        )
        
        return valid_df
    
    def aggregate_metrics(self, df):
        """
        Compute windowed aggregations:
        - Event counts by type
        - Average values
        - User activity metrics
        """
        return (df
                .withWatermark("event_timestamp", "10 minutes")
                .groupBy(
                    window(col("event_timestamp"), "5 minutes", "1 minute"),
                    col("event_type"),
                    col("country")
                )
                .agg(
                    count("*").alias("event_count"),
                    avg("value").alias("avg_value"),
                    spark_sum("value").alias("total_value"),
                    expr("approx_count_distinct(user_id)").alias("unique_users")
                )
                .select(
                    col("window.start").alias("window_start"),
                    col("window.end").alias("window_end"),
                    col("event_type"),
                    col("country"),
                    col("event_count"),
                    col("avg_value"),
                    col("total_value"),
                    col("unique_users")
                ))
    
    def write_to_storage(self, df, output_path: str, mode: str = "append"):
        """Write aggregated data to Parquet with partitioning"""
        storage_config = self.config['pipeline']['storage']
        
        query = (df
                 .writeStream
                 .outputMode(mode)
                 .format("parquet")
                 .option("path", output_path)
                 .option("compression", storage_config['compression'])
                 .option("checkpointLocation", 
                         f"{self.config['spark']['streaming']['checkpoint_location']}/parquet")
                 .trigger(processingTime=self.config['spark']['streaming']['trigger_interval'])
                 .start())
        
        return query
    
    def write_to_kafka(self, df, topic: str):
        """Write enriched data back to Kafka"""
        kafka_config = self.config['kafka']
        
        # Convert dataframe to JSON for Kafka
        json_df = df.selectExpr("to_json(struct(*)) AS value")
        
        query = (json_df
                 .writeStream
                 .format("kafka")
                 .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'])
                 .option("topic", topic)
                 .option("checkpointLocation",
                         f"{self.config['spark']['streaming']['checkpoint_location']}/kafka")
                 .trigger(processingTime=self.config['spark']['streaming']['trigger_interval'])
                 .start())
        
        return query
    
    def run(self):
        """Execute the complete streaming pipeline"""
        logger.info("Starting streaming pipeline...")
        
        # Read from Kafka
        raw_stream = self.read_from_kafka()
        
        # Enrich and transform
        enriched_stream = self.enrich_and_transform(raw_stream)
        
        # Write enriched data back to Kafka
        enriched_query = self.write_to_kafka(
            enriched_stream, 
            self.config['kafka']['topics']['enriched']
        )
        
        # Compute aggregations
        aggregated_stream = self.aggregate_metrics(enriched_stream)
        
        # Write to storage
        storage_query = self.write_to_storage(
            aggregated_stream,
            "s3a://analytics-data/aggregated/"
        )
        
        # Console output for monitoring (optional)
        console_query = (aggregated_stream
                         .writeStream
                         .outputMode("update")
                         .format("console")
                         .option("truncate", "false")
                         .trigger(processingTime="30 seconds")
                         .start())
        
        logger.info("Streaming pipeline started successfully")
        
        # Wait for termination
        self.spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    config_path = os.path.join(
        Path(__file__).parent.parent.parent, 
        "config", 
        "pipeline_config.yaml"
    )
    
    pipeline = StreamingPipeline(config_path)
    pipeline.run()
