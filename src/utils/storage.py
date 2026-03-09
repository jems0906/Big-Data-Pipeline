"""
Storage Manager - Handles interactions with S3-compatible storage (MinIO)
"""
import os
from typing import List, Dict, Optional
from minio import Minio
from minio.error import S3Error
import pandas as pd
from io import BytesIO
import logging

logger = logging.getLogger(__name__)


class StorageManager:
    """Manages storage operations with MinIO/S3"""
    
    def __init__(self, endpoint: str, access_key: str, secret_key: str, 
                 bucket: str, secure: bool = False):
        self.client = Minio(
            endpoint,
            access_key=access_key,
            secret_key=secret_key,
            secure=secure
        )
        self.bucket = bucket
        self._ensure_bucket_exists()
    
    def _ensure_bucket_exists(self):
        """Create bucket if it doesn't exist"""
        try:
            if not self.client.bucket_exists(self.bucket):
                self.client.make_bucket(self.bucket)
                logger.info(f"Created bucket: {self.bucket}")
        except S3Error as e:
            logger.error(f"Error checking/creating bucket: {e}")
            raise
    
    def upload_file(self, local_path: str, object_name: str) -> bool:
        """Upload a file to storage"""
        try:
            self.client.fput_object(self.bucket, object_name, local_path)
            logger.info(f"Uploaded {local_path} to {object_name}")
            return True
        except S3Error as e:
            logger.error(f"Failed to upload {local_path}: {e}")
            return False
    
    def upload_dataframe(self, df: pd.DataFrame, object_name: str, 
                        format: str = "parquet") -> bool:
        """Upload a pandas DataFrame to storage"""
        try:
            buffer = BytesIO()
            
            if format == "parquet":
                df.to_parquet(buffer, compression='snappy')
            elif format == "csv":
                df.to_csv(buffer, index=False)
            else:
                raise ValueError(f"Unsupported format: {format}")
            
            buffer.seek(0)
            self.client.put_object(
                self.bucket,
                object_name,
                buffer,
                length=buffer.getbuffer().nbytes
            )
            logger.info(f"Uploaded dataframe to {object_name}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to upload dataframe: {e}")
            return False
    
    def download_file(self, object_name: str, local_path: str) -> bool:
        """Download a file from storage"""
        try:
            self.client.fget_object(self.bucket, object_name, local_path)
            logger.info(f"Downloaded {object_name} to {local_path}")
            return True
        except S3Error as e:
            logger.error(f"Failed to download {object_name}: {e}")
            return False
    
    def read_parquet(self, object_name: str) -> Optional[pd.DataFrame]:
        """Read a Parquet file from storage into DataFrame"""
        try:
            response = self.client.get_object(self.bucket, object_name)
            df = pd.read_parquet(BytesIO(response.read()))
            return df
        except Exception as e:
            logger.error(f"Failed to read parquet {object_name}: {e}")
            return None
    
    def list_objects(self, prefix: str = "") -> List[str]:
        """List objects in bucket with given prefix"""
        try:
            objects = self.client.list_objects(self.bucket, prefix=prefix, recursive=True)
            return [obj.object_name for obj in objects]
        except S3Error as e:
            logger.error(f"Failed to list objects: {e}")
            return []
    
    def delete_object(self, object_name: str) -> bool:
        """Delete an object from storage"""
        try:
            self.client.remove_object(self.bucket, object_name)
            logger.info(f"Deleted {object_name}")
            return True
        except S3Error as e:
            logger.error(f"Failed to delete {object_name}: {e}")
            return False
    
    def get_object_stats(self, object_name: str) -> Optional[Dict]:
        """Get statistics about an object"""
        try:
            stat = self.client.stat_object(self.bucket, object_name)
            return {
                "size": stat.size,
                "last_modified": stat.last_modified,
                "etag": stat.etag,
                "content_type": stat.content_type
            }
        except S3Error as e:
            logger.error(f"Failed to get stats for {object_name}: {e}")
            return None


def create_storage_manager(config: Dict) -> StorageManager:
    """Factory function to create storage manager from config"""
    minio_config = config['minio']
    return StorageManager(
        endpoint=minio_config['endpoint'],
        access_key=minio_config['access_key'],
        secret_key=minio_config['secret_key'],
        bucket=minio_config['bucket'],
        secure=minio_config['secure']
    )
