import os
from confluent_kafka import Consumer
from dotenv import load_dotenv
import pyarrow.fs as pafs

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP")
TOPIC = os.getenv("TOPIC")
GROUP_ID = os.getenv("GROUP_ID")

S3_ENDPOINT = os.getenv("S3_ENDPOINT")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY")
S3_BUCKET = os.getenv("S3_BUCKET")
TOPIC = os.getenv("TOPIC")


def get_consumer():

  config = {
    # The host/port of your Kafka broker(s)
    'bootstrap.servers': KAFKA_BOOTSTRAP, 
    
    # Identifies the consumer group this client belongs to
    'group.id': GROUP_ID,
    
    # What to do when there is no initial offset (earliest reads from the beginning)
    'auto.offset.reset': 'earliest',
    
    # Automatically commit offsets periodically
    'enable.auto.commit': False
  }

  consumer = Consumer(config)

  topics = [TOPIC]

  consumer.subscribe(topics)

  print(f"Subscribed to topics: {topics}. Waiting for messages...")

# get_consumer()




s3 = pafs.S3FileSystem(region="us-east-1")

def get_filesystem():

  minio_fs = pafs.S3FileSystem(
    access_key=S3_ACCESS_KEY,
    secret_key=S3_SECRET_KEY,
    endpoint_override=S3_ENDPOINT,  # Your MinIO server IP/domain and port
    scheme="http",                        # Use "http" if MinIO doesn't have an SSL cert configured
  )

  info = minio_fs.get_file_info("public-transit")
  print(info)

get_filesystem()






  