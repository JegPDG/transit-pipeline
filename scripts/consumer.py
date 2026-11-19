import os
from confluent_kafka import Consumer, KafkaError, KafkaException
from dotenv import load_dotenv
import pyarrow.fs as pafs
import pyarrow as pa
import sys
import json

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

  records = []

  print(f"Subscribed to topics: {topics}. Waiting for messages...")

  try:
    while True:
      # 4. Poll for new messages (timeout in seconds)
      msg = consumer.poll(timeout=1.0)
      
      if msg is None:
        continue
      
      if msg.error():
        if msg.error().code() == KafkaError._PARTITION_EOF:
            # End of partition event (not a hard error)
            sys.stderr.write(f'%% {msg.topic()} [{msg.partition()}] reached end at offset {msg.offset()}\n')
        elif msg.error():
            raise KafkaException(msg.error())
      else:
        # 5. Process the message
        key = msg.key().decode('utf-8') if msg.key() else None
        value = msg.value().decode('utf-8') if msg.value() else None
        print(f"Received message: Key={key}, Value={value} from Partition={msg.partition()}")

      record = json.loads(msg.value())   # JSON string -> dict
      records.append(record)   

  except KeyboardInterrupt:
      print("\nAborted by user.")
      
  finally:
      # 6. Close the consumer down cleanly to trigger a rebalance immediately
      print("Closing consumer...")
      consumer.close()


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


def write_batch(records):

  # Table from records 
  table = pa.Table.from_pylist(records)


  




  