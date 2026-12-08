import os
from confluent_kafka import Consumer, KafkaError, KafkaException
from dotenv import load_dotenv
import pyarrow.fs as pafs
import pyarrow as pa
import pyarrow.parquet as pq

import sys
import json
import time
from datetime import datetime, timezone

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP")
TOPIC = os.getenv("TOPIC")
GROUP_ID = os.getenv("GROUP_ID")

S3_ENDPOINT = os.getenv("S3_ENDPOINT")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY")
S3_BUCKET = os.getenv("S3_BUCKET")

BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))
FLUSH_SECONDS = int(os.getenv("FLUSH_SECONDS", "60"))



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

  return consumer


def get_filesystem():

  minio_fs = pafs.S3FileSystem(
    access_key=S3_ACCESS_KEY,
    secret_key=S3_SECRET_KEY,
    endpoint_override=S3_ENDPOINT,  # Your MinIO server IP/domain and port
    scheme="http",                        # Use "http" if MinIO doesn't have an SSL cert configured
  )

  return minio_fs
  # info = minio_fs.get_file_info("public-transit")
  # print(info)


def write_batch(records, fs):

  # Table from records 
  SCHEMA = pa.schema([
    pa.field("entity_id", pa.string()),

    pa.field("vehicle_id", pa.string()),
    pa.field("vehicle_label", pa.string()),

    pa.field("trip_id", pa.string()),
    pa.field("trip_start_time", pa.string()),
    pa.field("trip_start_date", pa.string()),
    pa.field("trip_schedule_relationship", pa.int32()),
    pa.field("trip_route_id", pa.string()),
    pa.field("trip_direction_id", pa.int32()),

    pa.field("position_latitude", pa.float64()),
    pa.field("position_longitude", pa.float64()),
    pa.field("position_bearing", pa.float64()),

    pa.field("current_stop_sequence", pa.int32()),
    pa.field("current_status", pa.int32()),
    pa.field("timestamp", pa.int64()),
    pa.field("stop_id", pa.string()),

    pa.field("occupancy_status", pa.int32()),
    pa.field("occupancy_percentage", pa.int32()),
  ])


  table = pa.Table.from_pylist(records, schema=SCHEMA)

  # Create a date and time 
  date_now = datetime.now(timezone.utc)
  day_now = date_now.strftime("%Y-%m-%d")
  hour_now = date_now.strftime("%H")

  num_rows = table.num_rows
  table = table.append_column("date", pa.array([day_now] * num_rows, type=pa.string()))
  table = table.append_column("hour", pa.array([hour_now] * num_rows, type=pa.string()))


  pq.write_to_dataset(
    table,
    root_path=f"{S3_BUCKET}/vehicle_positions",
    partition_cols=["date", "hour"],
    filesystem= fs,
    existing_data_behavior="overwrite_or_ignore",
    # allow_bucket_creation=True,
  )


  print(f"datetime: {date_now}, day: {day_now}, time:{hour_now}")


def main():
  consumer = get_consumer()

  fs = get_filesystem()

  buffer = []
  last_flush = time.time()

  try:
    while True:
        # TODO:
        msg = consumer.poll(1.0)
        if msg is not None:
           if msg.error():
              print(msg.error())
              # continue
           
           else:
              message = json.loads(msg.value())
              buffer.append(message)

        size_reached = len(buffer) >= BATCH_SIZE
        time_reached = time.time() - last_flush >= FLUSH_SECONDS

        if buffer and  (size_reached or time_reached):
          print(f"would write {len(buffer)} records")   # write_batch goes here later
          print("Reached Flushing")
          write_batch(buffer, fs)
          consumer.commit(asynchronous=False) 
          buffer = []
          last_flush = time.time()

        # raise NotImplementedError
    
  except KeyboardInterrupt:
      pass
  
  finally:
      # TODO: what should happen to anything still sitting in `buffer`
      # when the loop exits (e.g. you hit Ctrl+C)? Should it be written
      # before the program exits, or is it safe to just drop it?
      print("Closing consumer")
      consumer.close()

if __name__ == "__main__":
    main()
  