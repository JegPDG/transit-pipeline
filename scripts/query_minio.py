import duckdb

con = duckdb.connect()   # in-memory database, nothing saved
con.sql("SELECT 42 AS answer").show()

con.sql("INSTALL httpfs")
con.sql("LOAD httpfs")
con.sql("""
    SET s3_endpoint='localhost:9000';
    SET s3_access_key_id='minioadmin';
    SET s3_secret_access_key='minioadmin';
    SET s3_use_ssl=false;
    SET s3_url_style='path';
""")

con.sql("""
    SELECT count(*) AS total_rows
    FROM read_parquet('s3://raw/vehicle_positions/**/*.parquet', hive_partitioning=true)
""").show()

# Describe the table
# con.sql("""
#     DESCRIBE SELECT *
#     FROM read_parquet('s3://raw/vehicle_positions/**/*.parquet', hive_partitioning=true)
# """).show()


# All columns and the first 10
con.sql("""
    SELECT *
    FROM read_parquet('s3://raw/vehicle_positions/**/*.parquet', hive_partitioning=true)
    LIMIT 10
""").show()

# Count Vehicles
# con.sql("""
#     SELECT COUNT(DISTINCT vehicle_id)
#     FROM read_parquet('s3://raw/vehicle_positions/**/*.parquet', hive_partitioning=true)    
# """).show()

# One row per vehicle per minute
# con.sql("""
#     SELECT vehicle_id,
#         timestamp,
#         ROW_NUMBER() OVER (
#             PARTITION BY vehicle_id
#             ORDER BY timestamp DESC
#         ) AS now_num
#     FROM read_parquet('s3://raw/vehicle_positions/**/*.parquet', hive_partitioning=true)
    
# """).show()

#  Dedup
con.sql("""
    SELECT vehicle_id, timestamp, COUNT(*)
    FROM read_parquet('s3://raw/vehicle_positions/**/*.parquet', hive_partitioning=true)
    GROUP BY vehicle_id, timestamp

""").show()

# deup 2
con.sql("""
    SELECT vehicle_id, timestamp, COUNT(*) AS copies
    FROM read_parquet('s3://raw/vehicle_positions/**/*.parquet', hive_partitioning=true)
    GROUP BY vehicle_id, timestamp
    HAVING COUNT(*) > 1
    ORDER BY copies DESC
    LIMIT 20

""").show()

con.sql("""
    WITH ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY vehicle_id, timestamp
            ORDER BY hour DESC
        ) AS rn
    FROM read_parquet('s3://raw/vehicle_positions/**/*.parquet', hive_partitioning=true)
    )
    SELECT * FROM ranked WHERE rn = 1
""").show()