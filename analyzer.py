import os
import sqlite3
import pandas as pd

# Fix for Windows PySpark "winutils.exe not found" error
hadoop_path = os.path.join(os.getcwd(), 'hadoop')
if os.name == 'nt' and os.path.exists(hadoop_path):
    os.environ['HADOOP_HOME'] = hadoop_path

# Fix for Windows PySpark BlockManager NullPointerException
os.environ['SPARK_LOCAL_IP'] = '127.0.0.1'
os.environ['SPARK_LOCAL_HOSTNAME'] = '127.0.0.1'
os.environ['PYSPARK_PYTHON'] = 'python'
os.environ['PYSPARK_DRIVER_PYTHON'] = 'python'

# Add hadoop bin to PATH so hadoop.dll is found
hadoop_bin = os.path.join(hadoop_path, 'bin')
if os.path.exists(hadoop_bin):
    os.environ['PATH'] = hadoop_bin + os.pathsep + os.environ.get('PATH', '')

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, count, desc
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

# Required configuration for Kafka Integration
os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell'

# Database configuration
DB_PATH = 'logs_analytics.db'

def setup_database():
    """Create the SQLite database and tables if they don't exist."""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    
    # Table for Status Code counts
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS status_counts (
            status_code INTEGER PRIMARY KEY,
            count INTEGER
        )
    ''')
    
    # Table for URL counts
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS url_counts (
            url TEXT PRIMARY KEY,
            count INTEGER
        )
    ''')
    

    
    conn.commit()
    conn.close()

def write_to_sqlite(df, epoch_id, table_name, primary_key):
    """Write micro-batch to SQLite."""
    # Convert Spark DataFrame to Pandas DataFrame for easier SQLite insertion
    pandas_df = df.toPandas()
    if pandas_df.empty:
        return

    # Convert Timestamp columns to strings for SQLite compatibility
    for col in pandas_df.select_dtypes(include=['datetime64[ns]', 'datetime64']).columns:
        pandas_df[col] = pandas_df[col].astype(str)
    
    conn = sqlite3.connect(DB_PATH)
    try:
        # We use iterrows to do simple upserts (insert or replace)
        for _, row in pandas_df.iterrows():
            columns = ', '.join(row.index)
            placeholders = ', '.join(['?'] * len(row))
            sql = f'INSERT OR REPLACE INTO {table_name} ({columns}) VALUES ({placeholders})'
            conn.execute(sql, tuple(row))
        conn.commit()
    except Exception as e:
        print(f"Error writing to SQLite table {table_name}: {e}")
    finally:
        conn.close()

def clear_checkpoints():
    """Remove stale checkpoints that can block streaming queries from restarting."""
    import shutil
    checkpoint_dir = 'checkpoints'
    if os.path.exists(checkpoint_dir):
        shutil.rmtree(checkpoint_dir)
        print("[Analyzer] Cleared stale checkpoints.")

def main():
    clear_checkpoints()
    setup_database()
    
    spark = SparkSession.builder \
        .appName("WebsiteLogAnalyzer") \
        .config("spark.sql.shuffle.partitions", "1") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .config("spark.ui.enabled", "false") \
        .config("spark.sql.streaming.pollingDelay", "10") \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("ERROR")

    # Define the schema of the incoming JSON logs
    schema = StructType([
        StructField("timestamp", TimestampType(), True),
        StructField("ip_address", StringType(), True),
        StructField("method", StringType(), True),
        StructField("url", StringType(), True),
        StructField("status_code", IntegerType(), True),
        StructField("response_time_ms", IntegerType(), True),
        StructField("user_agent", StringType(), True)
    ])

    print("[Analyzer] Connecting to Kafka...")
    # Read stream from Kafka with optimized connection settings
    df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "website_logs") \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .option("kafka.metadata.max.age.ms", "1000") \
        .option("maxOffsetsPerTrigger", "1000") \
        .load()

    # The value is binary, cast to string and parse JSON
    json_df = df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    # 1. Aggregation: Count by Status Code
    status_counts_df = json_df.groupBy("status_code").count()
    
    # 2. Aggregation: Count by URL
    url_counts_df = json_df.groupBy("url").count()
    


    print("Starting Streaming Queries...")

    # Write streams to SQLite via foreachBatch
    query1 = status_counts_df.writeStream \
        .outputMode("complete") \
        .trigger(processingTime='1 second') \
        .option("checkpointLocation", "checkpoints/status_counts") \
        .foreachBatch(lambda df, epoch_id: write_to_sqlite(df, epoch_id, "status_counts", "status_code")) \
        .start()

    query2 = url_counts_df.writeStream \
        .outputMode("complete") \
        .trigger(processingTime='1 second') \
        .option("checkpointLocation", "checkpoints/url_counts") \
        .foreachBatch(lambda df, epoch_id: write_to_sqlite(df, epoch_id, "url_counts", "url")) \
        .start()



    # Await termination
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
