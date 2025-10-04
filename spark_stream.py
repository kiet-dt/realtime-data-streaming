import logging
import traceback
from datetime import datetime
from cassandra.auth import PlainTextAuthProvider
from cassandra.cluster import Cluster
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

def create_spark_connection():
    spark_conn = None

    try:
        spark_conn = SparkSession.builder \
                    .appName("Spark Streaming") \
                    .config('spark.cassandra.connection.host','cassandra') \
                    .config("spark.cassandra.connection.port", "9042") \
                    .getOrCreate()

        spark_conn.sparkContext.setLogLevel('ERROR')
        logging.info('Spark connected successfully')
    except Exception as e:
        logging.error(f'Could not connect to Spark. Error: {e}')

    return spark_conn

def connect_to_kafka(spark_conn):
    spark_df = None
    try:
        spark_df = spark_conn.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers","broker:29092") \
            .option("subscribe","user_created") \
            .load()

        logging.info('Kafka connected successfully')

    except Exception as e:
        logging.error(f'Could not connect to Kafka. Error: {e}')

    return spark_df

def create_df_from_kafka(spark_df):
    schema = StructType([
        StructField('user_id', StringType(), False),
        StructField('first_name', StringType(), True),
        StructField('last_name', StringType(), True),
        StructField('gender', StringType(), True),
        StructField('address', StringType(), True),
        StructField('postcode', StringType(), True),
        StructField('email', StringType(), True),
        StructField('username', StringType(), True),
        StructField('phone', StringType(), True),
        StructField('picture', StringType(), True),
    ])

    select_expr = spark_df.selectExpr("CAST(value as STRING)") \
                          .select(from_json(col('value'), schema).alias("data")) \
                          .select("data.*")

    print(select_expr)

    return select_expr

def create_cassandra_connection():
    try:

        cluster = Cluster(['cassandra'], port=9042)
        cassandra_session = cluster.connect()
        logging.info('Cassandra connected successfully')
        return cassandra_session
    except Exception as e:
        logging.error(f'Could not connect to Cassandra. Error: {e}')
        traceback.print_exc()
        return None

def create_keyspace(cassandra_session):
    cassandra_session.execute("""
            CREATE KEYSPACE IF NOT EXISTS spark_streams
            WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'};
        """)

    print("Keyspace created successfully!")

def create_table(cassandra_session):
    cassandra_session.execute("""
    CREATE TABLE IF NOT EXISTS spark_streams.created_users (
        user_id TEXT PRIMARY KEY,
        first_name TEXT,
        last_name TEXT,
        gender TEXT,
        address TEXT,
        postcode TEXT,
        email TEXT,
        username TEXT,
        phone TEXT,
        picture TEXT);
    """)

    print("Table created successfully!")

if __name__ == '__main__':
    #create spark connection
    spark_conn = create_spark_connection()

    if spark_conn is not None:
        #connect to kafka with spark connection
        spark_df = connect_to_kafka(spark_conn)

        df = create_df_from_kafka(spark_df)

        #create cassandra session
        cassandra_session = create_cassandra_connection()

        if cassandra_session is not None:
            create_keyspace(cassandra_session)
            create_table(cassandra_session)
            # insert_data(cassandra_session)

            streaming_query = df.writeStream.format("org.apache.spark.sql.cassandra") \
                                            .option("checkpointLocation", "/tmp/checkpoint") \
                                            .option('keyspace', 'spark_streams') \
                                            .option('table', 'created_users') \
                                            .start()

            streaming_query.awaitTermination()
