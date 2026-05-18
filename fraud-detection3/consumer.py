import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"

import json
import pickle
import pandas as pd
import logging
import requests
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, DoubleType, IntegerType, StringType
from colorama import init, Fore, Style

# Initialize colorama
init(autoreset=True)

# Set up logging
logging.basicConfig(level=logging.ERROR) # Suppress spark info logs

KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'transactions'
MODEL_PATH = 'model.pkl'

# Load the trained scikit-learn model
try:
    with open(MODEL_PATH, 'rb') as file:
        model = pickle.load(file)
    print(Fore.GREEN + f"Successfully loaded model from {MODEL_PATH}")
except Exception as e:
    print(Fore.RED + f"Failed to load model from {MODEL_PATH}. Error: {e}")
    print(Fore.YELLOW + "Please run train_model.py first.")
    exit(1)

def process_batch(df, epoch_id):
    """
    Function to process each micro-batch.
    Converts PySpark DataFrame to Pandas and predicts using sklearn.
    """
    # Convert batch to Pandas DataFrame
    pdf = df.toPandas()
    
    if pdf.empty:
        return
        
    # Extract features for prediction
    features = pdf[['amount', 'frequency']]
    
    # Predict fraud and calculate confidence percentage
    try:
        predictions = model.predict(features)
        probabilities = model.predict_proba(features)
        
        pdf['prediction'] = predictions
        
        # Display the results
        for index, row in pdf.iterrows():
            pred_label = "FRAUD" if row['prediction'] == 1 else "NOT FRAUD"
            
            # Confidence is the max probability percentage
            confidence = max(probabilities[index]) * 100
            
            color = Fore.RED if pred_label == "FRAUD" else Fore.GREEN
            
            print(color + "=" * 30)
            print(color + f"Time       : {row['time']}")
            print(color + f"Amount     : {row['amount']}")
            print(color + f"Frequency  : {row['frequency']}")
            print(color + f"Prediction : {pred_label}")
            print(color + f"Confidence : {confidence:.0f}%")
            print(color + "=" * 30)
            
            # Send prediction to Flask Dashboard
            try:
                payload = {
                    "time": str(row['time']),
                    "amount": float(row['amount']),
                    "frequency": int(row['frequency']),
                    "prediction": pred_label,
                    "confidence": f"{confidence:.0f}%"
                }
                requests.post('http://localhost:5050/api/add_transaction', json=payload)
            except Exception as e:
                print(Fore.RED + f"Failed to send data to dashboard: {e}")
            
    except Exception as e:
        print(Fore.RED + f"Error during prediction in batch {epoch_id}: {e}")

def main():
    print(Fore.CYAN + "Initializing Spark Session...")
    spark = SparkSession.builder \
        .appName("FraudDetectionConsumer") \
        .getOrCreate()
        
    # Suppress verbose Spark logging in console
    spark.sparkContext.setLogLevel("ERROR")

    # Define the schema of the incoming JSON data
    schema = StructType([
        StructField("amount", DoubleType(), True),
        StructField("frequency", IntegerType(), True),
        StructField("time", StringType(), True)
    ])

    print(Fore.CYAN + f"Connecting to Kafka topic '{TOPIC_NAME}' at {KAFKA_BROKER}...")
    
    try:
        # Read stream from Kafka
        df = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BROKER) \
            .option("subscribe", TOPIC_NAME) \
            .option("startingOffsets", "latest") \
            .load()

        # Convert the value column from Kafka into string, then parse JSON
        parsed_df = df.selectExpr("CAST(value AS STRING)") \
            .select(from_json(col("value"), schema).alias("data")) \
            .select("data.*")

        print(Fore.GREEN + "Started reading stream. Waiting for data...")

        # Write stream using foreachBatch
        query = parsed_df \
            .writeStream \
            .foreachBatch(process_batch) \
            .start()

        query.awaitTermination()
        
    except Exception as e:
        print(Fore.RED + f"Error in Spark Streaming: {e}")

if __name__ == '__main__':
    main()
