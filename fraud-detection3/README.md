# Real-Time AI Fraud Detection System

A complete real-time machine learning pipeline that simulates a banking fraud detection system. It generates synthetic transactions, pushes them through a Kafka stream, processes them in real-time using PySpark, predicts fraud with a Scikit-Learn model, and visualizes the results on a modern Flask dashboard.

## Architecture

1. **Kafka Producer**: Simulates streaming transactions (auto-generated or manual).
2. **Kafka Broker**: Topic `transactions` to queue messages.
3. **Spark Structured Streaming**: Consumes from Kafka, parses JSON, batches data.
4. **Scikit-Learn**: Evaluates the incoming transaction batch using a trained `RandomForestClassifier`.
5. **Flask Dashboard**: Offers a manual prediction form and displays a beautiful transaction history interface.

## Prerequisites & Installation

### 1. Requirements
Ensure you have Python 3.8+ installed. It is recommended to use a virtual environment.
Install the python dependencies:
```bash
pip install -r requirements.txt
```

### 2. Kafka Setup (Windows)
You need to have Apache Kafka running locally on `localhost:9092`.
1. Download and extract Kafka.
2. Start Zookeeper:
   ```cmd
   bin\windows\zookeeper-server-start.bat config\zookeeper.properties
   ```
3. Start Kafka:
   ```cmd
   bin\windows\kafka-server-start.bat config\server.properties
   ```
4. Create the `transactions` topic:
   ```cmd
   bin\windows\kafka-topics.bat --create --topic transactions --bootstrap-server localhost:9092
   ```

### 3. Spark Setup (Windows)
If running on Windows, you will need Hadoop `winutils.exe` and `hadoop.dll` correctly placed in your `HADOOP_HOME/bin` directory, and the `HADOOP_HOME` environment variable configured.

## Execution Steps

**Step 1: Train the Machine Learning Model**
Generate synthetic data and train the `RandomForestClassifier`.
```bash
python train_model.py
```
*This will create `model.pkl` in your project root.*

**Step 2: Start the Web Dashboard**
Launch the Flask web interface.
```bash
python app.py
```
*Open `http://localhost:5000` in your web browser to see the UI.*

**Step 3: Start the Spark Consumer**
To read the Kafka stream using PySpark, we must submit it with the Spark SQL Kafka package. Run the following command:
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 consumer.py
```

**Step 4: Start the Kafka Producer**
Start generating transactions and sending them to Kafka.
```bash
python producer.py
```
*You can choose to auto-generate streaming messages or input them manually.*

## Example Console Output
When the producer runs, the consumer console will log:
```text
==============================
Time       : 2026-05-07 14:00:00
Amount     : 9000.0
Frequency  : 15
Prediction : FRAUD
Confidence : 94%
==============================
```
