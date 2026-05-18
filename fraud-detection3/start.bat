@echo off
:: ============================================================
::  FraudShield v2 — One-Click Startup Script
::  Starts Zookeeper, Kafka, Spark Consumer, Producer, and Dashboard
:: ============================================================
setlocal

set KAFKA_HOME=C:\kafka\kafka_2.13-3.7.1
set PROJECT_DIR=%~dp0
set PYTHON=python

echo.
echo  ========================================
echo    AI Fraud Detection Pipeline V2
echo  ========================================
echo.

:: ── Step 0: Clean up old state ───────────────────────────────
echo [0/5] Cleaning up old Kafka/Zookeeper state to prevent startup errors...
rmdir /s /q C:\tmp\zookeeper 2>nul
rmdir /s /q C:\tmp\kafka-logs 2>nul
echo Cleanup complete.
echo.

:: ── Step 1: Train model ──────────────────────────────────────
echo [1/5] Training ML model (creating model.pkl)...
cd /d "%PROJECT_DIR%"
%PYTHON% train_model.py
if %errorlevel% neq 0 (
    echo ERROR: Model training failed.
    pause
    exit /b 1
)
echo Model trained successfully!
echo.

:: ── Step 2: Start Zookeeper ───────────────────────────────────
echo [2/5] Starting Zookeeper...
start "Zookeeper" cmd /k "set KAFKA_HEAP_OPTS=-Xmx256M -Xms256M && cd /d %KAFKA_HOME% && bin\windows\zookeeper-server-start.bat config\zookeeper.properties"
ping 127.0.0.1 -n 7 > nul
echo Zookeeper started.
echo.

:: ── Step 3: Start Kafka broker ────────────────────────────────
echo [3/5] Starting Kafka broker...
start "Kafka Broker" cmd /k "set KAFKA_HEAP_OPTS=-Xmx256M -Xms256M && cd /d %KAFKA_HOME% && bin\windows\kafka-server-start.bat config\server.properties"
ping 127.0.0.1 -n 9 > nul
echo Kafka started.
echo.

:: ── Step 4: Create the topic (ignore if already exists) ───────
echo [4/5] Creating 'transactions' topic...
call %KAFKA_HOME%\bin\windows\kafka-topics.bat --create --topic transactions --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 2>nul
echo Topic ready.
echo.

:: ── Step 5: Start Producer, Consumer, and Dashboard ───────────
echo [5/5] Launching components...

:: Flask Dashboard
start "Flask Dashboard" cmd /k "cd /d %PROJECT_DIR% && %PYTHON% app.py"

:: Spark Consumer
start "Spark Consumer" cmd /k "cd /d %PROJECT_DIR% && spark-submit --driver-memory 512m --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 consumer.py"

:: Kafka Producer
start "Kafka Producer" cmd /k "cd /d %PROJECT_DIR% && %PYTHON% producer.py"

echo.
echo  ==============================================================
echo    All components started!
echo    - Dashboard: http://localhost:5050
echo    - Producer: Automatically generating and sending transactions in the background!
echo    - Consumer: Check the "Spark Consumer" window for predictions.
echo  ==============================================================
echo.
pause
