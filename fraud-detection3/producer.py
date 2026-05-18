import json
import time
import random
import logging
from datetime import datetime
from kafka import KafkaProducer
from colorama import init, Fore, Style

# Initialize colorama
init(autoreset=True)

# Set up logging
logging.basicConfig(level=logging.INFO, format='%(message)s')

KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'transactions'

def create_producer():
    """Creates and returns a Kafka producer instance."""
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        return producer
    except Exception as e:
        logging.error(Fore.RED + f"Failed to connect to Kafka Broker: {e}")
        return None

def generate_random_transaction():
    """Generates a random transaction dictionary with a timestamp."""
    amount = random.randint(10, 15000)
    frequency = random.randint(1, 50)
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return {"amount": amount, "frequency": frequency, "time": timestamp}

def main():
    producer = create_producer()
    if not producer:
        return

    logging.info(Fore.YELLOW + f"Connected to Kafka broker at {KAFKA_BROKER}")
    logging.info(Fore.CYAN + f"Starting auto-generation to topic '{TOPIC_NAME}'... Press Ctrl+C to stop.")
    
    try:
        while True:
            transaction = generate_random_transaction()
            producer.send(TOPIC_NAME, transaction)
            logging.info(Fore.GREEN + f"Sent: {transaction}")
            time.sleep(2) # send every 2 seconds
            
    except KeyboardInterrupt:
        logging.info(Fore.YELLOW + "\nStopping Producer...")
    except Exception as e:
        logging.error(Fore.RED + f"Error occurred: {e}")
    finally:
        producer.close()

if __name__ == '__main__':
    main()
