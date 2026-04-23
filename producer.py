import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from faker import Faker

# Initialize Faker
fake = Faker()

# Kafka configuration
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'website_logs'

def get_producer():
    """Create and return a Kafka Producer instance."""
    max_retries = 12
    retry_delay = 5
    
    for attempt in range(max_retries):
        try:
            print(f"Attempting to connect to Kafka broker at {KAFKA_BROKER} (Attempt {attempt+1}/{max_retries})...")
            producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                linger_ms=0  # Send messages as soon as possible
            )
            print(f"Successfully connected to Kafka broker at {KAFKA_BROKER}")
            return producer
        except Exception as e:
            print(f"Connection failed: {e}")
            if attempt < max_retries - 1:
                print(f"Retrying in {retry_delay} seconds...")
                time.sleep(retry_delay)
            else:
                print("Max retries reached. Failed to connect to Kafka broker.")
                return None

def generate_log():
    """Generate a single fake access log."""
    endpoints = [
        '/', '/login', '/api/data', '/about', '/contact', 
        '/products', '/cart', '/checkout', '/api/users', '/blog'
    ]
    methods = ['GET', 'GET', 'GET', 'POST', 'PUT', 'DELETE'] # Weighted towards GET
    # Success-weighted distribution (approx 98% success)
    status_codes = [200] * 95 + [201] * 3 + [301, 400, 401, 403, 404, 500, 502, 503] 


    log = {
        'timestamp': datetime.now().isoformat(),
        'ip_address': fake.ipv4(),
        'method': random.choice(methods),
        'url': random.choice(endpoints),
        'status_code': random.choice(status_codes),
        'response_time_ms': random.randint(10, 5000),
        'user_agent': fake.user_agent()
    }
    return log

def main():
    producer = get_producer()
    if not producer:
        print("Exiting due to Kafka connection failure.")
        return

    print(f"Starting to send logs to topic '{KAFKA_TOPIC}'...")
    try:
        while True:
            log_data = generate_log()
            producer.send(KAFKA_TOPIC, log_data)
            print(f"Sent: {log_data}")
            
            # Simulate real-time traffic with faster intervals
            time.sleep(random.uniform(0.05, 0.2))
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush()
        producer.close()
        print("Producer closed.")

if __name__ == '__main__':
    main()
