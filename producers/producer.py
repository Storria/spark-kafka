from confluent_kafka import Producer
from faker import Faker
import json
import uuid
import random
from datetime import datetime, timedelta

fake = Faker()

# Kafka producer
conf = {'bootstrap.servers': 'kafka:9092'}
print("Kafka config:", conf)
producer = Producer(conf)

# Limit of data
TARGET_BYTES = 1 * 1024 * 1024 * 1024  # 1 GB
total_bytes = 0

# Limit of users
NUM_USERS = 1000
users = [str(uuid.uuid4()) for _ in range(NUM_USERS)]

# Limit of timestamp
start_time = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
end_time = start_time + timedelta(days=1)

def random_timestamp():
    delta = end_time - start_time
    seconds = random.randint(0, int(delta.total_seconds()))
    return start_time + timedelta(seconds=seconds)

def generate_transaction():
    return {
        "transaction_id": str(uuid.uuid4()),
        "user_id": random.choice(users),
        "amount": round(random.uniform(10, 2000), 2),
        "merchant": random.choice(['Amazon', 'Walmart', 'Target']),
        "currency": "USD",
        "timestamp": random_timestamp().isoformat(),
        "is_fraud": random.choice([True, False])
    }

def generate_user_activity():
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": random.choice(users),
        "event_type": random.choice(["click", "view", "add_to_cart", "purchase"]),
        "device": random.choice(["mobile", "desktop", "tablet"]),
        "browser": random.choice(["Chrome", "Safari", "Firefox", "Edge"]),
        "timestamp": random_timestamp().isoformat(),
    }

try:
    while total_bytes < TARGET_BYTES:
        txn = json.dumps(generate_transaction())
        ua = json.dumps(generate_user_activity())

        producer.produce('transactions', key=str(uuid.uuid4()), value=txn)
        producer.produce('user_activity', key=str(uuid.uuid4()), value=ua)
        producer.flush()

        total_bytes += len(txn.encode('utf-8')) + len(ua.encode('utf-8'))

    print("Generated approximately 1 GB of data.")

except KeyboardInterrupt:
    print("Stopped by user")