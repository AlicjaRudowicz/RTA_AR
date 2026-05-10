from kafka import KafkaProducer
import json, random, time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

tx_counter = 1

def generate_transaction():
    global tx_counter

    tx = {
        "tx_id": f"TX{tx_counter:04d}",
        "user_id": f"u{random.randint(1, 20):02d}",
        "amount": round(random.uniform(5.0, 5000.0), 2),
        "store": random.choice(["Warszawa", "Kraków", "Gdańsk", "Wrocław"]),
        "category": random.choice(["elektronika", "odzież", "żywność", "książki"]),
        "timestamp": datetime.utcnow().isoformat()
    }

    tx_counter += 1
    return tx


while True:
    transaction = generate_transaction()

    producer.send('transactions', value=transaction)
    producer.flush()

    print(transaction)

    time.sleep(1)
