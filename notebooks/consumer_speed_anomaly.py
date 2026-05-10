from kafka import KafkaConsumer
import json
from collections import defaultdict
from datetime import datetime, timedelta

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    group_id='speed_anomaly_group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

user_events = defaultdict(list)
WINDOW = timedelta(seconds=60)

for message in consumer:
    event = message.value

    user_id = event["user_id"]
    timestamp = datetime.fromisoformat(event["timestamp"])

    user_events[user_id].append(timestamp)

    user_events[user_id] = [
        t for t in user_events[user_id]
        if timestamp - t <= WINDOW
    ]

    if len(user_events[user_id]) > 3:
        print(f"ALERT: user {user_id} - {len(user_events[user_id])} transactions in 60 seconds")
