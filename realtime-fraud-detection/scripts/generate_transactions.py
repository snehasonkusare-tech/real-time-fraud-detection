import json, time, os, random
from datetime import datetime, timezone
from kafka import KafkaProducer

BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions")

producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    linger_ms=50
)

def make_event(i:int):
    # Simulated normal distribution with occasional spikes
    ts = datetime.now(timezone.utc).isoformat()
    evt = {
        "event_id": i,
        "ts": ts,
        "user_id": random.randint(1000, 9999),
        "merchant_id": random.randint(1, 500),
        "amount": max(1.0, random.gauss(60, 25)),
        "distance_from_home": max(0.0, random.gauss(5, 2)),
        "is_international": 1 if random.random() < 0.05 else 0,
        "device_trust": max(0.0, min(1.0, random.uniform(0.3, 1.0))),
        "velocity_1h": max(0.0, random.gauss(3, 1)),
        "merchant_risk": random.random()
    }
    # inject occasional fraud
    if random.random() < 0.02:
        evt["amount"] *= random.uniform(8, 15)
        evt["distance_from_home"] *= random.uniform(5, 10)
        evt["device_trust"] = random.uniform(0.0, 0.2)
        evt["is_international"] = 1
        evt["velocity_1h"] *= random.uniform(3, 6)
    return evt

if __name__ == "__main__":
    print(f"Producing to {BROKER}, topic={TOPIC}")
    i = 1
    while True:
        evt = make_event(i)
        producer.send(TOPIC, evt)
        if i % 50 == 0:
            producer.flush()
        i += 1
        time.sleep(0.1)  # 10 events/sec approx
