import json, time, argparse, random
from faker import Faker
from kafka import KafkaProducer

fake = Faker()

def gen_flight(i):
    return {
        "flight_id": f"FL{i:04d}",
        "origin": [round(fake.latitude(),4), round(fake.longitude(),4)],
        "destination": [round(fake.latitude(),4), round(fake.longitude(),4)],
        "status": random.choice(["On Time","Delayed","Cancelled"]),
        "departure_time": int(time.time()),
        "arrival_time": int(time.time()) + 3600
    }

def main(count=100, kafka_bootstrap="kafka:9092"):
    producer = KafkaProducer(bootstrap_servers=[kafka_bootstrap],
                             value_serializer=lambda v: json.dumps(v).encode('utf-8'))
    for i in range(count):
        payload = gen_flight(i)
        producer.send('flights', value=payload)
        print("sent", payload["flight_id"])
        time.sleep(0.05)
    producer.flush()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=100)
    args = parser.parse_args()
    main(count=args.count)
