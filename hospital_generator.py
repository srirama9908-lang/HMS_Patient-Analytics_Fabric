
import os
import json
import time
import random
import uuid

from pathlib import Path
from datetime import datetime, timezone
from dotenv import load_dotenv
from azure.eventhub import EventData, EventHubProducerClient

# Load connection string
env_path = Path(__file__).parent / ".env"
load_dotenv(env_path)

CONNECTION_STRING = os.getenv(
    "FABRIC_EVENTHUB_CONNECTION_STRING"
)

if not CONNECTION_STRING:
    raise ValueError("Connection string missing")

# Hospital departments
departments = [
    "Cardiology",
    "Neurology",
    "Emergency",
    "ICU",
    "Orthopedics"
]

patients = [f"P{i}" for i in range(1001, 1101)]

print("Connecting to Fabric Eventstream...")

producer = EventHubProducerClient.from_connection_string(
    conn_str=CONNECTION_STRING
)

print("Producer created successfully!")

try:
    with producer:
        print("Hospital streaming started!")

        while True:

            event = {
                "event_id": str(uuid.uuid4()),
                "patient_id": random.choice(patients),
                "hospital_id": "H001",
                "department": random.choice(departments),
                "heart_rate": random.randint(60, 130),
                "oxygen_level": random.randint(88, 100),
                "temperature": round(random.uniform(36, 39), 1),
                "event_time": datetime.now(
                    timezone.utc
                ).isoformat()
            }

            batch = producer.create_batch()
            batch.add(EventData(json.dumps(event)))

            producer.send_batch(batch)

            print("Event sent:", json.dumps(event))

            time.sleep(1)

except KeyboardInterrupt:
    print("Streaming stopped.")
