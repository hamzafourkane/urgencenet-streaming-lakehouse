import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITY_FACILITIES = {
    "Casablanca": ["FAC-CASA-001", "FAC-CASA-002", "FAC-CASA-003", "FAC-CASA-004", "FAC-CASA-005", "FAC-CASA-006", "FAC-CASA-007", "FAC-CASA-008", "FAC-CASA-009", "FAC-CASA-010"],
    "Rabat": ["FAC-RABA-001", "FAC-RABA-002", "FAC-RABA-003", "FAC-RABA-004", "FAC-RABA-005", "FAC-RABA-006", "FAC-RABA-007", "FAC-RABA-008", "FAC-RABA-009", "FAC-RABA-010"],
    "Marrakech": ["FAC-MARR-001", "FAC-MARR-002", "FAC-MARR-003", "FAC-MARR-004", "FAC-MARR-005", "FAC-MARR-006", "FAC-MARR-007", "FAC-MARR-008", "FAC-MARR-009", "FAC-MARR-010"],
    "Tanger": ["FAC-TANG-001", "FAC-TANG-002", "FAC-TANG-003", "FAC-TANG-004", "FAC-TANG-005", "FAC-TANG-006", "FAC-TANG-007", "FAC-TANG-008", "FAC-TANG-009", "FAC-TANG-010"],
}


def base_event(visit_id, patient_id, facility_id, city, status, event_time):
    return {
        "visit_id": visit_id,
        "patient_id": patient_id,
        "facility_id": facility_id,
        "city": city,
        "status": status,
        "priority": None,
        "wait_minutes": None,
        "department": None,
        "desk_id": None,
        "transfer_to": None,
        "event_time": event_time,
    }


def generate_events(n, seed=42):
    random.seed(seed)
    cities = list(CITY_FACILITIES)
    start = datetime.now(timezone.utc) - timedelta(days=30)
    events = []
    departments = ["Urgences", "Cardiologie", "Neurologie", "Traumatologie", "Pediatrie"]

    passage_count = max(1, n // 4)
    for visit_number in range(1, passage_count + 1):
        visit_id = f"VIS-{visit_number:06d}"
        patient_id = f"PAT-{random.randint(1, 40000):06d}"
        city = random.choice(cities)
        facility_id = random.choice(CITY_FACILITIES[city])
        arrived = start + timedelta(seconds=random.randint(0, 30 * 86400))

        arrived_event = base_event(visit_id, patient_id, facility_id, city, "ARRIVED", arrived.isoformat())
        events.append(arrived_event)

        priority = random.choices([1, 2, 3, 4, 5], weights=[7, 18, 40, 25, 10])[0]
        triaged_time = arrived + timedelta(minutes=random.randint(5, 30))
        triaged = base_event(visit_id, patient_id, facility_id, city, "TRIAGED", triaged_time.isoformat())
        triaged["priority"] = priority
        triaged["department"] = random.choice(departments)
        triaged["desk_id"] = f"GU-{random.randint(1, 12):02d}"
        events.append(triaged)

        priority_wait = {1: (10, 50), 2: (15, 75), 3: (20, 100), 4: (30, 150), 5: (45, 240)}
        low, high = priority_wait[priority]
        wait_minutes = max(1, int(random.gauss((low + high) / 2, (high - low) / 5)))
        care_time = triaged_time + timedelta(minutes=wait_minutes)
        care = base_event(visit_id, patient_id, facility_id, city, "CARE_STARTED", care_time.isoformat())
        care["department"] = triaged["department"]
        care["wait_minutes"] = wait_minutes
        events.append(care)

        outcome = random.random()
        if outcome < 0.82:
            discharged_time = care_time + timedelta(minutes=random.randint(20, 240))
            outcome_event = base_event(visit_id, patient_id, facility_id, city, "DISCHARGED", discharged_time.isoformat())
        else:
            discharge_time = care_time + timedelta(minutes=random.randint(15, 180))
            outcome_event = base_event(visit_id, patient_id, facility_id, city, "TRANSFERRED", discharge_time.isoformat())
            outcome_event["transfer_to"] = random.choice(CITY_FACILITIES[random.choice(cities)])
        events.append(outcome_event)

    random.shuffle(events)

    # Simulate approximately 2 % duplicate visit/status pairs.
    duplicate_count = max(1, int(n * 0.02))
    duplicate_indices = random.sample(range(len(events)), duplicate_count)
    for index in duplicate_indices:
        events.append(dict(events[index]))

    random.shuffle(events)
    return events[:n]


def write_jsonl(events, output_path):
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as output:
        for event in events:
            output.write(json.dumps(event, ensure_ascii=False) + "\n")


def publish_kafka(events, bootstrap_servers, topic):
    try:
        from kafka import KafkaProducer
    except ImportError as exc:
        raise RuntimeError("Le module kafka-python est requis: pip install kafka-python") from exc

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
    )
    for event in events:
        producer.send(topic, key=event["visit_id"], value=event)
    producer.flush()
    producer.close()


def main():
    parser = argparse.ArgumentParser(description="Générateur UrgenceNet.ma")
    parser.add_argument("--mode", choices=["file", "kafka"], default="file")
    parser.add_argument("--n", type=int, default=50000, help="Nombre de passages")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--topic", default="urgences")
    parser.add_argument("--bootstrap-server", default="kafka:9092")
    default_output = str(Path(__file__).resolve().parent / "urgences_history.jsonl")
    parser.add_argument("--output", default=default_output)
    args = parser.parse_args()

    events = generate_events(args.n, args.seed)
    passage_count = len({event["visit_id"] for event in events})
    print(f"{len(events)} événements générés pour {passage_count} passages")

    if args.mode == "file":
        write_jsonl(events, Path(args.output))
        print(f"Fichier écrit: {args.output}")
    else:
        publish_kafka(events, args.bootstrap_server, args.topic)
        print(f"Événements publiés dans Kafka topic={args.topic}")


if __name__ == "__main__":
    main()
