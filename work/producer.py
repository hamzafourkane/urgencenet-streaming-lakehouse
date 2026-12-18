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


# ---------------------------------------------------------------------------
# Mode Kafka "live" (Partie 4 / Partie 5) : flux continu à débit fixe.
#   python producer.py --mode kafka --rate 20
# - event_time proche de l'heure courante (UTC, horloge simulée accélérable via --speed)
# - ~5 % d'événements publiés en retard (1 à 15 minutes de temps-événement)
# - ~2 % de doublons (même visit_id, même status, message identique)
# - wait_minutes = délai ARRIVED -> CARE_STARTED
# - desk_id propre à chaque établissement (ex. T-CAS-03)
# - transferts réalistes : dans le groupe hospitalier, ou vers un CHU hors groupe
# ---------------------------------------------------------------------------

CITY_CODES = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TAN"}
LIVE_DEPARTMENTS = ["Urgences", "Cardiologie", "Neurologie", "Traumatologie", "Pediatrie"]


def load_facilities():
    path = Path(__file__).resolve().parent / "facilities.json"
    if path.exists():
        with path.open(encoding="utf-8") as handle:
            return json.load(handle)
    # Repli : référentiel minimal construit à partir de CITY_FACILITIES.
    return [
        {"facility_id": fid, "city": city, "hospital_group": city, "type": "CHU" if fid.endswith("001") else "CLINIQUE"}
        for city, fids in CITY_FACILITIES.items() for fid in fids
    ]


def iso_z(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def stream_live(bootstrap_servers, topic, rate, speed, duration, late_ratio, dup_ratio, transfer_ratio, seed):
    import heapq
    import itertools

    try:
        from kafka import KafkaProducer
    except ImportError as exc:
        raise RuntimeError("Le module kafka-python est requis: pip install kafka-python") from exc

    rng = random.Random(seed)
    facilities = load_facilities()
    by_id = {f["facility_id"]: f for f in facilities}
    weights = [max(f.get("beds", 100), 30) for f in facilities]  # les grands établissements reçoivent plus de passages
    chus = [f for f in facilities if f["type"] == "CHU"]
    desks = {}
    city_desk_counter = {}
    for f in facilities:
        code = CITY_CODES.get(f["city"], f["city"][:3].upper())
        n_desks = 2 if f.get("beds", 0) >= 400 else 1
        ids = []
        for _ in range(n_desks):
            city_desk_counter[code] = city_desk_counter.get(code, 0) + 1
            ids.append(f"T-{code}-{city_desk_counter[code]:02d}")
        desks[f["facility_id"]] = ids

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
        linger_ms=20,
    )

    wall_start = time.time()
    sim_start = datetime.now(timezone.utc)

    def sim_now():
        return sim_start + timedelta(seconds=(time.time() - wall_start) * speed)

    seq = itertools.count()
    pending = []   # (event_time, seq, event) : événements futurs du cycle de vie des passages
    delayed = []   # (release_wall_time, seq, event) : événements retenus (en retard)
    visit_counter = itertools.count(1)
    run_id = format(int(wall_start), "x").upper()  # unique par lancement : évite de réutiliser des visit_id
    stats = {"sent": 0, "late": 0, "dup": 0, "visits": 0}

    def pick_transfer_target(origin):
        same_group = [f for f in facilities
                      if f["hospital_group"] == origin["hospital_group"] and f["facility_id"] != origin["facility_id"]]
        if rng.random() < 0.85 and same_group:
            # dans le groupe, de préférence vers un CHU / hôpital régional
            w = [5 if f["type"] == "CHU" else 3 if f["type"] == "HOPITAL_REGIONAL" else 1 for f in same_group]
            return rng.choices(same_group, weights=w)[0]
        other_chus = [f for f in chus if f["hospital_group"] != origin["hospital_group"]]
        return rng.choice(other_chus) if other_chus else rng.choice(same_group)

    def new_visit(arrival_time, facility=None, patient_id=None):
        facility = facility or rng.choices(facilities, weights=weights)[0]
        visit_id = f"VIS-{run_id}-{next(visit_counter):06d}"
        patient_id = patient_id or f"PAT-{rng.randint(1, 40000):06d}"
        stats["visits"] += 1
        fid, city = facility["facility_id"], facility["city"]
        department = rng.choice(LIVE_DEPARTMENTS)
        priority = rng.choices([1, 2, 3, 4, 5], weights=[7, 18, 40, 25, 10])[0]

        triage_time = arrival_time + timedelta(minutes=rng.randint(2, 15))
        low, high = {1: (2, 10), 2: (5, 25), 3: (10, 45), 4: (20, 90), 5: (30, 150)}[priority]
        care_time = triage_time + timedelta(minutes=rng.randint(low, high))
        wait = int((care_time - arrival_time).total_seconds() // 60)
        end_time = care_time + timedelta(minutes=rng.randint(15, 120))
        transferred = rng.random() < transfer_ratio * (2 if priority <= 2 else 0.5)

        arrived = base_event(visit_id, patient_id, fid, city, "ARRIVED", iso_z(arrival_time))
        triaged = base_event(visit_id, patient_id, fid, city, "TRIAGED", iso_z(triage_time))
        triaged.update(priority=priority, department=department, desk_id=rng.choice(desks[fid]))
        care = base_event(visit_id, patient_id, fid, city, "CARE_STARTED", iso_z(care_time))
        care.update(priority=priority, department=department, wait_minutes=wait)
        if transferred:
            target = pick_transfer_target(facility)
            final = base_event(visit_id, patient_id, fid, city, "TRANSFERRED", iso_z(end_time))
            final.update(priority=priority, department=department, transfer_to=target["facility_id"])
            final["_follow_up"] = target["facility_id"]   # interne : crée le passage à destination
        else:
            final = base_event(visit_id, patient_id, fid, city, "DISCHARGED", iso_z(end_time))
            final.update(priority=priority, department=department)
        for event, moment in ((triaged, triage_time), (care, care_time), (final, end_time)):
            heapq.heappush(pending, (moment, next(seq), event))
        return arrived

    def send(event):
        follow_up = event.pop("_follow_up", None)
        producer.send(topic, key=event["visit_id"], value=event)
        stats["sent"] += 1
        if follow_up:  # le patient transféré arrive dans l'établissement de destination
            arrival = datetime.strptime(event["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            arrival += timedelta(minutes=rng.randint(15, 60))
            heapq.heappush(pending, (arrival, next(seq),
                                     {"_new_visit": True, "facility": follow_up, "patient": event["patient_id"]}))
        if rng.random() < dup_ratio:  # doublon : même message renvoyé juste après
            stats["dup"] += 1
            heapq.heappush(delayed, (time.time() + rng.uniform(0.2, 3.0), next(seq), dict(event)))

    print(f"Flux live -> topic={topic} rate={rate} evt/s speed=x{speed} retard~{late_ratio:.0%} doublons~{dup_ratio:.0%}",
          flush=True)
    interval = 1.0 / rate
    next_tick = time.time()
    last_report = time.time()
    try:
        while duration <= 0 or time.time() - wall_start < duration:
            now_wall, now_sim = time.time(), sim_now()
            if delayed and delayed[0][0] <= now_wall:
                _, _, event = heapq.heappop(delayed)
            elif pending and pending[0][0] <= now_sim:
                _, _, event = heapq.heappop(pending)
                if event.get("_new_visit"):
                    event = new_visit(now_sim, by_id[event["facility"]], event["patient"])
            else:
                event = new_visit(now_sim)
            if not event.get("_late_done") and rng.random() < late_ratio:
                # tablette de triage hors réseau : l'événement garde son event_time mais part plus tard
                event["_late_done"] = True
                delay_minutes = rng.uniform(1, 15)
                heapq.heappush(delayed, (now_wall + delay_minutes * 60 / speed, next(seq), event))
                stats["late"] += 1
                continue
            event.pop("_late_done", None)
            send(event)

            next_tick += interval
            sleep_for = next_tick - time.time()
            if sleep_for > 0:
                time.sleep(sleep_for)
            else:
                next_tick = time.time()
            if time.time() - last_report >= 10:
                last_report = time.time()
                print(f"[{iso_z(sim_now())}] envoyés={stats['sent']} passages={stats['visits']} "
                      f"retardés={stats['late']} doublons={stats['dup']}", flush=True)
    except KeyboardInterrupt:
        print("Arrêt demandé.", flush=True)
    finally:
        producer.flush()
        producer.close()
        print(f"Total: envoyés={stats['sent']} passages={stats['visits']} retardés={stats['late']} "
              f"doublons={stats['dup']}", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Générateur UrgenceNet.ma")
    parser.add_argument("--mode", choices=["file", "kafka"], default="file")
    parser.add_argument("--n", type=int, default=50000, help="Nombre de passages")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--topic", default="urgences")
    parser.add_argument("--bootstrap-server", default="kafka:9092")
    default_output = str(Path(__file__).resolve().parent / "urgences_history.jsonl")
    parser.add_argument("--output", default=default_output)
    # Options du mode live (actif dès que --rate est fourni avec --mode kafka)
    parser.add_argument("--rate", type=float, default=None, help="Mode live : événements par seconde (ex. 20)")
    parser.add_argument("--speed", type=float, default=1.0,
                        help="Mode live : accélération de l'horloge événementielle (1 = temps réel)")
    parser.add_argument("--duration", type=float, default=0, help="Mode live : durée en secondes (0 = infini)")
    parser.add_argument("--late-ratio", type=float, default=0.05)
    parser.add_argument("--dup-ratio", type=float, default=0.02)
    parser.add_argument("--transfer-ratio", type=float, default=0.05)
    args = parser.parse_args()

    if args.mode == "kafka" and args.rate:
        stream_live(args.bootstrap_server, args.topic, args.rate, args.speed, args.duration,
                    args.late_ratio, args.dup_ratio, args.transfer_ratio, args.seed)
        return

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
