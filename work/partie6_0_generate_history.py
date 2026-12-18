"""UrgenceNet.ma - Partie 6 : historique dédié à l'analyse de graphes (~50 000 événements, ~12 000 passages).

L'historique des Parties 2-3 (producer.py --mode file) tire la destination des transferts au hasard et le patient
transféré n'arrive jamais à destination. Ici, même format d'événement, mais :
  - transferts orientés vers les CHU / hôpitaux régionaux du groupe, ou vers un CHU d'un autre groupe ;
  - le patient transféré ouvre un nouveau passage (ARRIVED) à destination ;
  - quelques retours NORMAUX vers l'établissement d'origine après prise en charge au CHU ;
  - des anomalies injectées volontairement, consignées dans partie6_ground_truth.json pour évaluer les règles.
Le résultat est reproductible (graine et dates fixes).

  docker exec jupyter-pyspark python /home/jovyan/work/partie6_0_generate_history.py
"""
import argparse
import json
import random
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from producer import base_event, iso_z, load_facilities

HERE = Path(__file__).resolve().parent
DEPARTMENTS = ["Urgences", "Cardiologie", "Neurologie", "Traumatologie", "Pediatrie"]
CITY_CODES = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TAN"}
START = datetime(2026, 11, 1, tzinfo=timezone.utc)
UNKNOWN_FACILITY = "FAC-XXXX-999"


class Generator:
    def __init__(self, seed):
        self.rng = random.Random(seed)
        self.facilities = load_facilities()
        self.by_id = {f["facility_id"]: f for f in self.facilities}
        self.weights = [max(f["beds"], 30) for f in self.facilities]
        self.by_group = defaultdict(list)
        for f in self.facilities:
            self.by_group[f["hospital_group"]].append(f)
        self.patients = [f"PAT-{i:06d}" for i in range(1, 9001)]
        self.rng.shuffle(self.patients)
        self.reserved = [self.patients.pop() for _ in range(200)]  # patients des scénarios injectés
        self.events, self.n_visits = [], 0
        self.truth = defaultdict(list)

    def visit(self, patient, facility, arrival, transfer_to=None, priority=None):
        """Ajoute un passage complet ; renvoie (visit_id, heure de fin)."""
        rng = self.rng
        self.n_visits += 1
        vid, fid, city = f"VIS-G{self.n_visits:06d}", facility["facility_id"], facility["city"]
        priority = priority or rng.choices([1, 2, 3, 4, 5], weights=[7, 18, 40, 25, 10])[0]
        dept = rng.choice(DEPARTMENTS)
        triage = arrival + timedelta(minutes=rng.randint(2, 15))
        low, high = {1: (2, 10), 2: (5, 25), 3: (10, 45), 4: (20, 90), 5: (30, 150)}[priority]
        care = triage + timedelta(minutes=rng.randint(low, high))
        end = care + timedelta(minutes=rng.randint(20, 180))
        for status, moment in (("ARRIVED", arrival), ("TRIAGED", triage), ("CARE_STARTED", care),
                               ("TRANSFERRED" if transfer_to else "DISCHARGED", end)):
            e = base_event(vid, patient, fid, city, status, iso_z(moment))
            if status != "ARRIVED":
                e.update(priority=priority, department=dept)
            if status == "TRIAGED":
                e["desk_id"] = f"T-{CITY_CODES[city]}-{int(fid[-3:]):02d}"
            if status == "CARE_STARTED":
                e["wait_minutes"] = int((care - arrival).total_seconds() // 60)
            if status == "TRANSFERRED":
                e["transfer_to"] = transfer_to
            self.events.append(e)
        return vid, end

    def travel(self, moment):
        return moment + timedelta(minutes=self.rng.randint(15, 60))

    def path(self, patient, stops, arrival):
        """Enchaîne les passages d'un patient le long d'une liste d'établissements ; renvoie les visit_id."""
        vids = []
        for i, fac in enumerate(stops):
            nxt = stops[i + 1]["facility_id"] if i + 1 < len(stops) else None
            vid, end = self.visit(patient, fac, arrival, nxt)
            vids.append(vid)
            arrival = self.travel(end)
        return vids

    def normal_target(self, origin):
        rng = self.rng
        if rng.random() < 0.88:
            pool = [f for f in self.by_group[origin["hospital_group"]] if f is not origin]
            w = [{"CHU": 10, "HOPITAL_REGIONAL": 4}.get(f["type"], 1) for f in pool]
            return rng.choices(pool, weights=w)[0]
        return rng.choice([f for f in self.facilities
                           if f["type"] == "CHU" and f["hospital_group"] != origin["hospital_group"]])

    def random_arrival(self):
        return START + timedelta(seconds=self.rng.randint(0, 28 * 86400))

    def organic_visit(self):
        rng = self.rng
        patient = rng.choice(self.patients)
        stops = [rng.choices(self.facilities, weights=self.weights)[0]]
        p = {"CHU": 0.02, "HOPITAL_REGIONAL": 0.05}.get(stops[0]["type"], 0.11)
        while len(stops) < 4 and rng.random() < p:
            back = (len(stops) >= 2 and stops[-1]["type"] == "CHU" and rng.random() < 0.5)
            stops.append(stops[-2] if back else self.normal_target(stops[-1]))
            p = 0.06
        vids = self.path(patient, stops, self.random_arrival())
        for i in range(len(stops) - 2):
            if stops[i] is stops[i + 2]:
                self.truth["retours_normaux"].append({"patient_id": patient, "visit_id": vids[i]})

    def inject(self):
        rng, groups = self.rng, sorted(self.by_group)
        take = self.reserved.pop
        non_chu = {g: [f for f in self.by_group[g] if f["type"] != "CHU"] for g in groups}
        # 1. Boucles A -> B -> A entre établissements non CHU ; et boucles plus longues A -> B -> C -> A
        for i in range(8):
            a, b = rng.sample(non_chu[groups[i % 3]], 2)
            p = take()
            self.path(p, [a, b, a], self.random_arrival())
            self.truth["boucle"].append({"patient_id": p, "forme": "A-B-A"})
        for i in range(3):
            a, b, c = rng.sample(non_chu[groups[i % 3]], 3)
            p = take()
            self.path(p, [a, b, c, a], self.random_arrival())
            self.truth["boucle"].append({"patient_id": p, "forme": "A-B-C-A"})
        # 2. Parcours anormalement longs : 3 à 5 transferts successifs, établissements tous différents
        for i, n in enumerate([3, 3, 4, 4, 5, 5]):
            p = take()
            self.path(p, rng.sample(self.by_group[groups[i % 3]], n + 1), self.random_arrival())
            self.truth["transferts_repetes"].append({"patient_id": p, "transferts": n})
        # 3. Transferts entre groupes vers un établissement qui n'est pas un CHU (interdits)
        for i in range(10):
            src_g, dst_g = rng.sample(groups, 2)
            p = take()
            vids = self.path(p, [rng.choice(non_chu[src_g]), rng.choice(non_chu[dst_g])], self.random_arrival())
            self.truth["inter_groupe_non_chu"].append({"patient_id": p, "visit_id": vids[0]})
        # 4. Une clinique du GHT-Sud reçoit une part anormale des transferts de son groupe
        hub = next(f for f in self.by_group["GHT-Sud"] if f["type"] == "CLINIQUE")
        others = [f for f in self.by_group["GHT-Sud"] if f is not hub]
        for _ in range(45):
            self.path(take(), [rng.choice(others), hub], self.random_arrival())
        self.truth["concentration"].append({"facility_id": hub["facility_id"]})
        # 5. Données incohérentes : destination inexistante, transfert vers soi-même
        for kind in ("destination_inexistante", "auto_transfert"):
            for _ in range(3):
                fac = rng.choice(self.facilities)
                dst = UNKNOWN_FACILITY if kind == "destination_inexistante" else fac["facility_id"]
                vid, _ = self.visit(take(), fac, self.random_arrival(), dst)
                self.truth[kind].append({"visit_id": vid})


def main():
    parser = argparse.ArgumentParser(description="UrgenceNet.ma - Partie 6 historique pour les graphes")
    parser.add_argument("--n", type=int, default=50000, help="Nombre approximatif d'événements")
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--output", default=str(HERE / "urgences_history_graph.jsonl"))
    parser.add_argument("--truth", default=str(HERE / "partie6_ground_truth.json"))
    args = parser.parse_args()

    gen = Generator(args.seed)
    gen.inject()
    target = int(args.n / 1.02)
    while len(gen.events) < target:
        gen.organic_visit()
    events = gen.events
    duplicates = [dict(e) for e in gen.rng.sample(events, int(len(events) * 0.02))]  # ~2 % de doublons
    events = events + duplicates
    gen.rng.shuffle(events)

    with open(args.output, "w", encoding="utf-8") as out:
        out.writelines(json.dumps(e, ensure_ascii=False) + "\n" for e in events)
    with open(args.truth, "w", encoding="utf-8") as out:
        json.dump(gen.truth, out, ensure_ascii=False, indent=1)
    transfers = sum(e["status"] == "TRANSFERRED" for e in gen.events)
    print(f"{len(events)} événements ({len(duplicates)} doublons), {gen.n_visits} passages, {transfers} transferts")
    print("Vérité terrain :", {k: len(v) for k, v in gen.truth.items()})


if __name__ == "__main__":
    main()
