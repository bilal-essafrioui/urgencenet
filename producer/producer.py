#!/usr/bin/env python3
"""UrgenceNet.ma — données fictives ; modes fichier et rejeu Kafka accéléré."""
import argparse
import heapq
import json
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITIES = [('Casablanca', 'CAS', 'GHT-Atlantique', 33.57, -7.59),
          ('Rabat', 'RAB', 'GHT-Atlantique', 34.02, -6.84),
          ('Marrakech', 'MAR', 'GHT-Sud', 31.63, -8.00),
          ('Tanger', 'TAN', 'GHT-Nord', 35.76, -5.83)]
TYPES = ['CHU', 'HOPITAL_REGIONAL', 'CLINIQUE', 'CENTRE_SANTE']
DEPARTMENTS = ['Traumatologie', 'Cardiologie', 'Pédiatrie', 'Médecine générale']


def reference():
    """40 établissements inventés ; coordonnées indicatives, non géocodées."""
    rows = []
    for c, (city, code, group, lat, lon) in enumerate(CITIES):
        for j in range(10):
            rows.append(dict(facility_id=f'F-{c*10+j+1:03d}',
                             name=f'Établissement fictif {code}-{j+1:02d}', city=city,
                             hospital_group=group, type=TYPES[j % 4],
                             beds=[500, 200, 80, 20][j % 4],
                             latitude=round(lat+j*.002, 5), longitude=round(lon+j*.002, 5)))
    return rows


def iso(dt):
    return dt.isoformat(timespec='seconds').replace('+00:00', 'Z')


def events(facilities, rng, start, prefix='', late_rate=.05, duplicate_rate=.02):
    """Flux infini trié par livraison simulée. Horodatages métier immuables.

    Une visite a 4 états. Les retards modifient l'ordre de livraison, jamais
    event_time : la différence ARRIVED/CARE_STARTED reste wait_minutes.
    """
    queue, serial, visit = [], 0, 0
    next_arrival = start
    def push(event, when):
        nonlocal serial
        serial += 1
        heapq.heappush(queue, (when, serial, event))
    while True:
        if not queue or next_arrival <= queue[0][0]:
            visit += 1
            facility = rng.choice(facilities)
            priority = rng.choices([1, 2, 3, 4, 5], [8, 17, 30, 30, 15])[0]
            triage = rng.randint(1, 8)
            wait = triage + rng.randint(1, 100)
            terminal = wait + rng.randint(5, 120)
            destinations = [f for f in facilities if f['facility_id'] != facility['facility_id']
                            and (f['hospital_group'] == facility['hospital_group'] or f['type'] == 'CHU')]
            transferred = rng.random() < .18
            target = rng.choice(destinations)['facility_id'] if transferred else None
            base = dict(visit_id=f'V-{prefix}{visit:07d}', patient_id=f'P-{rng.randint(1, 9000):05d}',
                        facility_id=facility['facility_id'], city=facility['city'],
                        department=rng.choice(DEPARTMENTS))
            for status, minute in [('ARRIVED', 0), ('TRIAGED', triage),
                                   ('CARE_STARTED', wait),
                                   ('TRANSFERRED' if transferred else 'DISCHARGED', terminal)]:
                at = next_arrival + timedelta(minutes=minute)
                code = next(c[1] for c in CITIES if c[0] == facility['city'])
                event = dict(base, status=status, priority=None if status == 'ARRIVED' else priority,
                             wait_minutes=wait if status == 'CARE_STARTED' else None,
                             desk_id=f'T-{code}-{rng.randint(1,5):02d}' if status == 'TRIAGED' else None,
                             transfer_to=target if status == 'TRANSFERRED' else None, event_time=iso(at))
                delay = rng.randint(1, 900) if rng.random() < late_rate else 0
                delivery = at + timedelta(seconds=delay)
                push(event, delivery)
                if rng.random() < duplicate_rate:
                    push(event.copy(), delivery + timedelta(seconds=rng.randint(1, 30)))
            next_arrival += timedelta(seconds=rng.randint(10, 30))
        else:
            delivered, _, event = heapq.heappop(queue)
            yield event, delivered


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--mode', choices=['file', 'kafka'], required=True)
    p.add_argument('--n', type=int, default=None, help='Nombre exact de messages ; Kafka : infini si absent')
    p.add_argument('--rate', type=float, default=20, help='Débit cible Kafka, messages/s')
    p.add_argument('--seed', type=int, default=42)
    p.add_argument('--output', default='urgences_history.jsonl')
    p.add_argument('--facilities', default='facilities.json')
    p.add_argument('--bootstrap-servers', default='localhost:9092')
    p.add_argument('--topic', default='urgences')
    p.add_argument('--start-time', default=None, help='UTC ISO 8601 ; défaut : maintenant moins 7 jours')
    p.add_argument('--late-rate', type=float, default=.05)
    p.add_argument('--duplicate-rate', type=float, default=.02)
    a = p.parse_args()
    if (a.n is not None and a.n <= 0) or a.rate <= 0:
        p.error('--n et --rate doivent être strictement positifs')
    if not 0 <= a.late_rate <= 1 or not 0 <= a.duplicate_rate <= 1:
        p.error('Les taux doivent être compris entre 0 et 1')
    start = datetime.fromisoformat(a.start_time.replace('Z', '+00:00')) if a.start_time else datetime.now(timezone.utc)-timedelta(days=7)
    if start.tzinfo is None:
        p.error('--start-time doit préciser un fuseau, par exemple Z')
    start = start.astimezone(timezone.utc).replace(microsecond=0)
    facilities = reference()
    path = Path(a.facilities)
    if path.exists():
        existing = [json.loads(line) for line in path.read_text(encoding='utf-8').splitlines() if line.strip()]
        if existing != facilities:
            p.error('Référentiel existant différent : choisissez un nouveau chemin --facilities')
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(''.join(json.dumps(f, ensure_ascii=False)+'\n' for f in facilities), encoding='utf-8')
    prefix = '' if a.mode == 'file' else uuid.uuid4().hex[:12]+'-'
    stream = events(facilities, random.Random(a.seed), start, prefix, a.late_rate, a.duplicate_rate)
    limit = (a.n or 50000) if a.mode == 'file' else a.n
    count, producer, output = 0, None, None
    try:
        if a.mode == 'file':
            out = Path(a.output)
            out.parent.mkdir(parents=True, exist_ok=True)
            output = out.open('w', encoding='utf-8')
        else:
            try:
                from kafka import KafkaProducer
            except ImportError:
                p.error('Installez la dépendance : python -m pip install kafka-python==2.0.6')
            producer = KafkaProducer(bootstrap_servers=a.bootstrap_servers.split(','), acks='all', retries=5,
                                     max_in_flight_requests_per_connection=1,
                                     key_serializer=lambda s: s.encode('utf-8'),
                                     value_serializer=lambda e: json.dumps(e, ensure_ascii=False).encode('utf-8'))
            partitions = producer.partitions_for(a.topic)
            if partitions is None or len(partitions) != 3:
                raise RuntimeError('Le topic doit être accessible et avoir exactement 3 partitions.')
        tick = time.monotonic()
        while limit is None or count < limit:
            event, delivery = next(stream)
            if output:
                output.write(json.dumps(event, ensure_ascii=False)+'\n')
            else:
                time.sleep(max(0, tick-time.monotonic()))
                producer.send(a.topic, key=event['visit_id'], value=event).get(timeout=30)
                tick = max(tick+1/a.rate, time.monotonic())
            count += 1
            if count % 1000 == 0:
                print(f'{count} messages ; event_time={event["event_time"]}', file=sys.stderr)
    except KeyboardInterrupt:
        print('Arrêt demandé.', file=sys.stderr)
    finally:
        if output:
            output.close()
        if producer:
            try:
                producer.flush(timeout=30)
            finally:
                producer.close(timeout=30)
        print(f'{count} messages écrits ou acquittés.', file=sys.stderr)


if __name__ == '__main__':
    main()
