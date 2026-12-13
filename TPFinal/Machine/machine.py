"""Simulateur de machine d'usine qui publie son état dans Kafka.

Chaque conteneur = une machine. Elle envoie MSG_RATE messages JSON par seconde
dans le topic KAFKA_TOPIC, avec machineId comme clé (tous les messages d'une
machine vont donc dans la même partition, dans l'ordre).
"""

import json
import logging
import os
import random
import signal
import socket
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

# --------------------------------------------------------------------------
# Configuration (variables d'environnement)
# --------------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "machine-events")
TOPIC_PARTITIONS = int(os.getenv("TOPIC_PARTITIONS", "10"))
MACHINE_ID = os.getenv("MACHINE_ID") or socket.gethostname()
MSG_RATE = float(os.getenv("MSG_RATE", "100"))
LOG_INTERVAL = float(os.getenv("LOG_INTERVAL", "10"))
DRY_RUN = os.getenv("DRY_RUN", "0") == "1"  # affiche les messages au lieu de les envoyer

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format=f"%(asctime)s [{MACHINE_ID}] %(levelname)s %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("machine")

# --------------------------------------------------------------------------
# Modèle de la machine
# --------------------------------------------------------------------------
STAGES = ["attente", "reception", "production", "envoi"]

# Durée moyenne de chaque étape en secondes (tirée au hasard autour de ces valeurs)
STAGE_DURATION = {"attente": 1.5, "reception": 1.0, "production": 4.0, "envoi": 1.0}

AMBIENT_TEMP = 22.0
TARGET_TEMP = {"attente": 45.0, "reception": 50.0, "production": 78.0, "envoi": 55.0}

DEFECT_RATE = 0.03          # probabilité qu'une pièce soit défectueuse
BREAKDOWN_PER_HOUR = 6.0    # pannes par heure en moyenne
STOP_PER_HOUR = 4.0         # arrêts (pause, maintenance) par heure en moyenne
OVERHEAT_TEMP = 95.0        # au-delà, la machine tombe en panne


class Machine:
    """Machine à états : running (cycle attente → reception → production → envoi),
    stopped (arrêt planifié) ou defective (panne)."""

    def __init__(self, machine_id: str):
        self.id = machine_id
        self.rng = random.Random(f"{machine_id}-{time.time()}")
        # Chaque machine a un léger biais thermique pour ne pas être identique aux autres
        self.temp_bias = self.rng.uniform(-4.0, 6.0)
        self.temperature = AMBIENT_TEMP + self.rng.uniform(15, 30)
        self.status = "running"
        self.stage = "attente"
        self.stage_left = self._draw_duration("attente")
        self.status_left = 0.0
        self.cycle_start = time.monotonic()
        self.piece_defective = False
        self.pieces_produced = 0
        self.pieces_defective = 0

    def _draw_duration(self, stage: str) -> float:
        mean = STAGE_DURATION[stage]
        return max(0.2, self.rng.gauss(mean, mean * 0.25))

    def _next_stage(self) -> None:
        idx = (STAGES.index(self.stage) + 1) % len(STAGES)
        self.stage = STAGES[idx]
        self.stage_left = self._draw_duration(self.stage)
        if self.stage == "attente":
            self.piece_defective = False  # la pièce précédente est partie
        elif self.stage == "reception":
            # Nouvelle pièce : nouveau cycle de production
            self.cycle_start = time.monotonic()
            self.piece_defective = False
        elif self.stage == "envoi":
            # La pièce sort de production : on sait si elle est défectueuse.
            # Plus la machine est chaude, plus le risque augmente.
            risk = DEFECT_RATE + max(0.0, self.temperature - 85.0) * 0.02
            self.piece_defective = self.rng.random() < risk
            self.pieces_produced += 1
            self.pieces_defective += int(self.piece_defective)

    def step(self, dt: float) -> None:
        """Fait avancer la simulation de dt secondes."""
        if self.status == "running":
            self.stage_left -= dt
            if self.stage_left <= 0:
                self._next_stage()
            # Événements aléatoires (processus de Poisson)
            if self.rng.random() < BREAKDOWN_PER_HOUR / 3600 * dt or self.temperature > OVERHEAT_TEMP:
                self.status = "defective"
                self.status_left = self.rng.uniform(5, 20)
                log.warning("Panne (température %.1f °C)", self.temperature)
            elif self.rng.random() < STOP_PER_HOUR / 3600 * dt:
                self.status = "stopped"
                self.status_left = self.rng.uniform(5, 15)
                log.info("Arrêt de la machine")
        else:
            self.status_left -= dt
            if self.status_left <= 0:
                log.info("Redémarrage après état %s", self.status)
                self.status = "running"
                self.stage = "attente"
                self.stage_left = self._draw_duration("attente")
                self.piece_defective = False

        # Température : tend vers une cible (loi de refroidissement de Newton) + bruit
        if self.status == "running":
            target = TARGET_TEMP[self.stage] + self.temp_bias
            tau = 6.0
        elif self.status == "defective":
            target = AMBIENT_TEMP + 10.0
            tau = 25.0
        else:  # stopped
            target = AMBIENT_TEMP
            tau = 40.0
        self.temperature += (target - self.temperature) * min(1.0, dt / tau)
        self.temperature += self.rng.gauss(0, 0.6) * dt ** 0.5
        # Petit pic de chauffe occasionnel en production
        if self.status == "running" and self.stage == "production" and self.rng.random() < 0.02 * dt:
            self.temperature += self.rng.uniform(3, 12)

    def to_message(self) -> dict:
        running = self.status == "running"
        return {
            "machineId": self.id,
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "temperature": round(self.temperature, 2),
            "stage": self.stage,
            "status": self.status,
            # Temps écoulé depuis la réception de la pièce en cours (0 si aucune pièce)
            "productionTimeMs": int((time.monotonic() - self.cycle_start) * 1000)
            if running and self.stage != "attente" else 0,
            "defective": self.piece_defective if running else False,
        }


# --------------------------------------------------------------------------
# Kafka
# --------------------------------------------------------------------------
stop_requested = False


def _handle_signal(signum, _frame):
    global stop_requested
    log.info("Signal %s reçu, arrêt propre...", signal.Signals(signum).name)
    stop_requested = True


def wait_for_kafka() -> None:
    """Attend que Kafka réponde et crée le topic s'il n'existe pas."""
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    delay = 1.0
    while not stop_requested:
        try:
            metadata = admin.list_topics(timeout=5)
            if KAFKA_TOPIC not in metadata.topics:
                log.info("Création du topic %s (%d partitions)", KAFKA_TOPIC, TOPIC_PARTITIONS)
                futures = admin.create_topics([NewTopic(KAFKA_TOPIC, TOPIC_PARTITIONS, 1)])
                try:
                    futures[KAFKA_TOPIC].result(timeout=10)
                except KafkaException as exc:
                    # Une autre machine l'a peut-être créé en même temps
                    if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                        raise
            log.info("Kafka prêt sur %s", KAFKA_BOOTSTRAP)
            return
        except Exception as exc:  # noqa: BLE001
            log.warning("Kafka pas prêt (%s), nouvel essai dans %.0f s", exc, delay)
            end = time.monotonic() + delay
            while not stop_requested and time.monotonic() < end:
                time.sleep(0.2)  # reste réactif au SIGTERM pendant l'attente
            delay = min(delay * 2, 15.0)


def main() -> int:
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    log.info("Démarrage : topic=%s, %.0f msg/s, bootstrap=%s%s",
             KAFKA_TOPIC, MSG_RATE, KAFKA_BOOTSTRAP, " (DRY_RUN)" if DRY_RUN else "")

    producer = None
    if not DRY_RUN:
        wait_for_kafka()
        if stop_requested:
            return 0
        producer = Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "client.id": MACHINE_ID,
            "linger.ms": 20,            # regroupe les messages en lots
            "compression.type": "lz4",
            "acks": "1",
        })

    errors = 0

    def on_delivery(err, _msg):
        nonlocal errors
        if err is not None:
            errors += 1
            if errors <= 5 or errors % 1000 == 0:
                log.error("Échec d'envoi : %s", err)

    machine = Machine(MACHINE_ID)
    key = MACHINE_ID.encode()
    interval = 1.0 / MSG_RATE
    next_tick = last = time.monotonic()
    sent = 0
    sent_since_log = 0
    last_log = last

    while not stop_requested:
        now = time.monotonic()
        machine.step(now - last)
        last = now

        payload = json.dumps(machine.to_message(), separators=(",", ":"))
        if producer is None:
            print(payload, flush=True)
        else:
            while True:
                try:
                    producer.produce(KAFKA_TOPIC, key=key, value=payload, on_delivery=on_delivery)
                    break
                except BufferError:
                    producer.poll(0.1)  # file locale pleine : on laisse Kafka rattraper
            producer.poll(0)
        sent += 1
        sent_since_log += 1

        if now - last_log >= LOG_INTERVAL:
            log.info("%.0f msg/s | état=%s étape=%s temp=%.1f°C | pièces=%d (défectueuses=%d) | erreurs=%d",
                     sent_since_log / (now - last_log), machine.status, machine.stage, machine.temperature,
                     machine.pieces_produced, machine.pieces_defective, errors)
            sent_since_log = 0
            last_log = now

        # Cadence fixe ; si on a pris du retard de plus d'une seconde, on ne cherche pas à rattraper
        next_tick += interval
        sleep = next_tick - time.monotonic()
        if sleep > 0:
            time.sleep(sleep)
        elif sleep < -1.0:
            next_tick = time.monotonic()

    if producer is not None:
        remaining = producer.flush(10)
        log.info("Arrêt : %d messages envoyés, %d non livrés", sent, remaining)
    return 0


if __name__ == "__main__":
    sys.exit(main())
