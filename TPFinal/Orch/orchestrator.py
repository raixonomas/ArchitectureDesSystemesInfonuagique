import math
import os
import threading
import time

import docker
from docker.errors import APIError, NotFound
from confluent_kafka import Consumer, TopicPartition

# Variables d'environnement
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "machine-events")
GROUP = os.getenv("KAFKA_GROUP_ID", "workers-machines")   

NETWORK = os.getenv("DOCKER_NETWORK", "factory-net")
WORKER_IMAGE = os.getenv("WORKER_IMAGE", "worker:latest")
MACHINE_IMAGE = os.getenv("MACHINE_IMAGE", "machine:latest")

KAFKA_INTERNE = os.getenv("KAFKA_INTERNE", "kafka:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo:27017/?replicaSet=rs0")

MIN_WORKERS = int(os.getenv("MIN_WORKERS", "1"))
MAX_WORKERS = int(os.getenv("MAX_WORKERS", "10"))
MSG_PAR_WORKER = int(os.getenv("MSG_PAR_WORKER", "1000"))  
INTERVALLE = float(os.getenv("INTERVALLE", "5"))          
STOP_TIMEOUT = 15   

LABEL_ROLE = "tpfinal.role"
client = docker.from_env()
lock = threading.Lock()


# Kafka 
def get_lag():
    consumer = Consumer({
        "bootstrap.servers": KAFKA,
        "group.id": GROUP,           
        "enable.auto.commit": False,
    })
    try:
        meta = consumer.list_topics(TOPIC, timeout=5)
        topic = meta.topics.get(TOPIC)
        if topic is None or topic.error is not None:
            return 0, 0
        tps = [TopicPartition(TOPIC, p) for p in topic.partitions]
        commits = consumer.committed(tps, timeout=5)
        lag = 0
        for tp in commits:
            bas, haut = consumer.get_watermark_offsets(tp, timeout=5)
            lu = tp.offset if tp.offset >= 0 else bas   
            lag += max(0, haut - lu)
        return lag, len(tps)
    finally:
        consumer.close()


# Docker 
def conteneurs(role):
    return client.containers.list(filters={"label": f"{LABEL_ROLE}={role}", "status": "running"})


def lancer_worker():
    return client.containers.run(
        WORKER_IMAGE,
        detach=True,
        network=NETWORK,
        labels={LABEL_ROLE: "worker"},
        environment={
            "KAFKA_BOOTSTRAP": KAFKA_INTERNE,
            "KAFKA_TOPIC": TOPIC,
            "KAFKA_GROUP_ID": GROUP,
            "MONGO_URI": MONGO_URI,
        },
        restart_policy={"Name": "on-failure", "MaximumRetryCount": 3},
    )


def arreter(c):
    try:
        c.stop(timeout=STOP_TIMEOUT)
        c.remove()
    except NotFound:
        pass


def scale(n):
    with lock:
        actuels = conteneurs("worker")
        for _ in range(n - len(actuels)):
            c = lancer_worker()
            print(f"[auto] worker {c.short_id} démarré")
        if len(actuels) > n:
            # on arrête le plus récents en premier
            actuels.sort(key=lambda c: c.attrs["Created"], reverse=True)
            for c in actuels[: len(actuels) - n]:
                print(f"[auto] worker {c.short_id} arrêté")
                arreter(c)


def boucle_autoscale():
    while True:
        try:
            lag, nb_partitions = get_lag()
            voulu = math.ceil(lag / MSG_PAR_WORKER)
            voulu = max(MIN_WORKERS, min(voulu, MAX_WORKERS, nb_partitions or MAX_WORKERS))
            actuel = len(conteneurs("worker"))
            if voulu != actuel:
                print(f"[auto] lag={lag} -> {actuel} → {voulu} worker(s)")
            scale(voulu)
        except Exception as e:  
            print(f"[auto] erreur : {e}")
            try:
                scale(max(MIN_WORKERS, len(conteneurs("worker"))))  
            except Exception as e2:  
                print(f"[auto] erreur Docker : {e2}")
        time.sleep(INTERVALLE)


def nom_machine(mid):
    return f"machine-{mid}"


def ajouter_machine(mid):
    try:
        c = client.containers.get(nom_machine(mid))
        if c.status == "running":
            print(f"machine {mid} existe déjà")
            return
        c.remove(force=True)   
    except NotFound:
        pass
    try:
        client.containers.run(
            MACHINE_IMAGE,
            name=nom_machine(mid),
            detach=True,
            network=NETWORK,
            labels={LABEL_ROLE: "machine", "tpfinal.machine_id": mid},
            environment={"MACHINE_ID": mid, "KAFKA_BOOTSTRAP": KAFKA_INTERNE, "KAFKA_TOPIC": TOPIC},
        )
        print(f"machine {mid} ajoutée")
    except APIError as e:
        print(f"impossible d'ajouter {mid} : {e.explanation}")


def supprimer_machine(mid):
    try:
        c = client.containers.get(nom_machine(mid))
    except NotFound:
        print(f"machine {mid} inconnue")
        return
    arreter(c)
    print(f"machine {mid} supprimée")


def status():
    workers = conteneurs("worker")
    machines = conteneurs("machine")
    print(f"workers : {len(workers)}")
    print("machines :", ", ".join(sorted(c.labels.get("tpfinal.machine_id", c.name) for c in machines)) or "aucune")
    try:
        lag, nb = get_lag()
        print(f"lag : {lag} message(s) sur {nb} partition(s)")
    except Exception as e:  
        print(f"lag : indisponible ({e})")


def tout_arreter():
    for c in conteneurs("worker"):
        arreter(c)


HELP = """Commandes :
  add <id>      ajouter une machine
  rm <id>       supprimer une machine
  status        voir l'état
  quit          arrêter les workers et quitter
  quit all      arrêter workers + machines et quitter"""


def verifier_prerequis():
    try:
        client.networks.get(NETWORK)
    except NotFound:
        raise SystemExit(f"Réseau Docker '{NETWORK}' introuvable : lance d'abord 'docker compose up -d'")
    for image in (WORKER_IMAGE, MACHINE_IMAGE):
        try:
            client.images.get(image)
        except NotFound:
            raise SystemExit(f"Image '{image}' introuvable : lance 'docker compose build'")


def main():
    verifier_prerequis()
    threading.Thread(target=boucle_autoscale, daemon=True).start()
    print(AIDE)
    tout = False
    try:
        while True:
            cmd = input("> ").split()
            if not cmd:
                continue
            if cmd[0] == "add" and len(cmd) == 2:
                ajouter_machine(cmd[1])
            elif cmd[0] == "rm" and len(cmd) == 2:
                supprimer_machine(cmd[1])
            elif cmd[0] == "status":
                status()
            elif cmd[0] == "quit":
                tout = cmd[1:] == ["all"]
                break
            else:
                print(HELP)
    except (KeyboardInterrupt, EOFError):
        pass
    with lock:
        tout_arreter()
        if tout:
            for c in conteneurs("machine"):
                arreter(c)
    print("bye")


if __name__ == "__main__":
    main()
