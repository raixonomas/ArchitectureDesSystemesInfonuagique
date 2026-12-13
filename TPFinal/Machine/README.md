# Partie 1 : simulateur de machines

Chaque conteneur `machine:latest` simule **une machine** d'usine. Elle envoie son état dans Kafka **100 fois par seconde** (réglable).

## Lancer en local

```bash
docker compose up --build            # Kafka + 3 machines (M-001, M-002, M-003)
docker compose --profile ui up       # pareil + interface web Kafka sur http://localhost:8080
docker compose logs -f machine-1     # voir les logs d'une machine
docker compose down                  # tout arrêter
```

Depuis l'hôte (hors Docker), Kafka est accessible sur `localhost:29092`. Depuis un conteneur, c'est `kafka:9092`.

Le réseau Docker s'appelle **`factory-net`**. Les conteneurs lancés par l'orchestrateur doivent y être attachés pour joindre `kafka` et `mongo`.

## Contrat des messages (à respecter par les workers)

- **Topic** : `machine-events`, **10 partitions** (créé automatiquement par la première machine s'il n'existe pas).
- **Clé** : le `machineId` (en UTF-8). Tous les messages d'une machine vont dans la même partition, donc dans l'ordre.
- **Valeur** : du JSON en UTF-8, sur une ligne.

```json
{"machineId":"M-001","timestamp":"2026-12-07T09:28:45.477Z","temperature":62.8,"stage":"production","status":"running","productionTimeMs":2690,"defective":false}
```

| Champ | Type | Description |
|---|---|---|
| `machineId` | string | Identifiant de la machine (variable `MACHINE_ID`) |
| `timestamp` | string | Date ISO 8601 en UTC, à la milliseconde (`...Z`) |
| `temperature` | number | Température en °C, 2 décimales |
| `stage` | string | `attente`, `reception`, `production` ou `envoi` |
| `status` | string | `running` (en marche), `stopped` (arrêt) ou `defective` (en panne) |
| `productionTimeMs` | integer | Temps écoulé depuis la réception de la pièce en cours. Vaut 0 en `attente` ou si la machine n'est pas `running` |
| `defective` | boolean | `true` si la pièce qui sort (étape `envoi`) est défectueuse |

### Comportement simulé

- En marche, la machine enchaîne `attente → reception → production → envoi` (environ 7,5 s par pièce).
- La température monte vers environ 78 °C en production et redescend dans les autres étapes. Il y a du bruit et des pics de chauffe de temps en temps.
- Environ 3 % des pièces sont défectueuses. Le risque augmente si la machine dépasse 85 °C.
- La machine tombe parfois en panne (`defective`, de 5 à 20 s, et toujours au-dessus de 95 °C) ou s'arrête (`stopped`, de 5 à 15 s). Pendant ce temps elle **continue d'envoyer** des messages et refroidit.

## Variables d'environnement

| Variable | Défaut | Rôle |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `kafka:9092` | Adresse de Kafka |
| `KAFKA_TOPIC` | `machine-events` | Topic de destination |
| `TOPIC_PARTITIONS` | `10` | Nombre de partitions si la machine crée le topic |
| `MACHINE_ID` | nom d'hôte du conteneur | Identifiant de la machine |
| `MSG_RATE` | `100` | Messages par seconde |
| `LOG_INTERVAL` | `10` | Secondes entre deux lignes de stats dans les logs |
| `DRY_RUN` | `0` | `1` = affiche les messages au lieu de les envoyer (test sans Kafka) |

## Pour l'orchestrateur (Maxime)

Ajouter une machine avec le SDK Docker Python :

```python
import docker
client = docker.from_env()
client.containers.run(
    "machine:latest",
    name="machine-M-004",
    environment={"MACHINE_ID": "M-004", "KAFKA_BOOTSTRAP": "kafka:9092"},
    network="factory-net",
    labels={"role": "machine"},
    detach=True,
)
```

Pour la supprimer : `client.containers.get("machine-M-004").stop()` puis `.remove()`. Le `stop()` envoie un SIGTERM. La machine vide alors son tampon d'envoi et s'arrête en une seconde environ, sans perdre de messages.

Si Kafka n'est pas encore prêt, la machine réessaie toute seule (1 s, 2 s, 4 s... jusqu'à 15 s entre les essais).

## Fichiers

- `machine.py` : le simulateur (Python 3.12, `confluent-kafka`)
- `Dockerfile` : image `machine:latest` (`docker build -t machine:latest .`)
- `docker-compose.yml` : environnement de test (Kafka en mode KRaft, sans ZooKeeper, et 3 machines)
