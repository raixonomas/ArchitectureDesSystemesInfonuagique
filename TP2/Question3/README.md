# Banque Docker (TP2 8CLD876, question 3)

Application bancaire conteneurisée : une interface web, une API REST et une base de données,
chacune dans son propre conteneur.

```
Navigateur ──► web (nginx, port 8080) ──/api──► api (Python FastAPI, port 8000) ──► db (PostgreSQL 16)
                                                                                     └─ volume donnees-banque
```

| Conteneur | Image | Rôle |
|-----------|-------|------|
| `web` | construite depuis `web/Dockerfile` (nginx) | sert la page `index.html` et relaie `/api/...` vers l'API (reverse proxy) |
| `api` | construite depuis `api/Dockerfile` (Python 3.13) | logique bancaire, crée les tables au démarrage |
| `db`  | `postgres:16-alpine` (officielle) | stockage des comptes et de l'historique, sur un volume persistant |

## Fonctions de l'application

| Fonction (`api/app/banque.py`) | Route HTTP |
|---|---|
| `creerCompte(titulaire, depot_initial)` | `POST /api/comptes` |
| `consulterCompte(id)` (solde + historique) | `GET /api/comptes/{id}` |
| `deposerArgent(id, montant)` | `POST /api/comptes/{id}/depot` |
| `retirerArgent(id, montant)` (refusé si solde insuffisant) | `POST /api/comptes/{id}/retrait` |
| `effacerCompte(id)` | `DELETE /api/comptes/{id}` |
| `listerComptes()` (ajoutée) | `GET /api/comptes` |
| `virerArgent(source, destination, montant)` (ajoutée) | `POST /api/comptes/{id}/virement` |

Chaque opération est enregistrée dans la table `operations` (traçabilité). Les opérations
sont faites dans des transactions SQL avec verrouillage de ligne, donc deux retraits
simultanés ne peuvent pas rendre un solde négatif.

## Prérequis

- Docker et Docker Compose (inclus dans Docker Desktop sur Windows et macOS)

## Lancer l'application

```bash
docker compose up -d --build     # construit les images et démarre les 3 conteneurs
docker compose ps                # vérifie que les conteneurs tournent
```

Puis ouvrir :
- l'interface : http://localhost:8080
- la documentation interactive de l'API (Swagger) : http://localhost:8080/api/docs

Arrêter : `docker compose down` (les données sont conservées dans le volume).
Tout effacer, données comprises : `docker compose down -v`.

## Tester en ligne de commande

```bash
curl http://localhost:8080/api/sante
curl -X POST http://localhost:8080/api/comptes -H "Content-Type: application/json" -d '{"titulaire":"Alice","depot_initial":500}'
curl -X POST http://localhost:8080/api/comptes/1/depot   -H "Content-Type: application/json" -d '{"montant":150}'
curl -X POST http://localhost:8080/api/comptes/1/retrait -H "Content-Type: application/json" -d '{"montant":50}'
curl http://localhost:8080/api/comptes/1
curl -X DELETE http://localhost:8080/api/comptes/1
```

Voir les journaux d'un conteneur : `docker compose logs api` (ou `web`, `db`).

## Docker Hub (étape 2 de l'énoncé)

Sur la machine de développement :

```bash
docker login
export DOCKERHUB_USER=votre_identifiant          # PowerShell : $env:DOCKERHUB_USER="votre_identifiant"
docker compose build
docker compose push api web                      # envoie banque-api:1.0 et banque-web:1.0
```

Sur une autre machine, seul `docker-compose.yml` est nécessaire :

```bash
export DOCKERHUB_USER=votre_identifiant
docker compose pull
docker compose up -d --no-build
```

## Arborescence

```
docker-compose.yml     orchestration des 3 conteneurs
api/
  Dockerfile           image de l'API
  requirements.txt     dépendances Python
  app/main.py          routes HTTP (FastAPI)
  app/banque.py        fonctions bancaires
  app/db.py            connexion à PostgreSQL
  app/schema.sql       tables comptes et operations
web/
  Dockerfile           image nginx
  nginx.conf           serveur web + reverse proxy vers l'API
  index.html           interface utilisateur
```
