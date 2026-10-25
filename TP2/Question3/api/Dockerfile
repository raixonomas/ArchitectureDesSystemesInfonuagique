# Image de l'API bancaire (Python + FastAPI)
FROM python:3.13-slim

# Pas de fichiers .pyc, sortie des logs immédiate (visible avec docker logs)
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Les dépendances sont copiées avant le code : Docker réutilise cette couche
# en cache tant que requirements.txt ne change pas.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# Le conteneur ne tourne pas en root (bonne pratique de sécurité)
RUN useradd --create-home banque
USER banque

EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
