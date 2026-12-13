FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY machine.py .

# -u : logs non bufferisés (visibles tout de suite dans docker logs)
ENV PYTHONUNBUFFERED=1 \
    KAFKA_BOOTSTRAP=kafka:9092 \
    KAFKA_TOPIC=machine-events \
    MSG_RATE=100

# Forme exec : Python est le PID 1 et reçoit bien le SIGTERM de "docker stop"
CMD ["python", "-u", "machine.py"]
