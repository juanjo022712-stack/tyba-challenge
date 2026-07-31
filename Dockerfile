FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copiamos el código para que la imagen sea autocontenida (docker run sin mounts).
# docker-compose además monta ./src y ./data para desarrollo local.
COPY src/ ./src/

CMD ["python", "src/pipeline.py"]
