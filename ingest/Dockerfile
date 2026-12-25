FROM python:3.11-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Build context is the repo root (see docker-compose.yml).
COPY common         ./common
COPY normalize      ./normalize
COPY store          ./store
COPY kafka_producer ./kafka_producer
COPY ingest         ./ingest

RUN useradd --uid 10001 --no-create-home datasync
USER 10001

EXPOSE 9100
CMD ["python", "-m", "ingest.src.main"]
