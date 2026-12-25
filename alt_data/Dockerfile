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
COPY alt_data       ./alt_data

RUN useradd --uid 10001 --no-create-home datasync
USER 10001

EXPOSE 9101
CMD ["python", "-m", "alt_data.src.main"]
