FROM python:3.11-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Build context is the repo root (see docker-compose.yml).
COPY common         ./common
COPY normalize      ./normalize
COPY store          ./store
COPY api            ./api

RUN useradd --uid 10001 --no-create-home datasync
USER 10001

EXPOSE 8000
HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:8000/health', timeout=4)"]
# One worker per container keeps /metrics accurate; scale by adding containers.
CMD ["uvicorn", "api.src.main:app", "--host", "0.0.0.0", "--port", "8000"]
