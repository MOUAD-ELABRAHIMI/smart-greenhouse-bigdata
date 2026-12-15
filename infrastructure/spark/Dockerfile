FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==3.5.7 boto3 kafka-python==2.2.15 fastapi==0.115.6 uvicorn==0.34.0 numpy
RUN pip install --no-cache-dir pyyaml==6.0.2
ENV PYTHONPATH=/opt/smart-greenhouse
WORKDIR /opt/smart-greenhouse
HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=5 \
  CMD curl -fsS http://localhost:8000/health || exit 1
CMD ["sleep", "infinity"]
