FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN pip install --no-cache-dir paho-mqtt==2.1.0 kafka-python==2.2.15 boto3==1.35.81

ENV PYTHONPATH=/opt/smart-greenhouse
WORKDIR /opt/smart-greenhouse
