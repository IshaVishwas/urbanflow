FROM python:3.12-slim-bookworm

ENV PIP_DEFAULT_TIMEOUT=120 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java-17

ENV JAVA_HOME=/usr/lib/jvm/java-17

WORKDIR /app

COPY pyproject.toml ./
RUN mkdir -p src/urbanflow \
    && pip install --no-cache-dir --timeout 120 --retries 10 --upgrade pip \
    && pip install --no-cache-dir --timeout 120 --retries 10 ".[spark,dev]"

COPY . .
