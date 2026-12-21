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

# Pre-fetch Delta Lake jars into the image so runtime never downloads from Maven
RUN set -e; \
    for attempt in 1 2 3 4 5; do \
        python -c "from delta import configure_spark_with_delta_pip; from pyspark.sql import SparkSession; b = SparkSession.builder.appName('prefetch').master('local[1]').config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension').config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'); s = configure_spark_with_delta_pip(b).getOrCreate(); s.stop()" && break; \
        echo "Delta jar prefetch attempt $attempt failed, retrying..." >&2; \
        sleep 5; \
    done; \
    cp /root/.ivy2*/jars/*.jar "$(python -c 'import pyspark, pathlib; print(pathlib.Path(pyspark.__file__).parent / "jars")')/"

COPY . .
