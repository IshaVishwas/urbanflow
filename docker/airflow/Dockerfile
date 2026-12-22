FROM apache/airflow:3.4.1-python3.12

ENV PIP_DEFAULT_TIMEOUT=120

RUN pip install --no-cache-dir --timeout 120 --retries 10 \
    "apache-airflow-providers-docker==4.6.1" \
    "pytest>=8" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"
