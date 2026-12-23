FROM python:3.12-slim-bookworm

ENV PIP_DEFAULT_TIMEOUT=120 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN pip install --no-cache-dir --timeout 120 --retries 10 \
    streamlit==1.44.1 \
    deltalake==0.25.5 \
    pyarrow==19.0.1 \
    pandas==2.2.3 \
    plotly==6.0.1 \
    pydeck==0.9.1 \
    pyyaml==6.0.2 \
    pytest==8.3.5

EXPOSE 8501

CMD ["streamlit", "run", "dashboard/app.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true"]
