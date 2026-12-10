# syntax=docker/dockerfile:1
FROM python:3.12-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app

COPY pyproject.toml ./
RUN pip install "aiomqtt>=2.3,<3" "fastapi>=0.110" "uvicorn[standard]>=0.29" "pydantic>=2.6,<3"

COPY gateway ./gateway
COPY dashboard ./dashboard
COPY simulator ./simulator

RUN useradd --system --uid 10001 sentinel && mkdir /data && chown sentinel /data
USER sentinel
ENV SG_DB_PATH=/data/sentinel.db
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz')"
CMD ["python", "-m", "gateway"]
