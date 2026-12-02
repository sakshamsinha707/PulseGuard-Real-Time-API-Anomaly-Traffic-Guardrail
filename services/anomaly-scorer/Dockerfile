# syntax=docker/dockerfile:1
FROM python:3.12-slim AS builder
WORKDIR /build

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY anomaly_scorer ./anomaly_scorer
COPY train.py ./train.py
COPY tests ./tests

RUN python train.py --artifact-dir /build/artifacts --epochs 18
RUN python -m pytest -q

FROM python:3.12-slim AS runtime
WORKDIR /app

COPY requirements-runtime.txt .
RUN pip install --no-cache-dir -r requirements-runtime.txt

COPY --from=builder /build/anomaly_scorer /app/anomaly_scorer
COPY worker.py /app/worker.py
COPY --from=builder /build/artifacts /app/artifacts

RUN useradd -r -u 10001 pulseguard && chown -R pulseguard /app
USER pulseguard

ENV PYTHONUNBUFFERED=1
ENV ARTIFACT_DIR=/app/artifacts
EXPOSE 8000

CMD ["python", "worker.py"]
