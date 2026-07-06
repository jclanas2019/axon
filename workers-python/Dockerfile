FROM python:3.12-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

# Non-root user
RUN useradd --create-home --uid 10001 appuser

COPY pyproject.toml README.md ./
COPY axon_worker ./axon_worker
RUN pip install --no-cache-dir . && rm -rf /root/.cache

USER appuser
ENV AXON_WS_URL=ws://axon-runtime:8080/ws
# Liveness: the module imports and the settings validate.
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD ["python", "-c", "import axon_worker; from axon_worker.settings import Settings; Settings.from_env()"]
CMD ["python", "-m", "axon_worker"]
