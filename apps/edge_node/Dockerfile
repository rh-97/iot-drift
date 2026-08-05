FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /opt/iot-drift

COPY apps/edge_node/requirements.txt /tmp/edge-requirements.txt
RUN python -m pip install --no-cache-dir --requirement /tmp/edge-requirements.txt

RUN groupadd --system app
RUN useradd --system --gid app --home-dir /opt/iot-drift app

COPY --chown=app:app apps/__init__.py apps/__init__.py
COPY --chown=app:app apps/edge_node apps/edge_node

RUN mkdir -p /opt/iot-drift/models && chown -R app:app /opt/iot-drift/models

USER app

ENTRYPOINT ["python", "-m", "apps.edge_node"]
