FROM python:3.11.14-slim-bookworm

RUN groupadd --system --gid 998 app \
    && useradd --system --uid 998 --gid app --create-home app

WORKDIR /opt/iot-drift
COPY apps/storage_writer/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --requirement /tmp/requirements.txt

COPY --chown=app:app apps /opt/iot-drift/apps
ENV PYTHONPATH=/opt/iot-drift
USER app
ENTRYPOINT ["python", "-m", "apps.storage_writer.main"]
