FROM spark:4.0.2-python3

USER root
WORKDIR /opt/iot-drift

RUN python3 -m pip install --no-cache-dir numpy==2.2.6

COPY apps/central_processor/dependency_probe.py /opt/iot-drift/dependency_probe.py

RUN /opt/spark/bin/spark-submit \
      --master 'local[1]' \
      --conf spark.jars.ivy=/root/.ivy2 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2 \
      /opt/iot-drift/dependency_probe.py \
    && cp /root/.ivy2/jars/*.jar /opt/spark/jars/ \
    && rm -rf /root/.ivy2 /opt/iot-drift/dependency_probe.py

COPY apps /opt/iot-drift/apps

RUN mkdir -p /opt/iot-drift/checkpoints \
    && chown -R 185:0 /opt/iot-drift

ENV PYTHONPATH=/opt/iot-drift

USER 185

ENTRYPOINT ["/opt/spark/bin/spark-submit", "/opt/iot-drift/apps/central_processor/stream.py"]
