FROM apache/spark:4.3.0-python3

USER root

RUN pip install --no-cache-dir \
    marimo \
    numpy \
    pandas \
    pyarrow \
    && mkdir -p /tmp/spark-home \
    && chown -R 185:185 /tmp/spark-home

ENV HOME=/tmp/spark-home \
    SPARK_HOME=/opt/spark

USER 185

WORKDIR /opt/spark

CMD ["sh", "-c", "PY4J_ZIP=$(ls /opt/spark/python/lib/py4j-*.zip | head -n 1) && export PYTHONPATH=\"/opt/spark/python:${PY4J_ZIP}:${PYTHONPATH}\" && exec marimo edit --host 0.0.0.0 --port 2718 --no-token /opt/spark/notebooks"]
