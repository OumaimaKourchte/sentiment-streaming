FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

RUN pip3 install --no-cache-dir \
    "numpy<2" \
    "pandas<2.2" \
    "mlflow==2.17.2" \
    "boto3" \
    && mkdir -p /tmp/.ivy/cache /tmp/.ivy/jars \
    && chown -R spark:spark /tmp/.ivy