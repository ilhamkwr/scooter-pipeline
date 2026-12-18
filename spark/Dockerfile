# Spark 3.5.7 standalone master/worker with Python runner dependencies baked in.
FROM apache/spark:3.5.7

USER root
ENV PIP_BREAK_SYSTEM_PACKAGES=1
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-pip procps curl \
    && rm -rf /var/lib/apt/lists/* \
    && pip3 install --no-cache-dir \
        "pandas==2.2.3" "openpyxl==3.1.5" "pyarrow==18.1.0" "psycopg[binary]==3.2.3" \
        "boto3==1.35.90" "requests==2.32.3"

COPY runner /opt/runner
ENV PYTHONPATH=/opt/spark/python:/opt/runner \
    PYSPARK_PYTHON=python3 \
    SCOOTER_STORAGE_ROOT=s3a://scooter-lake

# Executors inherit this so python workers can import scooter_nodes.
RUN printf 'spark.executorEnv.PYTHONPATH /opt/spark/python:/opt/runner\nspark.executorEnv.PYSPARK_PYTHON python3\n' >> "$SPARK_HOME/conf/spark-defaults.conf" || true

USER spark
