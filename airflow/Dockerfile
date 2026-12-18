# Airflow 3.4.1 + Spark client (spark-submit) so SparkSubmitOperator can submit jobs.
FROM apache/airflow:3.4.1

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/*

# PySpark provides the spark-submit client; pinned to match the Spark cluster image.
RUN pip install --no-cache-dir "pyspark==3.5.7" "apache-airflow-providers-apache-spark==6.4.0" \
      "pandas==2.2.3" "openpyxl==3.1.5" "pyarrow==18.1.0" "psycopg[binary]==3.2.3" "boto3==1.35.90"

COPY airflow/entrypoint.sh /opt/airflow/entrypoint.sh
RUN chmod +x /opt/airflow/entrypoint.sh && mkdir -p /opt/airflow/dags/generated && chown -R airflow:0 /opt/airflow

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \
    AIRFLOW__CORE__LOAD_EXAMPLES=False

USER airflow
EXPOSE 8080
CMD ["/opt/airflow/entrypoint.sh"]
