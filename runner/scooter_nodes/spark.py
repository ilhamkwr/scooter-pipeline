"""SparkSession factory shared by the runner and preview."""

from __future__ import annotations

import os
from typing import Any, Dict, Optional

DEFAULT_PACKAGES = (
    "org.postgresql:postgresql:42.7.4,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)


def find_java_home() -> Optional[str]:
    candidates = [
        os.environ.get("JAVA_HOME"),
        "/opt/homebrew/opt/openjdk@17",
        "/opt/homebrew/opt/openjdk@21",
        "/opt/homebrew/opt/openjdk",
        "/usr/lib/jvm/java-17-openjdk-amd64",
        "/usr/lib/jvm/java-17-openjdk-arm64",
        "/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home",
    ]
    for c in candidates:
        if c and os.path.exists(os.path.join(c, "bin", "java")):
            return c
    return None


def _s3_conf(storage_root: str) -> Dict[str, str]:
    endpoint = os.environ.get("S3_ENDPOINT")
    if not (storage_root.startswith("s3a://") or storage_root.startswith("s3://") or endpoint):
        return {}
    if not endpoint:
        return {}
    conf = {
        "spark.hadoop.fs.s3a.endpoint": endpoint,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "true" if endpoint.startswith("https") else "false",
        "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    }
    if os.environ.get("S3_ACCESS_KEY"):
        conf["spark.hadoop.fs.s3a.access.key"] = os.environ["S3_ACCESS_KEY"]
    if os.environ.get("S3_SECRET_KEY"):
        conf["spark.hadoop.fs.s3a.secret.key"] = os.environ["S3_SECRET_KEY"]
    return conf


def build_spark(
    app_name: str = "scooter-pipeline",
    master: Optional[str] = None,
    storage_root: str = "",
    extra_conf: Optional[Dict[str, str]] = None,
    packages: Optional[str] = None,
    with_packages: bool = True,
):
    """Create (or reuse) a SparkSession.

    Jar resolution:
      * In Airflow/Spark cluster mode ``spark-submit`` supplies the jars, so we
        do not request packages again.
      * In local mode we ask Ivy for the packages when ``with_packages`` is true
        and something S3/JDBC-related might be needed (env ``SCOOTER_SPARK_PACKAGES``
        overrides the default list, set to "" to disable).
    """
    import os
    import sys

    from pyspark.sql import SparkSession

    # Spark workers must use the same interpreter as the driver (PySpark 3.5+ is
    # strict about minor versions; the system python3 is 3.9 on macOS).
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    java_home = find_java_home()
    if java_home and not os.environ.get("JAVA_HOME"):
        os.environ["JAVA_HOME"] = java_home

    resolved_master = master or os.environ.get("SPARK_MASTER") or "local[2]"
    builder = SparkSession.builder.appName(app_name).master(resolved_master)

    local = resolved_master.startswith("local")
    conf: Dict[str, str] = {
        "spark.ui.enabled": "false" if local else "true",
        "spark.sql.shuffle.partitions": "4" if local else os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16"),
        "spark.sql.session.timeZone": os.environ.get("SCOOTER_TIMEZONE", "Asia/Jakarta"),
        "spark.sql.execution.arrow.pyspark.enabled": "true",
        "spark.driver.extraJavaOptions": "-Duser.timezone=Asia/Jakarta",
    }
    conf.update(_s3_conf(storage_root))
    conf["spark.executorEnv.PYSPARK_PYTHON"] = sys.executable
    conf["spark.driverEnv.PYSPARK_PYTHON"] = sys.executable
    if os.environ.get("SCOOTER_DELTA_ENABLED") == "1":
        conf["spark.sql.extensions"] = "io.delta.sql.DeltaSparkSessionExtension"
        conf["spark.sql.catalog.spark_catalog"] = "org.apache.spark.sql.delta.catalog.DeltaCatalog"

    if with_packages:
        pkg = packages if packages is not None else os.environ.get("SCOOTER_SPARK_PACKAGES", DEFAULT_PACKAGES)
        if pkg:
            conf["spark.jars.packages"] = pkg
            ivy = os.environ.get("SCOOTER_IVY_DIR")
            if ivy:
                conf["spark.jars.ivy"] = ivy
    if storage_root and storage_root.startswith("s3a://"):
        # single bucket path used for checkpoints/temp of the runner
        conf.setdefault("spark.hadoop.fs.s3a.fast.upload", "true")

    driver_host = os.environ.get("SPARK_DRIVER_HOST")
    if driver_host and resolved_master.startswith("spark://"):
        conf["spark.driver.host"] = driver_host
        conf.setdefault("spark.driver.bindAddress", "0.0.0.0")

    conf.update(extra_conf or {})
    for k, v in conf.items():
        builder = builder.config(k, v)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SCOOTER_SPARK_LOG_LEVEL", "WARN" if local else "INFO"))
    return spark
