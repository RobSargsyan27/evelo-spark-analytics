from configparser import ConfigParser
from delta import configure_spark_with_delta_pip
from pathlib import Path
from pyspark.sql import SparkSession
import os

spark_home = "/opt/homebrew/opt/apache-spark/libexec"
hadoop_home = "/opt/homebrew/opt/hadoop/libexec"
java_home = "/Users/robertsargsyan/Library/Java/JavaVirtualMachines/openjdk-21.0.2/Contents/Home"
config_path = Path(__file__).resolve().parent.parent/'config.ini'

config = ConfigParser()
config.read(config_path)
cn = 'default'


def setup_environment():
    os.environ['PYSPARK_PYTHON'] = '/usr/local/bin/python3.11'
    os.environ['PYSPARK_DRIVER_PYTHON'] = '/usr/local/bin/python3.11'
    os.environ["SPARK_HOME"] = spark_home
    os.environ["HADOOP_HOME"] = hadoop_home
    os.environ["PYSPARK_HADOOP_VERSION"] ="3"
    os.environ["JAVA_HOME"] = java_home + os.sep
    pathlist = [spark_home + os.sep + "bin", hadoop_home + os.sep +  "bin", java_home + os.sep + "bin"]
    os.environ["PATH"] += os.pathsep + os.pathsep.join(pathlist)


def list_environment():
    for key, value in os.environ.items():
        print(f'{key}: {value}')


def get_spark_session(app_name, partitions=4):
    builder = (SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", partitions)
        .config("spark.executor.extraJavaOptions",
                "-Dsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=RHUIVNZYHMOODAKC password=/bkAQpKgCWjkPfTgxRY973VOhKf+MmwFulZLrAdrwdlXUTta0AUvNjo/8U57R8/w;") \
        .config("spark.executor.extraJavaOptions", "-Dsasl.mechanism=PLAIN")
        .master("local[*]"))

    extra_packages = ["org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0", get_property("driver_repo"), "org.elasticsearch:elasticsearch-spark-30_2.12:8.15.2"]
    return configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()


def get_property(property_name):
  return config.get(cn, property_name)


def set_connection_profile(connection_name):
    global cn
    cn = connection_name