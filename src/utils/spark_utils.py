from src.utils import config_utils as ConfigUtils
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from delta import DeltaTable

ConfigUtils.setup_environment()
APP_NAME = 'Project'
properties = {
    'user': ConfigUtils.get_property('username'),
    'password': ConfigUtils.get_property('password'),
    'driver': ConfigUtils.get_property('driver')
}

def set_app_name(app_name):
    global APP_NAME
    APP_NAME = app_name


def get_spark_session(partitions=4):
    builder = (SparkSession.builder
               .appName(APP_NAME)
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.shuffle.partitions", partitions)
               .config("spark.executor.extraJavaOptions",
                       "-Dsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=RHUIVNZYHMOODAKC password=/bkAQpKgCWjkPfTgxRY973VOhKf+MmwFulZLrAdrwdlXUTta0AUvNjo/8U57R8/w;") \
               .config("spark.executor.extraJavaOptions", "-Dsasl.mechanism=PLAIN")
               .config("spark.driver.memory", "4g")
               .config("spark.executor.memory", "8g")
               .master("local[*]"))

    extra_packages = ["org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0",ConfigUtils.get_property("driver_repo"), "org.elasticsearch:elasticsearch-spark-30_2.12:8.15.2"]
    return configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()


def get_db_table(table_name, partition_column=None, num_partitions=None, lower_bound=None, upper_bound=None):
    spark = get_spark_session()

    reader = (spark.read
              .format("jdbc")
              .option("driver", ConfigUtils.get_property("driver"))
              .option("url", ConfigUtils.get_property('url'))
              .option("dbtable", table_name)
              .option("user", ConfigUtils.get_property("username"))
              .option("password", ConfigUtils.get_property("password")))

    if partition_column is not None:
        reader = (reader
         .option("partitionColumn", partition_column)
         .option("numPartitions", num_partitions)
         .option("lowerBound", lower_bound)
         .option("upperBound", upper_bound))

    return reader.load()

def run_query_on_db_table(spark , query):
    return spark.read.jdbc( ConfigUtils.get_property('url'), query, properties=properties )


def get_delta_table(spark, dim_path):
    return DeltaTable.forPath(spark, dim_path) if DeltaTable.isDeltaTable(spark, dim_path) else None
