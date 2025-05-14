from pyspark.sql import functions
from pyspark.sql.types import StructType, StructField, DateType, StringType
from src.utils import spark_utils as SparkUtils
from src.utils import config_utils as ConfigUtils
import os

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()
input_path = '../../weather-history'


def insert_zipcode_history():
    print()


def update_zipcode_history(sample_date):
    print('update_zipcode_history')


weather_schema = StructType([
    StructField("zipcode", StringType(), False),
    StructField("sample_date", DateType(), False)
])
weather_history = (spark.read.schema(weather_schema).json(input_path)
    if os.path.exists(input_path) and any(os.scandir(input_path))
    else spark.createDataFrame(spark.sparkContext.emptyRDD(), weather_schema))
weather_history.createOrReplaceTempView('weather_history')

station_dim = spark.read.format('parquet').load('../../spark-warehouse/stationDim')
station_coords = (station_dim
    .withColumn("latitude",
                functions.regexp_extract(functions.col("gps_coord"),r"\(([-0-9\.]+),", 1).cast("double"))
    .withColumn("longitude",
                functions.regexp_extract(functions.col("gps_coord"),r",([-0-9\.]+)\)",1).cast("double")))
zipcode_coords = (station_coords
          .groupBy("zipcode")
          .agg(functions.avg("latitude").alias("avg_latitude"),functions.avg("longitude").alias("avg_longitude")))


for row in zipcode_coords.collect():
    result = spark.sql(f"""SELECT sample_date AS last_sample_date 
    FROM weather_history
    WHERE zipcode = '{row.zipcode}'
    ORDER BY sample_date DESC 
    LIMIT 1""").collect()
    last_sample_date = result[0]['last_sample_date'] if result else None

    update_zipcode_history(last_sample_date) if last_sample_date else insert_zipcode_history()



