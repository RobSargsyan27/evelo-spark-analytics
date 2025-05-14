from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()

#LOAD
user_dim = spark.read.format('parquet').load('../../spark-warehouse/userDim')
station_dim = spark.read.format('parquet').load('../../spark-warehouse/stationDim')
date_dim = spark.read.format('parquet').load('../../spark-warehouse/dateDim')
weather_type_dim = spark.read.format('parquet').load('../../spark-warehouse/weatherDim')
vehicle_dim = spark.read.format('parquet').load('../../spark-warehouse/vehicleDim')

