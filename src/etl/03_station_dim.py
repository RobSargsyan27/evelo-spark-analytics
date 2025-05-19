from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()
dim_path = '../../spark-warehouse/stationDim'

#EXTRACT
locks_df = SparkUtils.get_db_table('locks', 'lockid', 4, 0, 7600)
stations_df = SparkUtils.get_db_table('stations', 'stationid', 4, 0, 350)

locks_df.createOrReplaceTempView('locks')
stations_df.createOrReplaceTempView('stations')


#TRANSFORM
station_dim_latest = spark.sql("""
SELECT DISTINCT 
stationid AS station_id,
street,
number,
zipcode,
district,
gpscoord
FROM stations
""")


#LOAD
station_dim_current = SparkUtils.get_delta_table(spark, dim_path)
if station_dim_current:
    (station_dim_current.alias('target')
     .merge(
        station_dim_latest.alias('source'),
        condition='target.station_id = source.station_id')
     .whenNotMatchedInsertAll()
     .execute())
else:
    print(station_dim_latest.count())
    station_dim_latest.coalesce(1).write.format('delta').mode('append').save(dim_path)