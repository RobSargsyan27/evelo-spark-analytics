from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()

#EXTRACT
locks_df = SparkUtils.get_db_table('locks', 'lockid', 4, 0, 7600)
stations_df = SparkUtils.get_db_table('stations', 'stationid', 4, 0, 350)

locks_df.createOrReplaceTempView('locks')
stations_df.createOrReplaceTempView('stations')


#TRANSFORM
station_dim = spark.sql("""
SELECT s.stationid AS station_id,
street AS street,
number AS number,
zipcode AS zipcode,
district AS district,
gpscoord AS gps_coord
FROM locks l
JOIN stations s ON l.stationid = s.stationid
""")


#LOAD
print(station_dim.show(40))
station_dim.write.format('parquet').save('../../spark-warehouse/stationDim')