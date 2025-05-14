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
station_dim_current = SparkUtils.get_delta_table(spark, dim_path)
if station_dim_current:
    station_dim_current.toDF().createOrReplaceTempView('station_dim_current')
    station_dim_latest.createOrReplaceTempView('station_dim_latest')

    station_dim_changes = spark.sql("""
    SELECT sdl.station_id,
        sdl.street AS street,
        sdl.number AS number,
        sdl.zipcode AS zipcode,
        sdl.district AS district,
        sdl.gps_coord AS gps_coord
    FROM station_dim_latest sdl
    LEFT JOIN station_dim_current sdc ON sdl.station_id = sdc.station_id
    WHERE sdc.station_id IS NULL  
    """)

    station_dim_changes.show()
    station_dim_changes.coalesce(1).write.format('delta').mode('append').save(dim_path)
else:
    station_dim_latest.show()
    station_dim_latest.coalesce(1).write.format('delta').mode('append').save(dim_path)