from pyspark.sql import functions as F
from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()
warehouse_path = '../../spark-warehouse'
weather_history_path = '../../weather-history'
fact_path = f'{warehouse_path}/ridesFact'

# EXTRACT
user_dim = spark.read.format('delta').load(f'{warehouse_path}/userDim')
station_dim = spark.read.format('delta').load(f'{warehouse_path}/stationDim')
date_dim = spark.read.format('delta').load(f'{warehouse_path}/dateDim')
weather_type_dim = spark.read.format('delta').load(f'{warehouse_path}/weatherDim')
weather_history = spark.read.option('multiline', 'true').json(f'{weather_history_path}/*')
rides = SparkUtils.run_query_on_db_table(spark,
    """ 
    ( SELECT rideid, 
       starttime, 
       sl.stationid AS start_station_id,
       el.stationid AS end_station_id, 
       r.vehicleid, 
       subscriptionid,
       ROUND( haversine_km(r.startpoint, r.endpoint), 3 ) AS distance,
       GREATEST( EXTRACT(EPOCH FROM (endtime - starttime))::BIGINT, 0) AS duration
      FROM rides r
      LEFT JOIN locks el ON r.endlockid = el.lockid
      LEFT JOIN locks sl ON r.startlockid = sl.lockid   
    ) AS rides_fact """)

user_dim.createOrReplaceTempView('user_dim')
station_dim.createOrReplaceTempView('station_dim')
date_dim.createOrReplaceTempView('date_dim')
weather_type_dim.createOrReplaceTempView('weather_dim')
weather_history.createOrReplaceTempView('weather_history')
rides.createOrReplaceTempView('rides')

print(rides.count())

# TRANSFORM
rides_fact_latest = spark.sql("""
SELECT 
r.rideid AS ride_id,
user_dim.user_sk,
r.start_station_id,
r.end_station_id,
date_dim.date_sk,
coalesce(weather_dim.weather_id, 4) AS weather_id,
r.vehicleid AS vehicle_id,
r.distance AS ride_distance,
r.duration AS ride_duration
FROM rides r
JOIN user_dim ON r.subscriptionid = user_dim.subscription_id
LEFT JOIN station_dim ON r.start_station_id = station_dim.station_id 
LEFT JOIN date_dim ON cast(r.starttime AS DATE) = cast(date_dim.date as DATE)
LEFT JOIN weather_history ON date_trunc('hour', r.starttime) = weather_history.date AND station_dim.zipcode = weather_history.zipcode
LEFT JOIN weather_dim ON weather_history.type = weather_dim.weather_type 
""")

rides_fact_latest = (rides_fact_latest
                     .withColumn('row_hash', F.xxhash64(*[F.col(column) for column in rides_fact_latest.columns])))

# LOAD
rides_fact_current = SparkUtils.get_delta_table(spark, fact_path)
if rides_fact_current:
    (rides_fact_current.alias('target').merge(
        rides_fact_latest.alias('source'),
        'target.ride_id = source.ride_id')
     .whenMatchedUpdateAll(condition='target.row_hash != source.row_hash')
     .whenNotMatchedInsertAll()
     .execute())
else:
    print(rides_fact_latest.count())
    rides_fact_latest.coalesce(1).write.format('delta').mode('append').save(fact_path)