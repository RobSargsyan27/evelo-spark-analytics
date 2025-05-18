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
vehicle_dim = spark.read.format('delta').load(f'{warehouse_path}/vehicleDim')
weather_type_dim = spark.read.format('delta').load(f'{warehouse_path}/weatherDim')
weather_history = spark.read.option('multiline', 'true').json(f'{weather_history_path}/*')

user_dim.createOrReplaceTempView('user_dim')
station_dim.createOrReplaceTempView('station_dim')
date_dim.createOrReplaceTempView('date_dim')
vehicle_dim.createOrReplaceTempView('vehicle_dim')
weather_type_dim.createOrReplaceTempView('weather_dim')
weather_history.createOrReplaceTempView('weather_history')


# TRANSFORM
rides_latest = SparkUtils.run_query_on_db_table(spark,
    """ 
    ( SELECT rideid, 
       starttime, 
       sl.stationid AS start_station_id,
       el.stationid AS end_station_id, 
       r.vehicleid, 
       subscriptionid,
       ROUND(haversine_km(r.startpoint, r.endpoint), 3) AS distance,
       to_char(endtime - starttime, 'HH24:MI:SS') AS duration
      FROM rides r
      JOIN locks el ON r.endlockid = el.lockid
      JOIN locks sl ON r.startlockid = sl.lockid   
    ) AS rides_fact """)
rides_latest.createOrReplaceTempView('rides_latest')

rides_latest = spark.sql("""
SELECT 
rl.rideid AS ride_id,
user_dim.user_sk,
rl.start_station_id,
rl.end_station_id,
date_dim.date_sk,
weather_dim.weather_id,
rl.vehicleid AS vehicle_id,
rl.distance AS ride_distance,
rl.duration AS ride_duration
FROM rides_latest rl
JOIN user_dim ON rl.subscriptionid = user_dim.subscription_id
LEFT JOIN date_dim ON cast(rl.starttime AS DATE) = cast(date_dim.date as DATE)
JOIN weather_history ON date_trunc('hour', rl.starttime) = weather_history.date
JOIN weather_dim ON weather_history.type = weather_dim.weather_type 
""")

rides_latest.show(40)