from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()
dim_path = '../../spark-warehouse/vehicleDim'

#EXTRACT
vehicle_df = SparkUtils.get_db_table('vehicles', 'vehicleId', 4, 0, 7000)
bike_lots_df = SparkUtils.get_db_table('bikelots')
bike_types_df = SparkUtils.get_db_table('bike_types')

vehicle_df.createOrReplaceTempView('vehicles')
bike_lots_df.createOrReplaceTempView('bike_lots')
bike_types_df.createOrReplaceTempView('bike_types')


#TRANSFORM
vehicle_dim_latest = spark.sql("""
SELECT v.vehicleId vehicle_id, bt.biketypedescription type
FROM vehicles v 
JOIN bike_lots bl ON v.bikelotid = bl.bikelotid 
JOIN bike_types bt ON bl.biketypeid = bt.biketypeid""")


#LOAD
vehicle_dim_current = SparkUtils.get_delta_table(spark, dim_path)
if vehicle_dim_current:
    (vehicle_dim_current.alias('target')
     .merge(
        vehicle_dim_latest.alias('source'),
        condition='target.vehicle_id = source.vehicle_id')
     .whenNotMatchedInsertAll()
     .execute())
else:
    print(vehicle_dim_latest.count())
    vehicle_dim_latest.coalesce(1).write.format('delta').mode('append').save(dim_path)
