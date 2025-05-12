from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()

#EXTRACT
vehicle_df = SparkUtils.get_db_table('vehicles', 'vehicleId', 4, 0, 7000)
bike_lots_df = SparkUtils.get_db_table('bikelots')
bike_types_df = SparkUtils.get_db_table('bike_types')

vehicle_df.createOrReplaceTempView('vehicles')
bike_lots_df.createOrReplaceTempView('bike_lots')
bike_types_df.createOrReplaceTempView('bike_types')


#TRANSFORM
vehicle_dim = spark.sql("""
SELECT v.vehicleid vehcile_id, bt.biketypedescription type  
FROM vehicles v 
JOIN bike_lots bl ON v.bikelotid = bl.bikelotid 
JOIN bike_types bt ON bl.biketypeid = bt.biketypeid""")


#LOAD
print(vehicle_dim.show(40))
vehicle_dim.write.format('parquet').mode('overwrite').save('../../spark-warehouse/vehicleDim')