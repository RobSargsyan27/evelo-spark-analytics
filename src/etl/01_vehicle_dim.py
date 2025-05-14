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
SELECT v.vehicleId vehicle_id, bl.bikelotid bike_lot_id, bt.biketypeid bike_type_id, bt.biketypedescription type
FROM vehicles v 
JOIN bike_lots bl ON v.bikelotid = bl.bikelotid 
JOIN bike_types bt ON bl.biketypeid = bt.biketypeid""")


#LOAD
vehicle_dim_current = SparkUtils.get_delta_table(spark, dim_path)
if vehicle_dim_current:
    vehicle_dim_current.toDF().createOrReplaceTempView("vehicle_dim_current")
    vehicle_dim_latest.createOrReplaceTempView("vehicle_dim_latest")

    vehicle_dim_changes = spark.sql("""
    SELECT vdl.vehicle_id vehicle_id, bt.biketypedescription type
    FROM vehicle_dim_latest vdl
    JOIN bike_lots bl ON vdl.bike_lot_id = bl.bikelotid
    JOIN bike_types bt ON vdl.bike_type_id = bt.biketypeid
    LEFT JOIN vehicle_dim_current vdc ON vdl.vehicle_id = vdc.vehicle_id
    WHERE vdc.vehicle_id IS NULL
    """)

    vehicle_dim_changes.show(10)
    if not vehicle_dim_changes.rdd.isEmpty(): vehicle_dim_changes.coalesce(1).write.format('delta').mode('append').save(dim_path)

else:
    vehicle_dim_latest.show(10)
    vehicle_dim_latest.select('vehicle_id', 'type').coalesce(1).write.format('delta').mode('append').save(dim_path)
