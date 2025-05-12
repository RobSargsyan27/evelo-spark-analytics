import ConnectionConfig

ConnectionConfig.setup_environment()

spark = ConnectionConfig.get_spark_session('velo')

spark.getActiveSession()

# jdbc_url = ConnectionConfig.get_property('url')
# connection_properties = {
#     'user': ConnectionConfig.get_property('username'),
#     'password': ConnectionConfig.get_property('password'),
#     'driver': ConnectionConfig.get_property('driver')
# }
#
# rides_df = spark.read.jdbc(jdbc_url, 'bike_types', properties=connection_properties)
# rides_df.show()
