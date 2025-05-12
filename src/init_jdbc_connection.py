from src import connection_config as ConnectionConfig

ConnectionConfig.setup_environment()
ConnectionConfig.set_connection_profile('project')

spark = ConnectionConfig.get_spark_session('Project')

bike_types_df = (spark.read.format('jdbc')
                 .option('driver', ConnectionConfig.get_property('driver'))
                 .option('url', ConnectionConfig.get_property('url'))
                 .option('user', ConnectionConfig.get_property('username'))
                 .option('password', ConnectionConfig.get_property('password'))
                 .option('dbtable', 'bike_types')
                 .load())
bike_types_df.show()