from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()

#EXTRACT
weather_type_dim = (spark.read
                    .format('csv')
                    .option('header', 'true')
                    .option('inferSchema', 'true')
                    .csv('../../resources/csv/weather_type.csv'))

#LOAD
weather_type_dim.show()
weather_type_dim.write.format('parquet').mode('overwrite').save('../../spark-warehouse/weatherDim')
