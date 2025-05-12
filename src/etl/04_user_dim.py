from pyspark.sql import functions, window
from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()

#EXTRACT
users_df = SparkUtils.get_db_table("velo_users", "userid", 5, 0, 60000)
subscriptions_df = SparkUtils.get_db_table("subscriptions", "subscriptionid", 5, 0, 78500)

users_df.createOrReplaceTempView('users')
subscriptions_df.createOrReplaceTempView('subscriptions')


#TRANSFORM
users_subs = spark.sql("""
SELECT 
u.userid AS user_id,
u.street,
u.number,
u.zipcode,
u.city,
u.country_code,
s.validfrom AS start_date
FROM users u
JOIN subscriptions s ON u.userid = s.userid
ORDER BY s.userid
""")
w = window.Window.partitionBy("user_id").orderBy("start_date")

user_dim = (users_subs
            .withColumn('end_date', functions.lead('start_date').over(w))
            .withColumn('user_sk', functions.monotonically_increasing_id()))


#LOAD
user_dim.orderBy('user_id').show(10)
user_dim.coalesce(1).write.format('parquet').mode('overwrite').save('../../spark-warehouse/userDim')
