from pyspark.sql import functions as F, window
from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()
dim_path = '../../spark-warehouse/userDim'


def get_latest_user_dim():
    users_subs = spark.sql("""
    SELECT 
    u.userid AS user_id,
    u.street,
    u.number,
    u.zipcode,
    u.city,
    u.country_code,
    s.subscriptionid AS subscription_id,
    st.description AS subscription_type,
    s.validfrom AS start_date
    FROM users u
    JOIN subscriptions s ON u.userid = s.userid
    JOIN subscription_types st  ON s.subscriptiontypeid = st.subscriptiontypeid
    ORDER BY s.userid
    """)
    user_window = window.Window.partitionBy("user_id").orderBy("start_date")

    return ((users_subs.withColumn('end_date', F.lead('start_date').over(user_window))
             .withColumn('user_sk', F.monotonically_increasing_id())
             .withColumn('row_hash', F.xxhash64(*[F.col(column) for column in users_subs.columns]))))


def get_user_dim_changes(latest_dim, current_dim):
    latest_dim = latest_dim.filter(F.col('end_date').isNull())
    dim_joined = (latest_dim.alias('udl')
                  .join(current_dim.alias('udc'),
                        (F.col('udc.user_id') == F.col('udl.user_id')) & (F.col('udc.end_date').isNull()),
                        how='left_outer'))
    dim_changes = ((dim_joined.filter(F.col('udc.row_hash') != F.col('udl.row_hash'))
                    .withColumn('merge_key', F.col('udc.user_id'))))

    return (dim_changes.union(dim_changes.filter(F.col('udc.user_id').isNotNull())
                              .withColumn('merge_key', F.lit(None))
                              .withColumn('user_sk', F.monotonically_increasing_id()))
            .select('merge_key', latest_dim['*']))


# EXTRACT
users_df = SparkUtils.get_db_table("velo_users", "userid", 5, 0, 60000)
subscriptions_df = SparkUtils.get_db_table("subscriptions", "subscriptionid", 5, 0, 78500)
subscription_types_df = SparkUtils.get_db_table("subscription_types")

users_df.createOrReplaceTempView('users')
subscriptions_df.createOrReplaceTempView('subscriptions')
subscription_types_df.createOrReplaceTempView('subscription_types')

# TRANSFORM
user_dim_latest = get_latest_user_dim()

# LOAD
user_dim_current = SparkUtils.get_delta_table(spark, dim_path)
if user_dim_current:
    user_dim_changes = get_user_dim_changes(user_dim_latest, user_dim_current.toDF())

    (user_dim_current.alias('target')
     .merge(
        user_dim_changes.alias('source'),
        condition='target.user_id = source.merge_key AND target.end_date IS NULL')
     .whenMatchedUpdate(
        set={'target.end_date': 'source.start_date'})
     .whenNotMatchedInsert(
        values={
            'user_sk': 'source.user_sk',
            'user_id': 'source.user_id',
            'street': 'source.street',
            'number': 'source.number',
            'zipcode': 'source.zipcode',
            'city': 'source.city',
            'country_code': 'source.country_code',
            'subscription_id': 'source.subscription_id',
            'subscription_type': 'source.subscription_type',
            'start_date': 'source.start_date',
            'end_date': F.lit(None),
            'row_hash': 'source.row_hash'
        })
     .execute())
else:
    print(user_dim_latest.count())
    user_dim_latest.coalesce(1).write.format('delta').mode('append').save(dim_path)
