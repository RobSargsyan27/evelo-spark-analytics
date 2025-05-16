from datetime import date

from delta import DeltaTable
from pyspark.sql import functions as F
from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()
dim_path = '../../spark-warehouse/dateDim'


def get_date_range(start):
    return spark.sql(f"""
    SELECT explode(sequence(to_date('{start}'), 
    to_date('{date.today().strftime("%Y-%m-%d")}'), interval 1 day)) AS calendarDate, 
    monotonically_increasing_id() AS dateSK""")

def get_start_date():
    return (SparkUtils.get_delta_table(spark, dim_path).toDF()
                  .select("date")
                  .orderBy(F.desc("date"))
                  .limit(1)
                  .collect()[0]['date']
                  .strftime("%Y-%m-%d")) if DeltaTable.isDeltaTable(spark, dim_path) else '2009-09-01'


# EXTRACT
start_date = get_start_date()

date_df = get_date_range(start_date)
date_df.createOrReplaceTempView('dates')


# TRANSFORM
date_dim_latest = spark.sql("""
SELECT dateSK AS date_sk,
  calendarDate AS date,
  year(calendarDate) AS year,
  quarter(calendarDate) AS quarter,
  month(calendarDate) AS month_nr,
  date_format(calendarDate, 'MMMM') AS month_name,
  dayofmonth(calendarDate) AS day_nr,
  date_format(calendarDate, 'EEEE') AS day_name,
  CASE
    WHEN weekday(calendarDate) < 5 THEN 'Y'
    ELSE 'N'
  END AS is_weekday
FROM dates
ORDER BY calendarDate""")


# LOAD
date_dim_current = SparkUtils.get_delta_table(spark, dim_path)
if date_dim_current:
    (date_dim_current.alias('target')
     .merge(
        date_dim_latest.alias('source'),
        condition='target.date = source.date')
     .whenNotMatchedInsertAll()
     .execute())
else:
    date_dim_latest.show(10)
    date_dim_latest.coalesce(1).write.format('delta').mode('append').save(dim_path)
