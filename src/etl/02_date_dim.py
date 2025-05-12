from datetime import date
from src.utils import config_utils as ConfigUtils
from src.utils import spark_utils as SparkUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()

#EXTRACT
start_date = '2009-09-01'
end_date = date.today().strftime("%Y-%m-%d")

full_date_dim = spark.sql(f"""
SELECT 
explode(sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)) AS calendarDate, 
monotonically_increasing_id() AS dateSK""")
full_date_dim.createOrReplaceTempView("full_dates")


#TRANSFORM
date_dim = spark.sql("""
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
FROM
  full_dates
ORDER BY
  calendarDate""")


#LOAD
print(date_dim.show(40))
date_dim.write.format('parquet').mode('overwrite').save('../../spark-warehouse/dateDim')
