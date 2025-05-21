import os.path
from datetime import date

import openmeteo_requests
import requests_cache
from retry_requests import retry

import pandas as pd
import numpy as np
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DateType
from src.utils import spark_utils as SparkUtils
from src.utils import config_utils as ConfigUtils

ConfigUtils.set_connection_profile('project')
spark = SparkUtils.get_spark_session()
weather_data_path = '../../weather-history'
base_url = 'https://archive-api.open-meteo.com/v1/archive'


def get_station_zipcode_data():
    station_dim = spark.read.format('parquet').load('../../spark-warehouse/stationDim')
    station_coords = (station_dim
                      .withColumn("lat", F.regexp_extract(F.col("gps_coord"), r"\(([-0-9\.]+),", 1).cast("double"))
                      .withColumn("lon", F.regexp_extract(F.col("gps_coord"), r",([-0-9\.]+)\)", 1).cast("double")))

    return station_coords.groupBy("zipcode").agg(F.avg("lat").alias("avg_lat"), F.avg("lon").alias("avg_lon"))


def get_zipcodes_latest_dates():
    if not (os.path.exists(weather_data_path) and len(os.listdir(weather_data_path)) > 0):
        schema = StructType([
            StructField("zipcode", StringType(), False),
            StructField("latest_date", DateType(), False)])
        return spark.createDataFrame([], schema)

    return (spark.read.option('multiline', 'true').json(f'{weather_data_path}/*')
            .groupBy(F.col('zipcode'))
            .agg(F.trunc(F.max('date'), 'month').alias('latest_date')))


def fetch_zipcode_weather_data(zipcode):
    cache_session = requests_cache.CachedSession('.cache', expire_after=-1)
    retry_session = retry(cache_session, retries=5, backoff_factor=0.2)
    open_meteo = openmeteo_requests.Client(session=retry_session)

    params = {
        "latitude": zipcode["avg_lat"],
        "longitude": zipcode["avg_lon"],
        "start_date": zipcode["latest_date"],
        "end_date": date.today(),
        "hourly": ["temperature_2m", "precipitation", "cloud_cover"]
    }

    print(f'Fetching data for: {params}')
    responses = open_meteo.weather_api(base_url, params=params)
    return format_zipcode_weather_data(responses[0].Hourly(), zipcode)


def format_zipcode_weather_data(hourly, zipcode):
    hourly_data = {
        "date": pd.date_range(
            start=pd.to_datetime(hourly.Time(), unit="s", utc=True),
            end=pd.to_datetime(hourly.TimeEnd(), unit="s", utc=True),
            freq=pd.Timedelta(seconds=hourly.Interval()),
            inclusive="left"),
        "temperature_2m": hourly.Variables(0).ValuesAsNumpy(),
        "precipitation": hourly.Variables(1).ValuesAsNumpy(),
        "cloud_cover": hourly.Variables(2).ValuesAsNumpy(),
    }

    weather_data = pd.DataFrame(data=hourly_data)
    return weather_data.assign(
        zipcode=zipcode['zipcode'],
        latitude=zipcode["avg_lat"],
        longitude=zipcode["avg_lon"],
        type=get_weather_type_definition(weather_data)
    )


def get_weather_type_definition(data):
    choices = [ 'UNKNOWN', 'UNPLEASANT', 'PLEASANT', 'NEUTRAL' ]
    conditions = [
        data[['temperature_2m', 'precipitation', 'cloud_cover']].isnull().any(axis=1),
        data['precipitation'] > 0,
        (data['temperature_2m'] > 15) & (data['cloud_cover'] < 20),
        ~data[['temperature_2m', 'precipitation', 'cloud_cover']].isnull().any(axis=1)
    ]

    return np.select(conditions, choices, default='UNKNOWN')


def append_zipcode_weather_data(zipcode_name, data):
    data['year_month'] = data['date'].dt.to_period('M').astype(str)

    dir_path = f'{weather_data_path}/{zipcode_name}'
    if not os.path.exists(dir_path) or not os.path.isdir(dir_path):
        os.makedirs(dir_path, exist_ok=True)

    for year_month, group_data in data.groupby('year_month'):
        group_data.drop(columns='year_month')
        filename = os.path.join(dir_path, f'{year_month}.json')

        group_data.to_json(filename,
                           orient='records',
                           date_format='iso',
                           date_unit='s')
        print(f'Wrote {len(group_data)} records -> {filename}')


def init():
    zipcodes_coords = get_station_zipcode_data()
    zipcodes_latest_dates = get_zipcodes_latest_dates()
    zipcodes_joined = (zipcodes_coords
                       .join(zipcodes_latest_dates, on='zipcode', how='left')
                       .withColumn('latest_date', F.coalesce(F.col('latest_date'), F.lit('2019-09-01'))))

    for zipcode in zipcodes_joined.collect():
        zipcode_weather_data = fetch_zipcode_weather_data(zipcode)
        append_zipcode_weather_data(zipcode['zipcode'], zipcode_weather_data)


init()
