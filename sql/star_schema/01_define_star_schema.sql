DROP TABLE IF EXISTS date_dim CASCADE;
DROP TABLE IF EXISTS user_dim CASCADE;
DROP TABLE IF EXISTS weather_dim CASCADE;
DROP TABLE IF EXISTS vehicle_dim CASCADE;
DROP TABLE IF EXISTS lock_dim CASCADE;
DROP TABLE IF EXISTS rides_fact CASCADE;

CREATE TYPE WEATHER_TYPE AS ENUM (
    'UNPLEASANT',
    'PLEASANT',
    'NEUTRAL',
    'UNKNOWN'
);

CREATE TABLE date_dim
(
    date_sk    UUID        NOT NULL PRIMARY KEY,
    date       DATE        NOT NULL,
    year       INT         NOT NULL,
    quarter    INT         NOT NULL,
    month_nr   INT         NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    day_nr     INT         NOT NULL,
    day_name   VARCHAR(20) NOT NULL,
    is_weekday BOOLEAN     NOT NULL
);

CREATE TABLE user_dim
(
    user_sk      UUID        NOT NULL PRIMARY KEY,
    user_id      VARCHAR(50) NOT NULL,
    street       VARCHAR(100),
    number       VARCHAR(20),
    zipcode      VARCHAR(20),
    city         VARCHAR(100),
    country_code CHAR(10),
    start_date   DATE,
    end_date     DATE
);

CREATE TABLE weather_dim
(
    weather_id   INT         NOT NULL PRIMARY KEY,
    weather_type WEATHER_TYPE NOT NULL
);

CREATE TABLE vehicle_dim
(
    vehicle_id INT         NOT NULL PRIMARY KEY,
    type       VARCHAR(50) NOT NULL
);

CREATE TABLE lock_dim
(
    lock_id    INT         NOT NULL PRIMARY KEY,
    station_id VARCHAR(50) NOT NULL,
    station_nr INT,
    street     VARCHAR(100),
    number     VARCHAR(20),
    zipcode    VARCHAR(20),
    district   VARCHAR(100),
    gps_coord  VARCHAR(100)
);

CREATE TABLE rides_fact
(
    ride_id       BIGINT NOT NULL PRIMARY KEY,
    user_sk       UUID    NOT NULL,
    start_lock_id INT    NOT NULL,
    end_lock_id   INT    NOT NULL,
    date_sk       UUID    NOT NULL,
    weather_id    INT    NOT NULL,
    vehicle_id    INT    NOT NULL,
    ride_distance DECIMAL(10, 2),
    ride_duration INT,
    CONSTRAINT fk_rides_user
        FOREIGN KEY (user_sk) REFERENCES user_dim (user_sk),
    CONSTRAINT fk_rides_start_lock
        FOREIGN KEY (start_lock_id) REFERENCES lock_dim (lock_id),
    CONSTRAINT fk_rides_end_lock
        FOREIGN KEY (end_lock_id) REFERENCES lock_dim (lock_id),
    CONSTRAINT fk_rides_date
        FOREIGN KEY (date_sk) REFERENCES date_dim (date_sk),
    CONSTRAINT fk_rides_weather
        FOREIGN KEY (weather_id) REFERENCES weather_dim (weather_id),
    CONSTRAINT fk_rides_vehicle
        FOREIGN KEY (vehicle_id) REFERENCES vehicle_dim (vehicle_id)
);
