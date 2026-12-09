"""Fetch hourly weather for state capitals from Open-Meteo and load it into bronze.

Loads are insert-only and incremental: each state continues from the day after
its latest stored observation. Observation times are in GMT.

The API is free and occasionally slow, so every request is retried (see fetch_hourly).
"""

from datetime import date, timedelta
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

FIRST_WEATHER_DATE = date(2016, 9, 1)  # the month of the first Olist order

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

# Request limits: wait up to 10 s to connect and 60 s for the reply. The API sometimes
# takes longer than 30 s to answer even a small request.
CONNECT_TIMEOUT_S = 10
READ_TIMEOUT_S = 60

# Retry a failed request up to MAX_RETRIES more times. The pause before each retry
# grows (BACKOFF_SECONDS x 1, 2, 4, ...), so a struggling API gets time to recover.
MAX_RETRIES = 4
BACKOFF_SECONDS = 2
RETRY_STATUS_CODES = [429, 500, 502, 503, 504]  # rate limited, or a server-side problem

# requested from the API and stored under the same column names
HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "dewpoint_2m",
    "apparent_temperature",
    "precipitation",
    "rain",
    "snowfall",
    "snow_depth",
    "weather_code",
    "cloud_cover",
    "cloud_cover_low",
    "wind_speed_10m",
    "wind_gusts_10m",
    "soil_moisture_0_to_7cm",
]


def ensure_weather_table(conn):
    """Create bronze.weather_observations and its index if missing, then commit."""
    table = "weather_observations"

    with conn.cursor() as cursor:
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS bronze.{table} (
                -- location (the state capital)
                state                text        NOT NULL,
                city                 text        NOT NULL,
                latitude             text        NOT NULL,
                longitude            text        NOT NULL,
                -- observation, in GMT
                observed_at          text        NOT NULL,
                temperature_2m       text,
                relative_humidity_2m text,
                dewpoint_2m          text,
                apparent_temperature text,
                precipitation        text,
                rain                 text,
                snowfall             text,
                snow_depth       text,
                weather_code         text,
                cloud_cover    text,
                cloud_cover_low      text,
                wind_speed_10m       text,
                wind_gusts_10m       text,
                soil_moisture_0_to_7cm  text,
                -- load metadata
                _source_key          text        NOT NULL,
                task_instance_id     uuid        NOT NULL,
                _created_at          timestamptz NOT NULL DEFAULT now(),
                UNIQUE (state, observed_at)
            )
        """)

        cursor.execute(
            f"CREATE INDEX IF NOT EXISTS {table}_source_key_id_idx ON bronze.{table} (_source_key)"
        )
    conn.commit()

def next_start_date(conn, state):
    """Return the first date still missing for a state.

    That is the day after the latest loaded observation, or FIRST_WEATHER_DATE
    when the state has no rows yet. Loads cover whole days in one transaction,
    so the latest day is never half loaded.
    """
    with conn.cursor() as cursor:
        # observed_at is text like 2016-09-01T00:00, so the first 10 characters are the date
        cursor.execute(
            "SELECT max(left(observed_at, 10)) FROM bronze.weather_observations WHERE state = %s",
            (state,),
        )
        latest = cursor.fetchone()[0]

    if latest is None:
        return FIRST_WEATHER_DATE
    return date.fromisoformat(latest) + timedelta(days=1)


def _session_with_retries():
    """Return a requests session that retries timeouts and temporary server errors.

    Only GET requests are retried, which is safe because reading weather changes nothing.
    If the server sends a Retry-After header (as it does when rate limiting), it is obeyed.
    """
    retry = Retry(
        total=MAX_RETRIES,
        backoff_factor=BACKOFF_SECONDS,
        status_forcelist=RETRY_STATUS_CODES,
        allowed_methods=["GET"],
        raise_on_status=False,  # after the last retry, let raise_for_status() report the code
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("http://", HTTPAdapter(max_retries=retry))
    return session


def fetch_hourly(latitude, longitude, start, end):
    """Return hourly observations for one location from the Open-Meteo archive.

    start and end are inclusive dates. The result is one dict per hour with a
    "time" key plus one key per name in HOURLY_VARIABLES. Timeouts and temporary
    server errors are retried (see MAX_RETRIES); raises if they keep failing, or on
    any other HTTP error.

    Example: fetch_hourly("-23.5", "-46.6", date(2016, 9, 1), date(2016, 9, 2))
    returns 48 rows.
    """
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start,
        "end_date": end,
        "hourly": ",".join(HOURLY_VARIABLES),
        "timezone": "GMT",
    }

    with _session_with_retries() as session:
        response = session.get(
            ARCHIVE_URL, params=params, timeout=(CONNECT_TIMEOUT_S, READ_TIMEOUT_S)
        )
    response.raise_for_status()

    hourly = response.json()["hourly"]
    keys = list(hourly.keys())

    return [dict(zip(keys, values)) for values in zip(*hourly.values())]


def insert_weather(conn, rows, state, city, latitude, longitude, source_key, task_instance_id):
    """Insert one capital's hourly rows and return how many were inserted.

    rows is the output of fetch_hourly: one dict per hour with a "time" key plus
    one key per variable. Does not commit; the caller owns the transaction.
    """
    if not rows:
        return 0

    columns = [
        "state", "city", "latitude", "longitude", "observed_at",
        *HOURLY_VARIABLES,
        "_source_key", "task_instance_id",
    ]
    column_sql = ", ".join(columns)
    placeholders = ", ".join(["%s"] * len(columns))

    # Tuple order must match `columns`. Bronze keeps values as text, and a
    # missing reading stays NULL instead of becoming the string "None".
    data = [
        (
            state, city, latitude, longitude, row["time"],
            *(None if row[name] is None else str(row[name]) for name in HOURLY_VARIABLES),
            source_key, task_instance_id,
        )
        for row in rows
    ]

    with conn.cursor() as cursor:
        cursor.executemany(
            f"INSERT INTO bronze.weather_observations ({column_sql}) VALUES ({placeholders})",
            data,
        )

    # a plain INSERT either adds every row or raises, so this is the inserted count
    return len(data)