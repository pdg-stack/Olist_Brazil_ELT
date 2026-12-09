import os


# Below env vars are coming from service-wise env variables defined in the docker compose.yml

# Secret key for signing session cookies (replace with a strong random string)
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "abcdefghijklmnopqrstuvwxyz123456")

# Connect Superset to the PostgreSQL metadata database service ("db")
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://{os.environ.get('POSTGRES_USER')}:"
    f"{os.environ.get('POSTGRES_PASSWORD')}@{os.environ.get('POSTGRES_HOST')}:{os.environ.get('POSTGRES_PORT')}/"
    f"{os.environ.get('POSTGRES_DB')}"
)

# Optional: Disable Scarf telemetry
SCARF_ANALYTICS = False
