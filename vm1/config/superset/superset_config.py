import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
pg_user = os.environ["POSTGRES_USER"]
pg_pass = os.environ["POSTGRES_PASSWORD"]
superset_db = os.environ.get("SUPERSET_DB", "superset")

SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://{pg_user}:{pg_pass}@postgres:5432/{superset_db}"
)

WTF_CSRF_ENABLED = True
ROW_LIMIT = 50000
SQLLAB_TIMEOUT = 120
