import os


SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = (
    f"sqlite:///{os.path.join(os.environ['SUPERSET_HOME'], 'superset.db')}"
    "?check_same_thread=false"
)
