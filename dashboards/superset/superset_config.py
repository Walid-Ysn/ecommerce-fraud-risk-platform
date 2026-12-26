"""Configuration Superset : les secrets viennent de l'environnement, jamais du code."""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DB_URL"]
BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {"fr": {"flag": "fr", "name": "Français"}, "en": {"flag": "us", "name": "English"}}
TALISMAN_ENABLED = False          # démonstration locale en HTTP, port lié à 127.0.0.1
ROW_LIMIT = 10000
