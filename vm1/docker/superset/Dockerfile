FROM apache/superset:4.1.1

USER root

RUN pip install --no-cache-dir \
    "trino[sqlalchemy]==0.330.0" \
    "psycopg2-binary==2.9.10"

USER superset
