FROM apache/superset:4.1.1
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
COPY dashboards/superset/superset_config.py /app/pythonpath/superset_config.py
COPY dashboards/superset/provision.py dashboards/superset/wait_for_tables.py /app/provision/
USER superset
ENV SUPERSET_CONFIG_PATH=/app/pythonpath/superset_config.py
