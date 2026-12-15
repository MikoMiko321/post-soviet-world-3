import os
import subprocess

import psycopg2
from psycopg2 import sql

connection = psycopg2.connect(
    host="postgres",
    dbname="postgres",
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"],
)
connection.autocommit = True
with connection.cursor() as cursor:
    cursor.execute("select 1 from pg_database where datname = %s", ("superset",))
    if cursor.fetchone() is None:
        cursor.execute(sql.SQL("create database {}").format(sql.Identifier("superset")))
connection.close()

subprocess.run(["superset", "db", "upgrade"], check=True)
subprocess.run(["superset", "init"], check=True)

from superset import security_manager
from superset.app import create_app

app = create_app()
with app.app_context():
    username = os.environ["SUPERSET_ADMIN_USERNAME"]
    if security_manager.find_user(username=username) is None:
        security_manager.add_user(
            username=username,
            first_name="Course",
            last_name="Student",
            email=os.environ["SUPERSET_ADMIN_EMAIL"],
            role=security_manager.find_role("Admin"),
            password=os.environ["SUPERSET_ADMIN_PASSWORD"],
        )

