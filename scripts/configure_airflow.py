"""Создаёт Airflow Connection, не перезаписывая изменения в UI."""

import json
import os

from airflow.models import Connection
from airflow.utils.session import create_session


connection = Connection(
    conn_id="world_bank_postgres",
    conn_type="postgres",
    host="postgres",
    port=5432,
    schema=os.environ["POSTGRES_DB"],
    login=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"],
    extra=json.dumps({"connect_timeout": 10}),
)

with create_session() as session:
    exists = (
        session.query(Connection)
        .filter(Connection.conn_id == connection.conn_id)
        .first()
    )
    if exists is None:
        session.add(connection)

print("Connection ready: world_bank_postgres")
