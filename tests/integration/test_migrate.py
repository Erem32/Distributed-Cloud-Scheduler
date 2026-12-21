"""The migrate command works from any folder, without alembic.ini."""

import os
import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.pool import NullPool

from distributed_cloud_scheduler.config import Settings
from distributed_cloud_scheduler.migrate import migrate

TABLES = {"alembic_version", "jobs", "dispatch_outbox", "job_attempts"}


def test_command_sets_up_an_empty_database_and_can_be_repeated(
    integration_database_url: str, tmp_path: Path
) -> None:
    engine = create_engine(integration_database_url, poolclass=NullPool)
    try:
        with engine.connect() as connection:
            assert inspect(connection).get_table_names() == []
        for _ in range(2):
            result = subprocess.run(
                [sys.executable, "-m", "distributed_cloud_scheduler.migrate"],
                cwd=tmp_path,
                env=os.environ | {"DATABASE_URL": integration_database_url},
                capture_output=True,
                text=True,
                check=False,
            )
            assert result.returncode == 0, result.stderr
            assert result.stdout.strip() == "The database is at version 0009."
        with engine.connect() as connection:
            assert set(inspect(connection).get_table_names()) == TABLES
    finally:
        engine.dispose()


def test_function_uses_the_given_settings_instead_of_the_environment(
    integration_database_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(database_url=integration_database_url, _env_file=None)
    monkeypatch.setenv("DATABASE_URL", "postgresql+psycopg://wrong:wrong@127.0.0.1:1/wrong")
    assert migrate(settings) == "0009"
    engine = create_engine(integration_database_url, poolclass=NullPool)
    try:
        with engine.connect() as connection:
            assert connection.scalar(text("SELECT version_num FROM alembic_version")) == "0009"
    finally:
        engine.dispose()
