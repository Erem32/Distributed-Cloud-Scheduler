"""Set up or update the database tables with the migrations inside this package."""

import argparse

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory

from distributed_cloud_scheduler.config import Settings


def migrate(settings: Settings) -> str:
    """Bring the database to the newest version and return it. Repeating it changes nothing."""
    config = Config()
    config.set_main_option("script_location", "distributed_cloud_scheduler:migrations")
    config.attributes["settings"] = settings
    command.upgrade(config, "head")
    return str(ScriptDirectory.from_config(config).get_current_head())


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Set up or update the scheduler's tables in DATABASE_URL."
    )
    parser.parse_args()
    print(f"The database is at version {migrate(Settings())}.")


if __name__ == "__main__":
    main()
