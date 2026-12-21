"""Without Google's package everything imports, and using Pub/Sub says what is missing."""

import subprocess
import sys
import tomllib
from pathlib import Path

# A None entry makes Python behave as if the package weren't installed.
WITHOUT_GOOGLE = "import sys; sys.modules['google'] = None; sys.modules['grpc'] = None\n"


def run_without_google(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", WITHOUT_GOOGLE + code], capture_output=True, text=True, check=False
    )


def test_every_module_imports_without_google() -> None:
    result = run_without_google(
        "import importlib, pkgutil\n"
        "import distributed_cloud_scheduler as package\n"
        "found = pkgutil.iter_modules(package.__path__)\n"
        "names = [module.name for module in found if module.name != 'migrations']\n"
        "for name in names: importlib.import_module(f'{package.__name__}.{name}')\n"
        "print(len(names))\n"
    )
    assert result.returncode == 0, result.stderr
    assert int(result.stdout) >= 20


def test_publisher_without_google_names_the_extra() -> None:
    result = run_without_google(
        "from distributed_cloud_scheduler.pubsub import PubSubNotInstalled, PubSubPublisher\n"
        "from distributed_cloud_scheduler.pubsub_config import PubSubSettings\n"
        "settings = PubSubSettings(pubsub_topic='projects/p/topics/jobs', _env_file=None)\n"
        "try: PubSubPublisher(settings, publish_timeout_seconds=1)\n"
        "except PubSubNotInstalled as error: print(error)\n"
    )
    assert result.returncode == 0, result.stderr
    assert "distributed-cloud-scheduler[pubsub]" in result.stdout


def test_dispatcher_command_without_google_exits_with_the_message_only() -> None:
    result = run_without_google(
        "import os\n"
        "os.environ['DATABASE_URL'] = 'postgresql+psycopg://user:dummy@localhost/unused'\n"
        "sys.argv = ['dispatcher', '--once']\n"
        "from distributed_cloud_scheduler.dispatcher import main\n"
        "main()\n"
    )
    assert result.returncode == 1
    assert "distributed-cloud-scheduler[pubsub]" in result.stderr
    assert "Traceback" not in result.stderr


def test_google_is_only_declared_as_an_extra() -> None:
    with (Path(__file__).resolve().parents[1] / "pyproject.toml").open("rb") as file:
        project = tomllib.load(file)["project"]
    assert not any("google" in name for name in project["dependencies"])
    assert any("google-cloud-pubsub" in name for name in project["optional-dependencies"]["pubsub"])
