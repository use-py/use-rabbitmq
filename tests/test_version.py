import importlib.metadata

import use_rabbitmq


def test_version_matches_installed_metadata():
    assert use_rabbitmq.__version__ == importlib.metadata.version("use-rabbitmq")
