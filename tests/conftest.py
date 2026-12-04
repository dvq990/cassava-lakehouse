import os

import pytest

from cassava_lakehouse.jobs import local_spark


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    fmt = os.environ.get("TABLE_FORMAT", "parquet")
    session = local_spark(str(tmp_path_factory.mktemp("warehouse")), fmt)
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def table_format():
    return os.environ.get("TABLE_FORMAT", "parquet")
