import os

import pytest


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    # Imported here so the dbt / RAG / Airflow tests run without PySpark installed.
    from cassava_lakehouse.jobs import local_spark

    fmt = os.environ.get("TABLE_FORMAT", "parquet")
    session = local_spark(str(tmp_path_factory.mktemp("warehouse")), fmt)
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def table_format():
    return os.environ.get("TABLE_FORMAT", "parquet")
