from pathlib import Path

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    catalog = tmp_path_factory.mktemp("catalog") / "metastore"
    session = (SparkSession.builder.master("local[2]").appName("data-reconciliation-tests")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.hadoop.javax.jdo.option.ConnectionURL", f"jdbc:derby:{catalog};create=true")
               .enableHiveSupport().getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def portfolio_samples(spark):
    samples = Path(__file__).resolve().parents[1] / "samples"
    for filename in ("01_create.hql", "02_seed.hql", "03_business_views.hql"):
        for statement in (samples / filename).read_text(encoding="utf-8").split(";"):
            if statement.strip():
                spark.sql(statement)
    return samples
