"""Données synthétiques : aucun extrait réel dans Git."""
import shutil
import tempfile

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Spark local avec Delta, pour que les tests écrivent et publient comme en production."""
    folder = tempfile.mkdtemp()
    session = (SparkSession.builder.master("local[4]")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.databricks.delta.snapshotPartitions", "1")
               .config("spark.sql.adaptive.enabled", "false").config("spark.ui.enabled", "false")
               .config("spark.sql.warehouse.dir", folder)
               .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={folder}")
               .config("spark.jars.packages", "io.delta:delta-spark_4.1_2.13:4.1.0")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
    shutil.rmtree(folder, ignore_errors=True)
