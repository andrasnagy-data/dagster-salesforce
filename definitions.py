import os

import dagster as dg
from dagster_polars import PolarsParquetIOManager
from dotenv import load_dotenv

from assets import sf_contact
from jobs import partitioned_asset_job
from resources import SalesforceResource

load_dotenv()
deployment_env = os.getenv("ENVIRONMENT", "local")

resources: dict[str, dict[str, dg.ConfigurableResource | dg.IOManager]] = {
    "local": {
        "polars_parquet_io_manager": PolarsParquetIOManager(base_dir="data"),
        "salesforce_resource": SalesforceResource(instance_url=""),
    },
    "dev": {
        "polars_parquet_io_manager": PolarsParquetIOManager(
            base_dir=dg.EnvVar("LOCAL_PATH")
        ),
        "salesforce_resource": SalesforceResource(instance_url=dg.EnvVar("SF_URL")),
    },
    "prod": {
        "polars_parquet_io_manager": PolarsParquetIOManager(
            base_dir=dg.EnvVar("LOCAL_PATH")
        ),
        "salesforce_resource": SalesforceResource(instance_url=dg.EnvVar("SF_URL")),
    },
}

defs = dg.Definitions(
    assets=[sf_contact],
    jobs=[partitioned_asset_job],
    resources=resources[deployment_env],
)
