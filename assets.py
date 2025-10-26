import random

import dagster as dg

from dagster_types import Contact
from resources import SalesforceResource


class ContactConfig(dg.Config):
    query: str = "SELECT Id, Email from Contact"


@dg.asset(
    dagster_type=Contact,
    io_manager_key="polars_parquet_io_manager",
    automation_condition=dg.AutomationCondition.on_cron("* * * * *"),
    retry_policy=dg.RetryPolicy(
        max_retries=3,
        delay=5,  # 5s
        backoff=dg.Backoff.EXPONENTIAL,
        jitter=dg.Jitter.PLUS_MINUS,
    ),
    partitions_def=dg.DailyPartitionsDefinition("2025-10-01"),
)
def sf_contact(
    context: dg.AssetExecutionContext, salesforce_resource: SalesforceResource
):
    # this is how the actual call could look like
    # contact_df = salesforce_resource.query_to_polars(
    #     soql="SELECT Id, Email from Contact"
    # )

    contact_df = salesforce_resource.dummy_contacts()

    context.log.info(f"Found {contact_df.height} contact rows")

    if random.uniform(0.0, 1.0) > 0.9:
        raise

    return contact_df
