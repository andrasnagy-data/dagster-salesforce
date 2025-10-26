from functools import cached_property
from uuid import uuid4

import dagster as dg
import polars as pl
from simple_salesforce import Salesforce


class SalesforceResource(dg.ConfigurableResource):
    instance_url: str

    @cached_property
    def _client(self) -> Salesforce:
        return Salesforce(instance_url=self.instance_url)

    def query_to_polars(self, soql: str) -> pl.DataFrame:
        """
        Execute a SOQL query and return results as a Polars DataFrame.

        Args:
            soql: SOQL query string

        Returns:
            Polars DataFrame with query results
        """
        result = self._client.query_all(soql)
        records = result["records"]

        if not records:
            return pl.DataFrame()

        # Remove Salesforce metadata
        clean_records = [
            {k: v for k, v in r.items() if k != "attributes"} for r in records
        ]
        return pl.DataFrame(clean_records)

    def dummy_contacts(self) -> pl.DataFrame:
        return pl.from_dict({"id": [str(uuid4())], "email": ["dummy@data.dk"]})
