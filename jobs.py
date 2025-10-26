import dagster as dg

partitioned_asset_job = dg.define_asset_job(
    "partitioned_job", selection=[dg.AssetKey("sf_contact")]
)
