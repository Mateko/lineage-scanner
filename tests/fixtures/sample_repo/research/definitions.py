"""Code location of the research team: prices are pickled to the lake, signals land in Snowflake."""

from dagster import Definitions, EnvVar, load_assets_from_modules
from dagster_aws.s3 import S3PickleIOManager, S3Resource
from dagster_snowflake_pandas import SnowflakePandasIOManager

from research import assets

defs = Definitions(
    assets=load_assets_from_modules([assets]),
    resources={
        "io_manager": S3PickleIOManager(s3_resource=S3Resource(), s3_bucket="quant-lake"),
        "warehouse": SnowflakePandasIOManager(
            database="ANALYTICS", account=EnvVar("SNOWFLAKE_ACCOUNT"), user=EnvVar("SNOWFLAKE_USER")
        ),
    },
)
