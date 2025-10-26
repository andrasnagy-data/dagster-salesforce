from typing import Type

import pandera.polars as pa
import polars as pl
from dagster import DagsterType, TypeCheck, TypeCheckContext


class ContactModel(pa.DataFrameModel):
    id: str = pa.Field(unique=True, nullable=False)
    email: str = pa.Field(str_contains="@", nullable=False)

    class Config:
        coerce = True
        strict = True


def pandera_model_to_dagster_type(
    model: Type[pa.DataFrameModel], name: str, description: str
) -> DagsterType:
    def type_check_fn(_context: TypeCheckContext, value: pl.LazyFrame) -> TypeCheck:
        if not isinstance(value, pl.DataFrame):
            return TypeCheck(
                success=False,
                description=f"Must be polars.DataFrame, not {type(value).__name__}.",
            )
        try:
            model.validate(value, lazy=True)
        except pa.errors.SchemaErrors as e:
            return TypeCheck(
                success=False,
                description=str(e),
            )
        return TypeCheck(success=True)

    return DagsterType(type_check_fn=type_check_fn, name=name, description=description)


Contact = pandera_model_to_dagster_type(
    ContactModel,
    "contact",
    "type that validates a Salesforce Contact dataset",
)
