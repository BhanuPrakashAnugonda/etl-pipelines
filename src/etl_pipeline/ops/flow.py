
"""
flow.py
-------
Orchestration with **Prefect**. This is optional but demonstrates how you'd run the whole
pipeline with retries, logging, and step boundaries.
"""
from __future__ import annotations

from prefect import flow, task

from ..pipeline.load import load_to_duckdb
from ..pipeline.transform import run_transform
from ..pipeline.validation import validate_raw


@task(retries=1, retry_delay_seconds=5)
def t_validate():
    validate_raw()

@task(retries=1, retry_delay_seconds=5)
def t_transform():
    run_transform()

@task(retries=1, retry_delay_seconds=5)
def t_load():
    load_to_duckdb()

@flow(name="etl_portfolio_flow")
def etl_flow():
    t_validate()
    t_transform()
    t_load()

if __name__ == "__main__":
    etl_flow()
