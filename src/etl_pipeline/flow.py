
"""
flow.py
-------
Orchestration with **Prefect**. This is optional but demonstrates how you'd run the whole
pipeline with retries, logging, and step boundaries.
"""
from __future__ import annotations
from prefect import flow, task
from prefect.tasks import task_input_hash
from datetime import timedelta

from .generate_data import RAW, suppliers_df, trusts_df  # not used directly at runtime, but import ok
from .validation import validate_raw
from .transform import run_transform
from .load import load_to_duckdb

@task(retries=2, retry_delay_seconds=10, cache_key_fn=task_input_hash, cache_expiration=timedelta(minutes=5))
def t_generate():
    # Call the generator by importing function to avoid duplication
    from . import generate_data  # side-effect: writes files
    return str(RAW)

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
    t_generate()
    t_validate()
    t_transform()
    t_load()

if __name__ == "__main__":
    etl_flow()
