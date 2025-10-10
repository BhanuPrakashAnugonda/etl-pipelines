
import pandas as pd
from etl_pipeline.validation import validate_raw
from etl_pipeline.generate_data import RAW


def test_synthetic_exists():
    assert (RAW / "suppliers.csv").exists()
    assert (RAW / "trusts.csv").exists()
