
"""
generate_data.py
----------------
Creates **synthetic CSVs** under data/raw for trusts, suppliers, and monthly submissions.
This keeps the repo self-contained and runnable without any external data sources.
"""
from __future__ import annotations
from pathlib import Path
import random
from datetime import datetime, timedelta
import numpy as np
import pandas as pd
from .config import settings

random.seed(settings.seed)
np.random.seed(settings.seed)

RAW = settings.data_raw
RAW.mkdir(parents=True, exist_ok=True)

SUPPLIERS = [
    "Blue Oak Analytics", "Celtic Data Labs", "Silverline Health", "Red Kite Systems",
    "Snowdon Insights", "Severn Solutions", "Beacon Metrics", "Wye River Data"
][: settings.n_suppliers]

TRUSTS = [f"Trust {chr(65+i)}" for i in range(settings.n_trusts)]

# 1) suppliers.csv
suppliers_df = pd.DataFrame({
    "supplier_id": range(1, len(SUPPLIERS)+1),
    "supplier_name": SUPPLIERS,
    "onboarded_date": pd.date_range("2024-01-15", periods=len(SUPPLIERS), freq="15D").date,
})
suppliers_df.to_csv(RAW / "suppliers.csv", index=False)

# 2) trusts.csv
trusts_df = pd.DataFrame({
    "trust_id": range(1, len(TRUSTS)+1),
    "trust_name": TRUSTS,
    "region": np.random.choice(["Wales", "England", "Scotland"], size=len(TRUSTS), p=[0.5, 0.4, 0.1])
})
trusts_df.to_csv(RAW / "trusts.csv", index=False)

# 3) submissions_YYYYMM.csv (one per month)

start = datetime.combine(settings.start_date, datetime.min.time())
for m in range(settings.months):
    month_dt = (start + pd.DateOffset(months=m)).to_pydatetime()
    ym = month_dt.strftime("%Y%m")

    # Create ~ (suppliers x trusts)/2 rows randomly
    records = []
    for s_idx, s in suppliers_df.iterrows():
        for t_idx, t in trusts_df.iterrows():
            if random.random() < 0.55:  # 55% of pairs report each month
                # target deadline = 12th 09:00 local (just a constant for demo)
                deadline = datetime(month_dt.year, month_dt.month, 12, 9, 0)

                # actual sent date around the deadline (-3 to +10 days)
                delta_days = np.random.randint(-3, 11)
                sent = deadline + timedelta(days=int(delta_days))
                status = "on_time" if sent <= deadline else "late"

                value = max(0, np.random.normal(1000, 250))  # some metric

                records.append({
                    "submission_id": f"{ym}-{s['supplier_id']:02d}-{t['trust_id']:02d}",
                    "supplier_id": int(s["supplier_id"]),
                    "trust_id": int(t["trust_id"]),
                    "period": ym,  # YYYYMM
                    "deadline": deadline,
                    "submitted_at": sent,
                    "status": status,
                    "metric_value": round(float(value), 2)
                })

    df = pd.DataFrame(records)
    df.to_csv(RAW / f"submissions_{ym}.csv", index=False)

print(f"Synthetic data written to: {RAW}")
