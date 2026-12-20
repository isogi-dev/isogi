import os
from datetime import timedelta
from pathlib import Path

from feast import Entity, FeatureView, Field, FileSource, PushSource, ValueType
from feast.types import Float64

DATA_PATH = str(Path(__file__).parent / "data" / "user_txn_1h.parquet")

user = Entity(
    name="user_id",
    join_keys=["user_id"],
    value_type=ValueType.STRING,
    description="Unique identifier for a transacting user",
)

txn_source = FileSource(
    name="user_txn_source",
    path=DATA_PATH,
    timestamp_field="event_timestamp",
)

txn_push_source = PushSource(
    name="user_txn_push",
    batch_source=txn_source,
)

user_transactions_1h = FeatureView(
    name="user_transactions_1h",
    entities=[user],
    ttl=timedelta(days=365),
    schema=[
        Field(name="txn_count_1h", dtype=Float64),
        Field(name="txn_sum_1h", dtype=Float64),
    ],
    source=txn_push_source if os.environ.get("FEAST_USE_PUSH") == "1" else txn_source,
    online=True,
)
