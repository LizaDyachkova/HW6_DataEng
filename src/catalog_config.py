"""Load the HW6 SQLite catalog; the warehouse is on local RustFS."""
from pathlib import Path
import os
import json

from pyiceberg.catalog import load_catalog

ROOT = Path(__file__).resolve().parents[1]
RUNTIME = ROOT / "runtime"
BUCKET = "hh-hw6"
ENDPOINT = "http://127.0.0.1:29000"
WAREHOUSE = f"s3://{BUCKET}/warehouse"


def properties():
    access = os.environ["RUSTFS_ACCESS_KEY"]
    secret = os.environ["RUSTFS_SECRET_KEY"]
    return {
        "type": "sql",
        "uri": "sqlite:///" + str(RUNTIME / "catalog.db"),
        "warehouse": WAREHOUSE,
        "s3.endpoint": ENDPOINT,
        "s3.access-key-id": access,
        "s3.secret-access-key": secret,
        "s3.region": "us-east-1",
    }

def connect():
    return load_catalog("hw6", **properties())


def export_config():
    """Save local settings for HW7; never commit runtime credentials."""
    RUNTIME.mkdir(exist_ok=True)
    path = RUNTIME / ".pyiceberg.yaml"
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as stream:
        stream.write("catalog:\n  hw6:\n")
        for key, value in properties().items():
            stream.write(f"    {key}: {json.dumps(value)}\n")
