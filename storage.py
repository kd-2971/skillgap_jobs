import shutil
from pathlib import Path
import time

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from config import WAREHOUSE


def write_jobs(df, root=WAREHOUSE, overwrite=True):
    root = Path(root)
    if overwrite and root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    # location=X/domain=Y/ folders banenge, hdfs-hive jaisa layout
    pq.write_to_dataset(table, root_path=str(root), partition_cols=["location", "domain"],
                        basename_template="part-{i}.parquet", existing_data_behavior="overwrite_or_ignore")


def append_jobs(df, root=WAREHOUSE):
    # new streamed postings go into a separate part file; old files are not touched
    tag = int(time.time() * 1000)
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_to_dataset(table, root_path=str(root), partition_cols=["location", "domain"],
                        basename_template=f"stream-{tag}-{{i}}.parquet", existing_data_behavior="overwrite_or_ignore")


def read_jobs(root=WAREHOUSE, location=None, domain=None, columns=None):
    dataset = ds.dataset(str(root), format="parquet", partitioning="hive")
    flt = None
    if location:
        flt = ds.field("location") == location
    if domain:
        d = ds.field("domain") == domain
        flt = d if flt is None else (flt & d)

    total = len(list(dataset.get_fragments()))
    scanned = len(list(dataset.get_fragments(filter=flt))) if flt is not None else total
    df = dataset.to_table(filter=flt, columns=columns).to_pandas()
    if "skills" in df.columns:
        df["skills"] = df["skills"].map(list)  # parquet returns a numpy array, convert it to a list
    if "job_id" in df.columns:
        df = df.sort_values("job_id").reset_index(drop=True)
    return df, {"files_total": total, "files_scanned": scanned}


def partition_files(root=WAREHOUSE):
    return sorted(Path(root).rglob("*.parquet"))


def warehouse_signature(root=WAREHOUSE):
    # lets the dashboard know whether the warehouse changed
    files = partition_files(root)
    return (len(files), max((f.stat().st_mtime_ns for f in files), default=0))
