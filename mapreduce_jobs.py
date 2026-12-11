from collections import Counter, defaultdict
from multiprocessing import Pool

import pandas as pd
import pyarrow.parquet as pq

from config import WAREHOUSE
from storage import partition_files


def _location_from_path(path):
    for part in path.parts:
        if part.startswith("location="):
            return part.split("=", 1)[1]
    return "unknown"


def mapper(path):
    # one parquet file = one input split. each skill token emits ((location, skill), 1),
    # and the combiner step counts locally here so the shuffle stays small
    location = _location_from_path(path)
    skills_col = pq.read_table(path, columns=["skills"]).column("skills").to_pylist()
    combined = Counter()
    for skills in skills_col:
        for skill in skills:
            combined[(location, skill)] += 1
    return list(combined.items())


def shuffle(mapped_outputs):
    # same key ki saari values ek jagah group karna (hadoop ka shuffle & sort)
    groups = defaultdict(list)
    for out in mapped_outputs:
        for key, val in out:
            groups[key].append(val)
    return groups


def reducer(key, values):
    return key, sum(values)


def run_skill_demand(root=WAREHOUSE, workers=4):
    files = partition_files(root)
    if workers > 1:
        with Pool(min(workers, len(files))) as pool:
            mapped = pool.map(mapper, files)
    else:
        mapped = [mapper(f) for f in files]
    reduced = [reducer(k, v) for k, v in shuffle(mapped).items()]
    df = pd.DataFrame([(loc, skill, n) for (loc, skill), n in reduced], columns=["location", "skill", "demand"])
    # with streamed part files the same (location, skill) key can appear again; the reducer already sums them
    return df.sort_values(["location", "demand", "skill"], ascending=[True, False, True]).reset_index(drop=True)


def top_skills_global(demand_df, n=15):
    return demand_df.groupby("skill", as_index=False)["demand"].sum().sort_values("demand", ascending=False).head(n)


def top_skills_by_location(demand_df, n=5):
    return demand_df.groupby("location", group_keys=False).head(n).reset_index(drop=True)
