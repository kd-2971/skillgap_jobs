import time

# (query, relevant role_family). relevance ground truth comes from the generator's role_family label
EVAL_QUERIES = [
    ("ml engineer", "data_scientist"), ("ai engineer", "data_scientist"),
    ("data scientist python", "data_scientist"), ("applied scientist", "data_scientist"),
    ("etl developer", "data_engineer"), ("big data engineer spark", "data_engineer"),
    ("analytics engineer", "data_engineer"), ("hadoop hive pipelines", "data_engineer"),
    ("reporting analyst", "data_analyst"), ("bi analyst power bi", "data_analyst"),
    ("business analyst sql", "data_analyst"), ("insights analyst", "data_analyst"),
    ("api developer", "backend"), ("server side developer", "backend"), ("backend engineer rest api", "backend"),
    ("ui developer", "frontend"), ("react developer", "frontend"), ("web developer css", "frontend"),
    ("mern developer", "fullstack"), ("full stack engineer", "fullstack"), ("web application developer", "fullstack"),
    ("sre", "devops"), ("cloud engineer kubernetes", "devops"), ("platform engineer", "devops"),
    ("dba", "dba"), ("database administrator postgres", "dba"), ("database engineer", "dba"),
    ("android developer", "mobile"), ("flutter developer", "mobile"), ("mobile engineer", "mobile"),
    ("sdet", "qa"), ("automation tester", "qa"), ("quality analyst selenium", "qa"),
    ("soc analyst", "security"), ("infosec analyst", "security"), ("security engineer siem", "security"),
]

KS = (5, 10, 20)


def _metrics(ranked_ids, relevant):
    rel_flags = [d in relevant for d in ranked_ids]
    out = {f"P@{k}": sum(rel_flags[:k]) / k for k in KS}  # k se kam result aaye to denominator phir bhi k
    hits, ap = 0, 0.0
    for rank, is_rel in enumerate(rel_flags, 1):
        if is_rel:
            hits += 1
            ap += hits / rank
    out["AP"] = ap / len(relevant) if relevant else 0.0  # normalized over the full relevant set, so recall is counted too
    return out


def evaluate(docs, systems, queries=EVAL_QUERIES):
    by_family = {}
    for i, d in enumerate(docs):
        by_family.setdefault(d["role_family"], set()).add(i)

    per_query, summary, latency = [], {}, {}
    for name, fn in systems.items():
        rows, times = [], []
        for q, fam in queries:
            relevant = by_family[fam]
            t = time.perf_counter()
            fn(q, 10)  # latency is measured only for the top-10 search
            times.append((time.perf_counter() - t) * 1000)
            full = [d for d, _ in fn(q, None)]  # full ranking for the metrics
            m = _metrics(full, relevant)
            rows.append({"system": name, "query": q, "family": fam, "n_results": len(full), **m})
        per_query += rows
        keys = [f"P@{k}" for k in KS] + ["AP"]
        summary[name] = {("MAP" if k == "AP" else k): sum(r[k] for r in rows) / len(rows) for k in keys}
        latency[name] = sum(times) / len(times)
    return summary, latency, per_query
