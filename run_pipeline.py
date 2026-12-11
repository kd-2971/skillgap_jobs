import argparse
import json
import shutil
import time

import pandas as pd

from charts import plot_eval, plot_latency, plot_location_heatmap, plot_top_skills
from config import DATA_DIR, N_JOBS, OUT_DIR, WAREHOUSE
from evaluate import evaluate
from generate_data import generate_jobs
from mapreduce_jobs import run_skill_demand, top_skills_by_location, top_skills_global
from recommend import Student, recommend
from retrieval import build_engines
from skillgap import learn_next
from storage import read_jobs, write_jobs
from streaming import SpoolQueue, consume_batch, get_queue, produce


def step(msg):
    print(f"\n== {msg}")


def main(use_spark=True):
    OUT_DIR.mkdir(exist_ok=True)
    (OUT_DIR / "charts").mkdir(exist_ok=True)
    summary = {}

    step("1. synthetic postings generate + partitioned parquet me store")
    t = time.time()
    df = generate_jobs(N_JOBS)
    write_jobs(df, WAREHOUSE)
    print(f"{len(df)} postings likhe ({time.time() - t:.2f}s)")

    step("2. partition pruning check")
    t = time.time(); full, s_full = read_jobs(); t_full = time.time() - t
    t = time.time(); part, s_part = read_jobs(location="Pune", domain="data_ai"); t_part = time.time() - t
    print(f"full scan: {s_full['files_scanned']}/{s_full['files_total']} files, {len(full)} rows, {t_full * 1000:.0f} ms")
    print(f"Pune + data_ai: {s_part['files_scanned']}/{s_part['files_total']} files, {len(part)} rows, {t_part * 1000:.0f} ms")
    summary["partition_pruning"] = {"full": s_full, "pruned": s_part, "ms_full": t_full * 1000, "ms_pruned": t_part * 1000}

    step("3. mapreduce-style skill demand (location-wise)")
    t = time.time()
    demand = run_skill_demand(WAREHOUSE, workers=4)
    print(f"{len(demand)} (location, skill) keys reduce hui ({time.time() - t:.2f}s)")
    demand.to_csv(OUT_DIR / "skill_demand_by_location.csv", index=False)
    top_global = top_skills_global(demand, 15)
    top_global.to_csv(OUT_DIR / "top_skills_global.csv", index=False)
    top_skills_by_location(demand, 5).to_csv(OUT_DIR / "top_skills_per_location.csv", index=False)
    print(top_global.head(8).to_string(index=False))
    plot_top_skills(top_global, OUT_DIR / "charts" / "top_skills.png")
    plot_location_heatmap(demand, OUT_DIR / "charts" / "location_skill_heatmap.png")

    spark = None
    if use_spark:
        step("4. spark: hive-style queries + mapreduce se cross-check")
        try:
            from spark_jobs import check_matches_mapreduce, get_spark, hive_style_queries, load_jobs
            t = time.time()
            spark = get_spark()
            spark.sparkContext.setLogLevel("ERROR")
            load_jobs(spark)
            res = hive_style_queries(spark)
            for name, frame in res.items():
                frame.to_csv(OUT_DIR / f"hive_{name}.csv", index=False)
            same, n = check_matches_mapreduce(res["skill_demand_by_location"], demand)
            print(res["location_summary"].to_string(index=False))
            print(f"spark LATERAL VIEW result == mapreduce result: {same} ({n} keys) [{time.time() - t:.1f}s]")
            summary["spark_matches_mapreduce"] = same
        except Exception as e:
            print(f"spark step skip hua: {e!r}")
            spark = None

    step("5. retrieval engines build + evaluation (36 queries)")
    docs = full.to_dict("records")
    t = time.time()
    bm25, substring = build_engines(docs)
    print(f"index build: {time.time() - t:.2f}s, {len(bm25.postings)} unique terms")
    systems = {
        "Substring baseline": lambda q, k: substring.search(q, k)[0],
        "BM25": lambda q, k: bm25.search(q, k, use_synonyms=False)[0],
        "BM25 + synonyms": lambda q, k: bm25.search(q, k, use_synonyms=True)[0],
    }
    scores, latency, per_query = evaluate(docs, systems)
    print(pd.DataFrame(scores).T.round(3).to_string())
    print({k: round(v, 2) for k, v in latency.items()}, "(ms/query)")
    (OUT_DIR / "eval_results.json").write_text(json.dumps({"summary": scores, "latency_ms": latency}, indent=1))
    pd.DataFrame(per_query).to_csv(OUT_DIR / "eval_per_query.csv", index=False)
    plot_eval(scores, OUT_DIR / "charts" / "eval_precision_map.png")
    plot_latency(latency, OUT_DIR / "charts" / "latency.png")
    summary["eval"] = scores

    step("6. demo student: recommendations + skill-gap report")
    student = Student(skills=["python", "sql", "pandas", "machine learning", "git", "excel"],
                      role="data scientist", location="Pune", experience=1)
    recs, expanded = recommend(bm25, student, k=10)
    pd.DataFrame(recs).assign(skills=lambda d: d["skills"].map(", ".join), matched=lambda d: d["matched"].map(", ".join),
                              missing=lambda d: d["missing"].map(", ".join)).to_csv(OUT_DIR / "student_recommendations.csv", index=False)
    for r in recs[:3]:
        print(f"{r['title']} @ {r['company']} ({r['location']}) match={r['match_score']}% missing={r['missing']}")
    print("pehle seekho:", learn_next(recs, 6))

    if spark is not None:
        step("7. spark ML similarity (tf-idf + cosine) vs bm25 recommendations")
        from spark_jobs import spark_top_k_similar
        t = time.time()
        sim = spark_top_k_similar(spark, student.skills, k=10)
        sim.to_csv(OUT_DIR / "spark_similar_jobs.csv", index=False)
        print(sim.head(5).to_string(index=False))
        print(f"[{time.time() - t:.1f}s]")
        spark.stop()

    step("8. streaming ingestion demo (warehouse ki copy pe)")
    demo_root = DATA_DIR / "_stream_demo" / "jobs"
    if demo_root.parent.exists():
        shutil.rmtree(demo_root.parent)
    shutil.copytree(WAREHOUSE, demo_root)
    queue = get_queue()
    if isinstance(queue, SpoolQueue):
        queue.log.write_text("")
        queue.offset_file.write_text("0")
    print("queue backend:", queue.name)
    live_bm25, live_sub = build_engines(docs)
    marker = "Quantum Compiler Engineer"
    before, _ = live_bm25.search(marker, k=5)
    found_before = any(live_bm25.docs[d]["title"] == marker for d, _ in before)
    t = time.time()
    produce(queue, 200, start_id=N_JOBS, seed=777)
    special = {**docs[0], "job_id": N_JOBS + 200, "title": "Quantum Compiler Engineer", "role_family": "data_scientist"}
    queue.send(special)
    queue.flush()
    n = consume_batch(queue, [live_bm25, live_sub], demo_root)
    t_ingest = time.time() - t
    after, _ = live_bm25.search(marker, k=5)
    found_after = any(live_bm25.docs[d]["title"] == marker for d, _ in after)
    t = time.time(); build_engines(docs); t_rebuild = time.time() - t
    print(f"new posting in top-5: before ingest={found_before}, after ingest={found_after}")
    print(f"{n} naye postings searchable, ingest+index {t_ingest:.2f}s vs full rebuild {t_rebuild:.2f}s")
    df_after, _ = read_jobs(demo_root)
    print(f"demo warehouse rows: {len(df_after)} (original {len(df)})")
    summary["streaming"] = {"backend": queue.name, "ingested": n, "found_before": found_before, "found_after": found_after,
                            "ingest_seconds": t_ingest, "full_rebuild_seconds": t_rebuild}
    shutil.rmtree(demo_root.parent)

    (OUT_DIR / "run_summary.json").write_text(json.dumps(summary, indent=1, default=str))
    print("\nall outputs are saved in:", OUT_DIR)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-spark", action="store_true", help="spark steps skip karo")
    main(use_spark=not ap.parse_args().no_spark)
