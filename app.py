import json
import time

import pandas as pd
import streamlit as st

from config import ALL_SKILLS, LOCATIONS, OUT_DIR, WAREHOUSE
from evaluate import evaluate
from generate_data import generate_jobs
from mapreduce_jobs import run_skill_demand, top_skills_global
from recommend import Student, recommend
from retrieval import build_engines
from skillgap import learn_next, norm_skill
from storage import partition_files, read_jobs, warehouse_signature, write_jobs
from streaming import consume_batch, get_queue, produce

st.set_page_config(page_title="Skill-Gap Job Finder", layout="wide")


@st.cache_resource(show_spinner="Building index...")
def load_engines(signature):
    # cache is invalidated as soon as the signature changes (a new parquet file arrived)
    df, _ = read_jobs()
    return build_engines(df.to_dict("records"))


@st.cache_data(show_spinner=False)
def mr_demand(signature):
    return run_skill_demand(WAREHOUSE, workers=1)


st.title("Skill-Gap Aware Job Retrieval")
st.caption("BM25 search, skill-gap reports and demand analytics on synthetic job data. No hiring decisions are automated.")

if not partition_files(WAREHOUSE):
    st.warning("Warehouse is empty. Build the dataset first (or run `python run_pipeline.py` in the terminal).")
    if st.button("10,000 synthetic postings generate karo"):
        write_jobs(generate_jobs(), WAREHOUSE)
        st.rerun()
    st.stop()

sig = warehouse_signature(WAREHOUSE)
bm25, substring = load_engines(sig)
docs = bm25.docs

with st.sidebar:
    st.header("Student profile")
    role = st.text_input("Target role", "data scientist")
    skills_sel = st.multiselect("Skills", ALL_SKILLS, default=["python", "sql", "pandas", "machine learning"])
    extra = st.text_input("Extra skills (comma separated)", "")
    location = st.selectbox("Preferred location", ["Any"] + list(LOCATIONS))
    experience = st.slider("Experience (years)", 0.0, 8.0, 1.0, 0.5)
    st.divider()
    st.metric("Postings in index", f"{len(docs):,}")

skills = sorted({norm_skill(s) for s in skills_sel + [x for x in extra.split(",") if x.strip()]})
student = Student(skills=skills, role=role, location=location, experience=experience)

tab_search, tab_rec, tab_gap, tab_trend, tab_eval, tab_stream = st.tabs(
    ["Search", "Recommendations", "Gap report", "Demand trends", "Evaluation", "Streaming"])

with tab_search:
    c1, c2 = st.columns([3, 2])
    query = c1.text_input("Job search", "ml engineer", placeholder="e.g. sre, dba, react developer")
    engine = c2.radio("Engine", ["BM25 + synonyms", "BM25", "Substring baseline"], horizontal=True)
    f1, f2, f3 = st.columns(3)
    locs = f1.multiselect("Location", list(LOCATIONS))
    domains = f2.multiselect("Domain", sorted({d["domain"] for d in docs}))
    max_exp = f3.slider("Max min-experience", 0, 6, 6)

    def keep(d):
        return (not locs or d["location"] in locs) and (not domains or d["domain"] in domains) and d["min_exp"] <= max_exp

    t0 = time.perf_counter()
    if engine == "Substring baseline":
        ranked, expanded = substring.search(query, k=20, filters=keep)
    else:
        ranked, expanded = bm25.search(query, k=20, use_synonyms=(engine == "BM25 + synonyms"), filters=keep)
    ms = (time.perf_counter() - t0) * 1000
    st.caption(f"Showing {len(ranked)} results ({ms:.1f} ms)")
    if expanded:
        st.caption("Synonym expansion added these terms: " + ", ".join(t.replace("_", " ") for t in expanded))
    if ranked:
        st.dataframe(pd.DataFrame([{
            "job_id": docs[i]["job_id"], "title": docs[i]["title"], "company": docs[i]["company"],
            "location": docs[i]["location"], "min_exp": docs[i]["min_exp"],
            "skills": ", ".join(docs[i]["skills"]), "score": round(s, 2)} for i, s in ranked]),
            hide_index=True, width="stretch")
    else:
        st.info("No results found.")

recs, rec_expanded = recommend(bm25, student, k=10)

with tab_rec:
    if not recs:
        st.info("Sidebar me role ya skills daalo.")
    for n, r in enumerate(recs, 1):
        with st.expander(f"{n}. {r['title']} | {r['company']} | {r['location']} | match {r['match_score']:.0f}%"):
            st.progress(min(int(r["match_score"]), 100))
            st.markdown("**Matched:** " + (":green[" + ", ".join(r["matched"]) + "]" if r["matched"] else "none"))
            st.markdown("**Missing:** " + (":red[" + ", ".join(r["missing"]) + "]" if r["missing"] else "none, full match"))
            st.caption(f"min exp {r['min_exp']} yrs | bm25 {r['bm25']} | final score {r['final_score']}")

with tab_gap:
    if recs:
        m1, m2, m3 = st.columns(3)
        m1.metric("Avg match (top 10)", f"{sum(r['match_score'] for r in recs) / len(recs):.0f}%")
        m2.metric("Best match", f"{max(r['match_score'] for r in recs):.0f}%")
        m3.metric("Full-match jobs", sum(1 for r in recs if not r["missing"]))
        nxt = learn_next(recs, 10)
        if nxt:
            st.subheader("Pehle ye skills seekho")
            st.caption("Number of top 10 recommended jobs that need this skill, which you do not have yet")
            st.bar_chart(pd.DataFrame(nxt, columns=["skill", "jobs_missing_it"]).set_index("skill"))
        else:
            st.success("You already have all the skills needed for the top 10 jobs.")
    else:
        st.info("Sidebar me role ya skills daalo.")

with tab_trend:
    demand = mr_demand(sig)
    st.caption("MapReduce-style job (map -> combine -> shuffle -> reduce) ka output")
    pick = st.selectbox("Location", ["All"] + sorted(demand["location"].unique()))
    view = top_skills_global(demand, 15) if pick == "All" else \
        demand[demand["location"] == pick].nlargest(15, "demand")[["skill", "demand"]]
    st.bar_chart(view.set_index("skill"))
    top12 = demand.groupby("skill")["demand"].sum().nlargest(12).index
    pv = demand[demand["skill"].isin(top12)].pivot(index="location", columns="skill", values="demand").fillna(0).astype(int)
    st.subheader("Location x skill")
    st.dataframe(pv.style.background_gradient(cmap="Blues", axis=1), width="stretch")
    counts = pd.DataFrame(docs).groupby(["location", "domain"]).size().unstack(fill_value=0)
    st.subheader("Postings per location and domain")
    st.bar_chart(counts)

with tab_eval:
    res_file = OUT_DIR / "eval_results.json"
    if res_file.exists():
        saved = json.loads(res_file.read_text())
        st.subheader("Saved run (run_pipeline.py)")
        st.dataframe(pd.DataFrame(saved["summary"]).T.round(3), width="stretch")
        st.caption("Latency (ms/query): " + ", ".join(f"{k} {v:.1f}" for k, v in saved["latency_ms"].items()))
        for img in ("eval_precision_map.png", "latency.png"):
            if (OUT_DIR / "charts" / img).exists():
                st.image(str(OUT_DIR / "charts" / img))
    else:
        st.info("No saved evaluation found. Run `python run_pipeline.py` or click the button below.")
    if st.button("Current index pe evaluation dobara chalao"):
        systems = {
            "Substring baseline": lambda q, k: substring.search(q, k)[0],
            "BM25": lambda q, k: bm25.search(q, k, use_synonyms=False)[0],
            "BM25 + synonyms": lambda q, k: bm25.search(q, k, use_synonyms=True)[0],
        }
        with st.spinner("36 queries x 3 systems..."):
            scores, lat, _ = evaluate(docs, systems)
        st.dataframe(pd.DataFrame(scores).T.round(3), width="stretch")
        st.caption("Latency (ms/query): " + ", ".join(f"{k} {v:.1f}" for k, v in lat.items()))
    st.caption("Relevance labels come from the synthetic generator's role_family, so these numbers may be optimistic on real data.")

with tab_stream:
    st.write("New postings arrive from a queue (Kafka if a broker is found at `localhost:9092`, otherwise a local spool), "
             "are written as a new parquet part file and added to the index incrementally. No full re-index happens.")
    n_new = st.number_input("Kitne naye postings", 10, 500, 100, 10)
    if st.button("Simulate stream"):
        t0 = time.perf_counter()
        queue = get_queue()
        before_n = len(docs)
        produce(queue, int(n_new), start_id=max(d["job_id"] for d in docs) + 1, seed=int(time.time()))
        got = consume_batch(queue, [bm25, substring], WAREHOUSE, max_records=int(n_new) + 10)
        st.success(f"[{queue.name}] {got} postings {(time.perf_counter() - t0) * 1000:.0f} ms me ingest hue. "
                   f"Index: {before_n:,} -> {len(bm25.docs):,}")
        st.dataframe(pd.DataFrame(bm25.docs[before_n:before_n + 10])[["job_id", "title", "company", "location", "posted_date"]],
                     hide_index=True)
        st.caption("Check the Search tab: new job_ids (>= 10000) can also appear in the results.")
    if st.button("Dataset 10,000 postings pe reset karo"):
        write_jobs(generate_jobs(), WAREHOUSE)
        st.cache_resource.clear()
        st.cache_data.clear()
        st.rerun()
