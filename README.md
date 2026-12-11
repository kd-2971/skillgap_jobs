Skill-Gap Aware Job Retrieval and Placement Analytics using Big Data

Synopsis wala project, local machine pe chalne wala prototype. Sab data synthetic hai, koi real recruiter data ya scraping nahi.

Chalane ka tareeka

    pip install -r requirements.txt
    python run_pipeline.py          # poora pipeline (spark ke saath ~30 sec), outputs output/ me
    python run_pipeline.py --no-spark   # agar java/spark nahi hai
    streamlit run app.py            # dashboard

Spark ke liye Java (11+) chahiye. Kafka optional hai: broker na mile to streaming.py apne aap local file queue pe chala jaata hai.
Real broker chahiye to `docker compose up -d` chalao, phir koi code badalna nahi padega.

Files kya karti hain

    config.py          paths, role families, skills, synonym thesaurus
    generate_data.py   10,000 synthetic postings (role, company, location, skills, experience, description)
    storage.py         location=X/domain=Y/ parquet layout, partition-pruned read
    mapreduce_jobs.py  map -> combine -> shuffle -> reduce, location-wise skill demand
    spark_jobs.py      Hive-style SQL (LATERAL VIEW explode, window fn) + Spark ML tf-idf cosine similarity
    retrieval.py       tokenizer, synonym expansion, inverted index, Okapi BM25, substring baseline
    evaluate.py        36 queries pe Precision@K, MAP, latency
    skillgap.py        student skills vs job skills, missing list, match score
    recommend.py       BM25 + skill match + location + experience se final ranking
    streaming.py       Kafka producer/consumer (fallback: local spool), incremental indexing
    charts.py          output/charts/ ke PNGs
    run_pipeline.py    sab steps ek saath
    app.py             Streamlit dashboard (Search, Recommendations, Gap report, Demand trends, Evaluation, Streaming)

Is run ke results (output/eval_results.json)

                          P@5    P@10   P@20   MAP
    Substring baseline    0.950  0.944  0.951  0.332
    BM25                  1.000  1.000  1.000  0.584
    BM25 + synonyms       0.972  0.972  0.985  0.932

Latency lagbhag 6 ms (substring) vs 2 ms (BM25) per query, 10k postings pe.

Ye numbers kaise padhne hain (viva me ye zaroor bolna)

- BM25 + synonyms substring baseline se har metric pe behtar hai, MAP me bahut zyada (0.33 se 0.93), kyunki synonyms se wo jobs bhi milte hain jinke title me alag naam hai (ml engineer / ai engineer / applied scientist).
- Lekin P@K me plain BM25 synonyms wale se thoda aage hai (1.00 vs 0.97). Synonym expansion recall badhata hai par kabhi kabhi galat family ke jobs bhi upar la deta hai (jaise "web developer" aur "web application developer"). Synopsis me likha hai "BM25 with synonyms beats baseline", wo sach hai, par ye mat bolna ki synonyms har metric pe BM25 se behtar hain.
- Relevance labels generator ke role_family se aate hain, aur synonym table bhi wahi title variants jaanti hai jo generator use karta hai. Isliye real job data pe gains kam honge. Ye limitation report me likhna.
- Baseline definition: query ke saare words text me substring ki tarah milne chahiye (AND), ranking = kitni baar mile. Isliye "ml" jaise chhote words "html" me bhi match ho sakte hain.
- Streaming: Kafka broker is machine pe test nahi hua, local spool queue pe test hua hai. KafkaQueue class kafka-python se likhi hai aur docker-compose.yml diya hai, par real broker ke saath ek baar khud chala ke dekh lena.
- Location-wise demand me farak bahut kam dikhta hai kyunki synthetic data me skills location se independent generate hoti hain.
- Spark ke saath pandas 3.x pe PySpark warning deta hai, kaam karta hai. Dikkat aaye to pandas<3 install karo.

Recommendation score

    final = 0.45 * normalized BM25 + 0.35 * skill match% + 0.12 * location fit + 0.08 * experience fit

Ye weights meri choice hain, synopsis me fixed nahi the. Chaho to recommend.py me badal sakte ho.
