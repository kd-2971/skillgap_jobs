import os
import warnings

import pandas as pd

from config import WAREHOUSE
from skillgap import norm_skill


warnings.filterwarnings("ignore", category=FutureWarning)


def get_spark():
    from pyspark.sql import SparkSession
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")  # avoids the hostname warning
    return (SparkSession.builder.master("local[2]").appName("skillgap-jobs")
            .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").config("spark.ui.showConsoleProgress", "false")
            .config("spark.driver.memory", "2g").getOrCreate())


def load_jobs(spark, root=WAREHOUSE):
    # spark discovers the partition columns itself from the location/domain folder names
    df = spark.read.parquet(str(root))
    df.createOrReplaceTempView("jobs")
    return df


def hive_style_queries(spark):
    out = {}
    out["postings_by_location_domain"] = spark.sql("""
        SELECT location, domain, COUNT(*) AS postings
        FROM jobs GROUP BY location, domain ORDER BY location, postings DESC""").toPandas()

    out["location_summary"] = spark.sql("""
        SELECT location, COUNT(*) AS postings, ROUND(AVG(min_exp), 2) AS avg_min_exp,
               ROUND(AVG(size(skills)), 2) AS avg_skills_per_job
        FROM jobs GROUP BY location ORDER BY postings DESC""").toPandas()

    out["top_roles_per_location"] = spark.sql("""
        SELECT location, role_family, cnt FROM (
            SELECT location, role_family, COUNT(*) AS cnt,
                   ROW_NUMBER() OVER (PARTITION BY location ORDER BY COUNT(*) DESC) AS rn
            FROM jobs GROUP BY location, role_family) t
        WHERE rn <= 3 ORDER BY location, cnt DESC""").toPandas()

    # hive ka LATERAL VIEW explode, mapreduce wale skill demand ka same kaam
    out["skill_demand_by_location"] = spark.sql("""
        SELECT location, skill, COUNT(*) AS demand
        FROM jobs LATERAL VIEW explode(skills) t AS skill
        GROUP BY location, skill""").toPandas()

    # partition pruning: only one location + domain folder is read
    out["pruned_count"] = spark.sql(
        "SELECT COUNT(*) AS n FROM jobs WHERE location = 'Pune' AND domain = 'data_ai'").toPandas()
    return out


def check_matches_mapreduce(spark_demand, mr_demand):
    a = spark_demand.rename(columns={"demand": "spark"}).merge(
        mr_demand.rename(columns={"demand": "mr"}), on=["location", "skill"], how="outer").fillna(0)
    return bool((a["spark"] == a["mr"]).all()), len(a)


def spark_top_k_similar(spark, student_skills, k=10):
    from pyspark.ml.feature import CountVectorizer, IDF, Normalizer
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType

    jobs = spark.table("jobs").select("job_id", "title", "company", "location", "skills")
    # clean step: skill naam lowercase + duplicate hatao
    jobs = jobs.withColumn("skills", F.array_distinct(F.expr("transform(skills, s -> lower(trim(s)))")))

    cv = CountVectorizer(inputCol="skills", outputCol="tf", binary=True).fit(jobs)
    tf = cv.transform(jobs)
    idf = IDF(inputCol="tf", outputCol="tfidf").fit(tf)
    norm = Normalizer(inputCol="tfidf", outputCol="vec", p=2.0)
    job_vecs = norm.transform(idf.transform(tf))

    # the student profile is vectorized with the same pipeline
    wanted = sorted({norm_skill(s) for s in student_skills})
    stu = spark.createDataFrame([(wanted,)], ["skills"])
    stu_vec = norm.transform(idf.transform(cv.transform(stu))).collect()[0]["vec"]

    # normalized vectors ka dot product = cosine similarity
    cosine = F.udf(lambda v: float(v.dot(stu_vec)), DoubleType())
    top = job_vecs.withColumn("similarity", cosine("vec")).orderBy(F.desc("similarity"), "job_id").limit(k)
    return top.select("job_id", "title", "company", "location", "similarity").toPandas()
