from collections import Counter

from config import SKILL_ALIASES


def norm_skill(s):
    s = s.strip().lower()
    return SKILL_ALIASES.get(s, s)


def gap_report(student_skills, job_skills):
    have = {norm_skill(s) for s in student_skills}
    required = [norm_skill(s) for s in job_skills]
    matched = [s for s in required if s in have]
    missing = [s for s in required if s not in have]
    score = round(100 * len(matched) / len(required), 1) if required else 0.0
    return {"matched": matched, "missing": missing, "match_score": score}


def learn_next(recommendations, top=10):
    # learn first the skill that is missing most often across the top recommended jobs
    c = Counter(s for r in recommendations for s in r["missing"])
    return c.most_common(top)
