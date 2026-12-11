from dataclasses import dataclass, field

from skillgap import gap_report


@dataclass
class Student:
    skills: list = field(default_factory=list)
    role: str = ""
    location: str = "Any"
    experience: float = 0.0


def recommend(index, student, k=10, pool=300):
    query = f"{student.role} {' '.join(student.skills)}".strip()
    if not query:
        return [], []
    ranked, expanded = index.search(query, k=pool)
    if not ranked:
        return [], expanded
    top_score = ranked[0][1] or 1.0

    out = []
    for did, score in ranked:
        d = index.docs[did]
        gap = gap_report(student.skills, d["skills"])
        loc_fit = 1.0 if student.location in ("Any", None) or d["location"] in (student.location, "Remote") else 0.0
        # if the job's min experience is above the student's, the fit drops gradually
        exp_fit = 1.0 if d["min_exp"] <= student.experience else max(0.0, 1 - 0.3 * (d["min_exp"] - student.experience))
        final = 0.45 * (score / top_score) + 0.35 * gap["match_score"] / 100 + 0.12 * loc_fit + 0.08 * exp_fit
        out.append({**{k2: d[k2] for k2 in ("job_id", "title", "company", "location", "min_exp", "skills")},
                    **gap, "bm25": round(score, 3), "final_score": round(final, 4)})
    out.sort(key=lambda r: (-r["final_score"], r["job_id"]))
    return out[:k], expanded
