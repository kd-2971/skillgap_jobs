import random
from datetime import date, timedelta

import pandas as pd

from config import (COMPANY_A, COMPANY_B, FAMILIES, GENERAL_SKILLS, LOCATIONS, N_JOBS, SEED,
                    SKILL_SURFACE, WAREHOUSE)

BASE_DATE = date(2026, 11, 1)


def _surface(skill, rng):
    # 35% chance of writing the skill's alternate name in the description
    alts = SKILL_SURFACE.get(skill)
    if alts and rng.random() < 0.35:
        return rng.choice(alts)
    return skill


def _pick_skills(fam, rng):
    skills = [s for s in fam["core"] if rng.random() < 0.9]
    skills += [s for s in fam["optional"] if rng.random() < 0.4]
    skills += [s for s in GENERAL_SKILLS if rng.random() < 0.3]
    # kam se kam 4 skills ho, warna core se bhar do
    for s in fam["core"]:
        if len(set(skills)) >= 4:
            break
        skills.append(s)
    seen, out = set(), []
    for s in skills:
        if s not in seen:
            seen.add(s)
            out.append(s)
    return out[:9]


def _description(title, company, location, fam_key, skills, min_exp, rng):
    fam = FAMILIES[fam_key]
    where = "our distributed team" if location == "Remote" else f"our {location} team"
    intro = rng.choice([
        f"{company} is hiring a {title} to join {where}.",
        f"We are looking for a {title} who can own features end to end at {company}.",
        f"Join {company} as a {title} and help us build products used by thousands of users.",
        f"{company} has an opening for a {title} in {where}.",
    ])
    duties = " ".join(rng.sample(fam["duties"], 2))
    shown = [_surface(s, rng) for s in rng.sample(skills, min(4, len(skills)))]
    skill_line = f"You should be comfortable with {', '.join(shown[:-1])} and {shown[-1]}." if len(shown) > 1 else ""
    parts = [intro, duties, skill_line]

    # sometimes another role's name also appears in the description (realistic noise)
    if rng.random() < 0.35:
        other_key = rng.choice([k for k in FAMILIES if k != fam_key])
        other_title = rng.choice(FAMILIES[other_key]["titles"])
        parts.append(f"You will collaborate closely with {other_title}s across the company.")

    parts.append("Freshers are welcome to apply." if min_exp == 0 else f"{min_exp}+ years of relevant experience is expected.")
    return " ".join(p for p in parts if p)


def generate_jobs(n=N_JOBS, start_id=0, seed=SEED):
    rng = random.Random(seed)
    fam_keys = list(FAMILIES)
    fam_w = [FAMILIES[k]["weight"] for k in fam_keys]
    loc_keys = list(LOCATIONS)
    loc_w = list(LOCATIONS.values())

    rows = []
    for i in range(n):
        fam_key = rng.choices(fam_keys, fam_w)[0]
        fam = FAMILIES[fam_key]
        title = rng.choice(fam["titles"])
        company = f"{rng.choice(COMPANY_A)} {rng.choice(COMPANY_B)}"
        location = rng.choices(loc_keys, loc_w)[0]
        min_exp = rng.choices([0, 1, 2, 3, 4, 5, 6], [35, 20, 15, 12, 8, 6, 4])[0]
        skills = _pick_skills(fam, rng)
        rows.append({
            "job_id": start_id + i,
            "title": title,
            "company": company,
            "location": location,
            "domain": fam["domain"],
            "role_family": fam_key,
            "min_exp": min_exp,
            "max_exp": min_exp + rng.randint(1, 3),
            "skills": skills,
            "description": _description(title, company, location, fam_key, skills, min_exp, rng),
            "posted_date": (BASE_DATE - timedelta(days=rng.randint(0, 60))).isoformat(),
        })
    return pd.DataFrame(rows)


if __name__ == "__main__":
    from storage import write_jobs
    df = generate_jobs()
    write_jobs(df, WAREHOUSE)
    print(f"{len(df)} postings warehouse me likh diye: {WAREHOUSE}")
