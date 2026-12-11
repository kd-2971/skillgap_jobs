"""
Replaces the Hinglish text in the skillgap_jobs project with English.
Run it from the project folder:  python translate_to_english.py
A backup of every changed file is saved as <name>.py.bak
"""
import os
import re
import shutil

REPLACEMENTS = {
    "app.py": [
        ('show_spinner="index ban raha hai..."', 'show_spinner="Building index..."'),
        ("# signature badalte hi (naya parquet file aaya) cache invalidate ho jata hai",
         "# cache is invalidated as soon as the signature changes (a new parquet file arrived)"),
        ('"Synthetic job data pe BM25 search, skill-gap report aur demand analytics. Koi hiring decision automate nahi hota."',
         '"BM25 search, skill-gap reports and demand analytics on synthetic job data. No hiring decisions are automated."'),
        ('"Warehouse khaali hai. Pehle dataset banao (ya terminal me `python run_pipeline.py` chalao)."',
         '"Warehouse is empty. Build the dataset first (or run `python run_pipeline.py` in the terminal)."'),
        ('f"{len(ranked)} results dikhaye ({ms:.1f} ms)"', 'f"Showing {len(ranked)} results ({ms:.1f} ms)"'),
        ('"Koi result nahi mila."', '"No results found."'),
        ('else "koi nahi"))', 'else "none"))'),
        ('"kuch nahi, full match"', '"none, full match"'),
        ('"Top 10 recommended jobs me se kitno me ye skill tumhare paas nahi hai"',
         '"Number of top 10 recommended jobs that need this skill, which you do not have yet"'),
        ('"Top 10 jobs ki saari skills tumhare paas hain."', '"You already have all the skills needed for the top 10 jobs."'),
        ('"Saved evaluation nahi mila. `python run_pipeline.py` chalao ya neeche button dabao."',
         '"No saved evaluation found. Run `python run_pipeline.py` or click the button below."'),
        ('"Relevance labels synthetic generator ke role_family se aate hain, isliye numbers real data pe optimistic ho sakte hain."',
         '"Relevance labels come from the synthetic generator\'s role_family, so these numbers may be optimistic on real data."'),
        ('"Naye postings queue (Kafka agar `localhost:9092` pe broker mile, warna local spool) se aate hain, "',
         '"New postings arrive from a queue (Kafka if a broker is found at `localhost:9092`, otherwise a local spool), "'),
        ('"parquet me nayi part file ban kar index me incrementally add hote hain. Full re-index nahi hota."',
         '"are written as a new parquet part file and added to the index incrementally. No full re-index happens."'),
        ('"Search tab me jaake dekho, naye job_id (>= 10000) bhi results me aa sakte hain."',
         '"Check the Search tab: new job_ids (>= 10000) can also appear in the results."'),
    ],
    "charts.py": [
        ('"Retrieval quality: Precision@K aur MAP"', '"Retrieval quality: Precision@K and MAP"'),
        ("# location ke size ka farak hatane ke liye har row ko uske total postings-skill count se normalize karte hain",
         "# normalize each row by its total postings-skill count to remove the effect of location size"),
    ],
    "config.py": [
        ("# location -> weight (partition key #1). spaces nahi rakhe warna hive-style dir name kharab hota hai",
         "# location -> weight (partition key #1). no spaces, otherwise hive-style dir names break"),
        ("# har role family ka domain (partition key #2), title ke alag alag naam, core/optional skills",
         "# for each role family: domain (partition key #2), title variants, core/optional skills"),
        ("# description me skill kabhi kabhi short/alag naam se likha hota hai (jaise ml, js, k8s)",
         "# skills are sometimes written with a short/alternate name in descriptions (e.g. ml, js, k8s)"),
        ("# student ke likhe skill naam ko canonical naam me badalne ke liye",
         "# maps skill names typed by the student to canonical names"),
        ("# hand-written thesaurus: ek group ke saare phrases ek dusre ke synonym maane jaate hain",
         "# hand-written thesaurus: all phrases in a group are treated as synonyms of each other"),
        ("# tokenizer se pehle in strings ko replace karte hain (order matter karta hai)",
         "# these strings are replaced before tokenizing (order matters)"),
    ],
    "evaluate.py": [
        ("# (query, relevant role_family). relevance ground truth generator ke role_family label se aata hai",
         "# (query, relevant role_family). relevance ground truth comes from the generator's role_family label"),
        ("# poore relevant set pe normalize, to recall bhi count hota hai",
         "# normalized over the full relevant set, so recall is counted too"),
        ("# latency sirf top-10 search ka naapte hain", "# latency is measured only for the top-10 search"),
        ("# metrics ke liye poori ranking", "# full ranking for the metrics"),
    ],
    "generate_data.py": [
        ("# 35% chance pe skill ka alternate naam likhte hain description me",
         "# 35% chance of writing the skill's alternate name in the description"),
        ("# kabhi kabhi doosre role ka naam bhi description me aata hai (realistic noise)",
         "# sometimes another role's name also appears in the description (realistic noise)"),
    ],
    "mapreduce_jobs.py": [
        ("# ek parquet file = ek input split. har skill token pe ((location, skill), 1) emit hota hai,",
         "# one parquet file = one input split. each skill token emits ((location, skill), 1),"),
        ("# aur combiner step me yahin local count bhi kar lete hain taaki shuffle chhota rahe",
         "# and the combiner step counts locally here so the shuffle stays small"),
        ("# stream wali part files ke saath same (location, skill) key dobara aa sakti hai, reducer unhe already jod chuka hai",
         "# with streamed part files the same (location, skill) key can appear again; the reducer already sums them"),
    ],
    "recommend.py": [
        ("# job ka min experience student se zyada ho to fit dheere dheere girta hai",
         "# if the job's min experience is above the student's, the fit drops gradually"),
    ],
    "retrieval.py": [
        ("# synonym se aaye terms ka weight original query terms se kam rakha hai",
         "# terms added via synonyms get a lower weight than the original query terms"),
        ("# bahut halka stemmer: sirf plural 's' hatata hai (developers -> developer)",
         "# very light stemmer: only strips a plural 's' (developers -> developer)"),
        ("# title ko 3 baar repeat kiya taaki title match ka weight zyada rahe (poor man's BM25F)",
         "# title repeated 3 times so title matches weigh more (poor man's BM25F)"),
        ("# multi-word phrase ko bigram terms se match karte hain, single word ko seedha",
         "# multi-word phrases are matched via bigram terms, single words directly"),
        ("# incremental add: sirf is doc ke terms ke postings update hote hain, poora re-index nahi",
         "# incremental add: only this doc's term postings are updated, no full re-index"),
        ("# baseline: query ke saare words text me substring ki tarah milne chahiye (AND), ranking = kitni baar mile",
         "# baseline: every query word must appear in the text as a substring (AND); ranking = number of occurrences"),
    ],
    "run_pipeline.py": [
        ("naya posting top-5 me: ingest se pehle={found_before}, ingest ke baad={found_after}",
         "new posting in top-5: before ingest={found_before}, after ingest={found_after}"),
        ("sab outputs yahan hain:", "all outputs are saved in:"),
    ],
    "skillgap.py": [
        ("# top recommended jobs me jo skill sabse zyada baar missing hai, wahi pehle seekho",
         "# learn first the skill that is missing most often across the top recommended jobs"),
    ],
    "spark_jobs.py": [
        ("# hostname warning se bachne ke liye", "# avoids the hostname warning"),
        ("# location/domain folder names se partition columns spark khud discover kar leta hai",
         "# spark discovers the partition columns itself from the location/domain folder names"),
        ("# partition pruning: sirf ek location + domain ki folder padhi jaati hai",
         "# partition pruning: only one location + domain folder is read"),
        ("# student ko bhi same pipeline se vector banate hain",
         "# the student profile is vectorized with the same pipeline"),
    ],
    "storage.py": [
        ("# stream ke naye postings ko alag part file me daalte hain, purani files ko touch nahi karte",
         "# new streamed postings go into a separate part file; old files are not touched"),
        ("# parquet se numpy array aata hai, list me convert", "# parquet returns a numpy array, convert it to a list"),
        ("# dashboard ko pata chale ki warehouse badla ya nahi", "# lets the dashboard know whether the warehouse changed"),
    ],
    "streaming.py": [
        ("# kafka broker na ho to yeh file-based queue use hoti hai, interface same: send() aur poll()",
         "# file-based queue used when no Kafka broker is available; same interface: send() and poll()"),
        ('"local-spool (Kafka broker nahi mila)"', '"local-spool (no Kafka broker found)"'),
        ("# queue se naye postings utha ke (1) warehouse me part file banate hain (2) index me incrementally add karte hain",
         "# takes new postings from the queue, (1) writes a part file to the warehouse, (2) adds them to the index incrementally"),
    ],
}

# Common Hinglish words, used to find any lines the list above missed
HINGLISH = re.compile(
    r"\b(hai|hain|nahi|aur|ke|ki|ko|se|pe|karo|karte|banao|chalao|dabao|dekho|wala|wali|"
    r"sirf|bhi|yeh|ye|kuch|koi|saare|saari|naya|naye|nayi|pehle|baad|liye|taaki|warna|agar|"
    r"tumhare|tumhara|kitne|kitno|jaise|abhi|hota|hoti|jata|jati|mila|mile|chahiye)\b",
    re.IGNORECASE,
)


def main():
    changed, missing = 0, []
    for fname, pairs in REPLACEMENTS.items():
        if not os.path.exists(fname):
            missing.append(f"{fname} (file not found)")
            continue
        with open(fname, encoding="utf-8", newline="") as f:
            text = f.read()
        original = text
        for old, new in pairs:
            if old in text:
                text = text.replace(old, new)
                changed += 1
            elif new not in text:
                missing.append(f"{fname}: {old[:70]}")
        if text != original:
            shutil.copyfile(fname, fname + ".bak")
            with open(fname, "w", encoding="utf-8", newline="") as f:
                f.write(text)
            print(f"updated  {fname}")

    print(f"\n{changed} lines changed to English.")
    if missing:
        print("\nNot found (maybe already changed):")
        for m in missing:
            print("  -", m)

    leftovers = []
    for fname in sorted(os.listdir(".")):
        if fname.endswith(".py") and fname != os.path.basename(__file__):
            with open(fname, encoding="utf-8") as f:
                for n, line in enumerate(f, 1):
                    if HINGLISH.search(line):
                        leftovers.append(f"{fname}:{n}: {line.strip()}")
    if leftovers:
        print("\nLines that may still have Hinglish (check these):")
        for l in leftovers:
            print("  ", l)
    else:
        print("\nNo Hinglish lines left.")


if __name__ == "__main__":
    main()
