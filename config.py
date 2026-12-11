from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
WAREHOUSE = DATA_DIR / "warehouse" / "jobs"
SPOOL_DIR = DATA_DIR / "stream_spool"
OUT_DIR = ROOT / "output"

SEED = 42
N_JOBS = 10_000
KAFKA_SERVER = "localhost:9092"
KAFKA_TOPIC = "new-job-postings"

# location -> weight (partition key #1). no spaces, otherwise hive-style dir names break
LOCATIONS = {
    "Bengaluru": 22, "Hyderabad": 15, "Pune": 13, "Chennai": 9, "Delhi-NCR": 14,
    "Mumbai": 10, "Jaipur": 4, "Jodhpur": 2, "Remote": 11,
}

GENERAL_SKILLS = ["git", "agile", "communication", "problem solving"]

# for each role family: domain (partition key #2), title variants, core/optional skills
FAMILIES = {
    "data_scientist": {
        "weight": 10, "domain": "data_ai",
        "titles": ["Data Scientist", "ML Engineer", "Machine Learning Engineer", "AI Engineer", "Applied Scientist"],
        "core": ["python", "machine learning", "statistics", "sql", "pandas"],
        "optional": ["scikit-learn", "tensorflow", "pytorch", "deep learning", "nlp", "spark", "feature engineering"],
        "duties": [
            "Build and evaluate predictive models on large datasets.",
            "Turn fuzzy business questions into well defined modelling problems.",
            "Ship models to production and monitor them for drift.",
            "Run experiments and explain the results to non technical stakeholders.",
        ],
    },
    "data_engineer": {
        "weight": 10, "domain": "data_ai",
        "titles": ["Data Engineer", "Big Data Engineer", "ETL Developer", "Analytics Engineer", "Data Platform Engineer"],
        "core": ["python", "sql", "spark", "hadoop", "etl"],
        "optional": ["kafka", "airflow", "hive", "aws", "parquet", "mapreduce", "data warehousing"],
        "duties": [
            "Design and maintain batch and streaming data pipelines.",
            "Model data in a warehouse so analysts can query it quickly.",
            "Keep pipelines reliable, tested and cheap to run.",
            "Move raw event data into clean partitioned tables.",
        ],
    },
    "data_analyst": {
        "weight": 9, "domain": "data_ai",
        "titles": ["Data Analyst", "Business Analyst", "BI Analyst", "Reporting Analyst", "Insights Analyst"],
        "core": ["sql", "excel", "power bi", "statistics"],
        "optional": ["tableau", "python", "data visualization", "dashboards"],
        "duties": [
            "Answer business questions with queries, charts and clear write ups.",
            "Own the weekly and monthly reporting for the business team.",
            "Build dashboards that leadership actually opens.",
            "Clean messy data and document the definitions behind every metric.",
        ],
    },
    "backend": {
        "weight": 11, "domain": "software",
        "titles": ["Backend Developer", "Backend Engineer", "Server Side Developer", "API Developer", "API Engineer"],
        "core": ["python", "rest api", "sql", "git"],
        "optional": ["java", "docker", "microservices", "redis", "kubernetes", "postgresql", "django"],
        "duties": [
            "Design and build services that power our web and mobile apps.",
            "Write clean, tested code and review code from teammates.",
            "Improve the performance and reliability of our core APIs.",
            "Own database schemas and migrations for your services.",
        ],
    },
    "frontend": {
        "weight": 10, "domain": "software",
        "titles": ["Frontend Developer", "Frontend Engineer", "UI Developer", "Web Developer", "React Developer"],
        "core": ["javascript", "html", "css", "react", "git"],
        "optional": ["typescript", "redux", "webpack", "figma", "responsive design"],
        "duties": [
            "Turn designs into fast, accessible and responsive interfaces.",
            "Build reusable components and keep the design system consistent.",
            "Profile and fix slow pages and layout bugs.",
            "Work with designers to polish small interactions.",
        ],
    },
    "fullstack": {
        "weight": 9, "domain": "software",
        "titles": ["Full Stack Developer", "Full Stack Engineer", "MERN Developer", "Web Application Developer", "Fullstack Developer"],
        "core": ["javascript", "react", "node.js", "sql", "git"],
        "optional": ["mongodb", "docker", "typescript", "rest api", "express"],
        "duties": [
            "Build features across the browser, the API and the database.",
            "Take a feature from idea to production with a small team.",
            "Keep deployments simple and the codebase easy to change.",
            "Debug issues across the whole stack.",
        ],
    },
    "mobile": {
        "weight": 6, "domain": "software",
        "titles": ["Android Developer", "Mobile App Developer", "Flutter Developer", "iOS Developer", "Mobile Engineer"],
        "core": ["kotlin", "android", "rest api", "git", "java"],
        "optional": ["flutter", "firebase", "jetpack compose", "sqlite", "swift"],
        "duties": [
            "Build and ship mobile apps used by thousands of people daily.",
            "Keep the app fast on low end devices and flaky networks.",
            "Integrate APIs, push notifications and offline storage.",
            "Own releases on the app stores.",
        ],
    },
    "devops": {
        "weight": 8, "domain": "infrastructure",
        "titles": ["DevOps Engineer", "Site Reliability Engineer", "SRE", "Cloud Engineer", "Platform Engineer"],
        "core": ["linux", "docker", "kubernetes", "ci/cd", "aws"],
        "optional": ["terraform", "jenkins", "ansible", "prometheus", "bash", "git"],
        "duties": [
            "Automate builds, releases and infrastructure provisioning.",
            "Keep services healthy with good monitoring and alerting.",
            "Reduce incidents and cut the time taken to recover from them.",
            "Manage cloud cost and capacity for our platform.",
        ],
    },
    "dba": {
        "weight": 5, "domain": "infrastructure",
        "titles": ["Database Administrator", "DBA", "DBA Associate", "Database Engineer", "Data Platform Administrator"],
        "core": ["sql", "postgresql", "mongodb", "backup and recovery", "performance tuning"],
        "optional": ["mysql", "linux", "replication", "shell scripting", "query optimization"],
        "duties": [
            "Keep production databases available, fast and backed up.",
            "Tune slow queries and plan capacity for growing tables.",
            "Handle upgrades, patching and disaster recovery drills.",
            "Set up replication and monitor database health.",
        ],
    },
    "qa": {
        "weight": 7, "domain": "quality_security",
        "titles": ["QA Engineer", "Test Engineer", "SDET", "Automation Tester", "Quality Analyst"],
        "core": ["selenium", "test automation", "java", "sql", "git"],
        "optional": ["pytest", "jenkins", "api testing", "postman", "cypress"],
        "duties": [
            "Design test plans and automate regression suites.",
            "Find, report and help fix bugs before they reach users.",
            "Plug automated tests into the CI pipeline.",
            "Test APIs and user flows across browsers and devices.",
        ],
    },
    "security": {
        "weight": 5, "domain": "quality_security",
        "titles": ["Cybersecurity Analyst", "Security Engineer", "SOC Analyst", "InfoSec Analyst", "Information Security Engineer"],
        "core": ["network security", "siem", "linux", "incident response"],
        "optional": ["python", "penetration testing", "owasp", "firewalls", "vulnerability assessment"],
        "duties": [
            "Monitor alerts, triage incidents and write clear incident reports.",
            "Find and track vulnerabilities across applications and servers.",
            "Harden systems and improve our detection rules.",
            "Run awareness sessions and security reviews for engineering teams.",
        ],
    },
}

COMPANY_A = ["Nexora", "BlueLattice", "Quanta", "Pyrite", "Orbitly", "Zenfra", "Kitebyte", "Aurelio",
             "Cobalt", "Mintforge", "Veloxa", "Ironleaf", "Skyward", "Tessera", "Brightloom"]
COMPANY_B = ["Systems", "Labs", "Technologies", "Software", "Analytics", "Cloud", "Digital"]

# skills are sometimes written with a short/alternate name in descriptions (e.g. ml, js, k8s)
SKILL_SURFACE = {
    "machine learning": ["ml"], "javascript": ["js"], "postgresql": ["postgres"], "kubernetes": ["k8s"],
    "node.js": ["nodejs", "node"], "ci/cd": ["cicd"], "power bi": ["powerbi"], "aws": ["amazon web services"],
    "nlp": ["natural language processing"], "mongodb": ["mongo"], "scikit-learn": ["sklearn"],
    "react": ["reactjs"], "typescript": ["ts"], "rest api": ["restful api"],
    "test automation": ["automation testing"], "deep learning": ["dl"],
}

# maps skill names typed by the student to canonical names
SKILL_ALIASES = {"py": "python", "ml": "machine learning", "js": "javascript", "postgres": "postgresql",
                 "k8s": "kubernetes", "nodejs": "node.js", "node": "node.js", "cicd": "ci/cd",
                 "powerbi": "power bi", "amazon web services": "aws", "natural language processing": "nlp",
                 "mongo": "mongodb", "sklearn": "scikit-learn", "reactjs": "react", "ts": "typescript",
                 "restful api": "rest api", "rest apis": "rest api", "restful apis": "rest api",
                 "automation testing": "test automation", "dl": "deep learning", "ms excel": "excel",
                 "pandas library": "pandas"}

ALL_SKILLS = sorted({s for f in FAMILIES.values() for s in f["core"] + f["optional"]} | set(GENERAL_SKILLS))

# hand-written thesaurus: all phrases in a group are treated as synonyms of each other
SYNONYM_GROUPS = [
    ["data scientist", "ml engineer", "machine learning engineer", "ai engineer", "applied scientist"],
    ["data engineer", "big data engineer", "etl developer", "analytics engineer", "data platform engineer"],
    ["data analyst", "business analyst", "bi analyst", "reporting analyst", "insights analyst"],
    ["backend developer", "backend engineer", "server side developer", "api developer", "api engineer"],
    ["frontend developer", "frontend engineer", "ui developer", "web developer", "react developer"],
    ["full stack developer", "full stack engineer", "mern developer", "web application developer"],
    ["android developer", "mobile app developer", "flutter developer", "ios developer", "mobile engineer"],
    ["devops engineer", "site reliability engineer", "sre", "cloud engineer", "platform engineer"],
    ["database administrator", "dba", "dba associate", "database engineer", "data platform administrator"],
    ["qa engineer", "test engineer", "sdet", "automation tester", "quality analyst"],
    ["cybersecurity analyst", "security engineer", "soc analyst", "infosec analyst", "information security engineer"],
    ["machine learning", "ml"], ["javascript", "js"], ["postgresql", "postgres"], ["kubernetes", "k8s"],
    ["node.js", "node"], ["ci/cd", "cicd"], ["power bi", "powerbi"], ["aws", "amazon web services"],
    ["nlp", "natural language processing"], ["mongodb", "mongo"], ["scikit-learn", "sklearn"],
    ["react", "reactjs"], ["rest api", "restful api"], ["test automation", "automation testing"],
]

# these strings are replaced before tokenizing (order matters)
TEXT_FIXES = [("node.js", "nodejs"), ("ci/cd", "cicd"), ("c++", "cpp"), ("c#", "csharp"),
              ("full-stack", "fullstack"), ("full stack", "fullstack"), ("scikit-learn", "scikitlearn")]

STOPWORDS = {"a", "an", "the", "and", "or", "of", "for", "to", "in", "on", "with", "we", "you", "our", "your",
             "are", "is", "will", "as", "be", "at", "by", "who", "can", "this", "that", "from", "us", "it",
             "has", "have", "join", "looking", "hiring"}
