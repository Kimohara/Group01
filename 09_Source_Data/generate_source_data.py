"""
generate_source_data.py
-----------------------
Generates the three legacy source extracts for the University Library Analytics
project, deliberately injecting every data-quality issue described in the
project brief (Section 4 and Section 7) so that the ETL pipeline can prove it
handles them.

Outputs (in this folder, 09_Source_Data):
  book_transactions.csv          Source 1: book loans exported from the lending system
  digital_usage.xlsx             Source 2: e-resource platform export (3 data sheets + README sheet,
                                 a different date format on each sheet)
  room_bookings.csv              Source 3: study-room booking web app export
  student_master.csv             Registrar list (used by the ETL to fill missing departments)
  incremental/book_transactions_delta.csv   December 2025: new loans + returns of open loans
                                 (for the incremental-load demo)

Data problems that are injected on purpose (the ETL must catch every one):
  duplicates, 3 date formats per source, ~25 spellings of 8 departments, ISBNs with and without
  hyphens, missing departments / return dates / durations / students, return before checkout,
  decimal commas, text numbers ("1,250"), 12-hour and 24-hour time slots, room-number variants,
  user-type and resource-type spellings, bulk-download outliers.

Run:  python 09_Source_Data/generate_source_data.py      (deterministic: seed 42 gives the same files every time)
Optional: WRITE_EXTRAS = True also writes the book/room catalogues and a MySQL dump (not needed by the project).
"""
import os, random, math, datetime as dt
import numpy as np
import pandas as pd

SEED = 42
random.seed(SEED); np.random.seed(SEED)
HERE = os.path.dirname(os.path.abspath(__file__))
WRITE_EXTRAS = False
if WRITE_EXTRAS:
    os.makedirs(os.path.join(HERE, "reference"), exist_ok=True)
os.makedirs(os.path.join(HERE, "incremental"), exist_ok=True)

START, END = dt.date(2024, 1, 1), dt.date(2025, 11, 30)
DAYS = [START + dt.timedelta(d) for d in range((END - START).days + 1)]

# ---------------------------------------------------------------- departments
DEPTS = {  # canonical name: (share of students, messy variants used by sources)
    "Computer Science":           (0.17, ["CS", "Computer Science", "CompSci", "comp sci", "C.S."]),
    "Engineering":                (0.18, ["ENG", "Engineering", "Engr", "engineering", "Eng."]),
    "Business":                   (0.16, ["BUS", "Business", "Business Admin", "Bus."]),
    "Medicine & Health Sciences": (0.13, ["MED", "Medicine", "Health Sciences", "Med & Health"]),
    "Law":                        (0.08, ["LAW", "Law", "law", "Faculty of Law"]),
    "Education":                  (0.10, ["EDU", "Education", "Educ"]),
    "Arts & Humanities":          (0.08, ["ART", "Arts", "Humanities", "Arts & Humanities"]),
    "Natural Sciences":           (0.10, ["SCI", "Science", "Natural Sciences", "Nat Sci"]),
}
DNAMES = list(DEPTS)
# relative appetite of each department for each service (drives insights)
APPETITE = {   #            books  digital rooms
    "Computer Science":           (0.70, 1.25, 1.55),
    "Engineering":                (1.05, 1.10, 1.30),
    "Business":                   (0.80, 0.85, 1.20),
    "Medicine & Health Sciences": (1.10, 1.70, 0.85),
    "Law":                        (1.60, 1.05, 0.70),
    "Education":                  (0.90, 0.70, 0.75),
    "Arts & Humanities":          (1.45, 0.60, 0.60),
    "Natural Sciences":           (1.00, 1.15, 0.80),
}

# ---------------------------------------------------------------- students
students = []
seq = {}
for i in range(1500):
    dept = np.random.choice(DNAMES, p=[v[0] for v in DEPTS.values()])
    level = "Graduate" if random.random() < 0.24 else "Undergraduate"
    intake = random.choice([2020, 2021, 2022, 2023, 2024, 2025] if level == "Undergraduate" else [2022, 2023, 2024, 2025])
    seq[intake] = seq.get(intake, 0) + 1
    sid = f"STU-{intake}-{seq[intake]:03d}"
    activity = np.random.lognormal(0, 0.6)          # heavy users vs light users
    students.append(dict(StudentID=sid, FullName=None, Department=dept, Level=level,
                         IntakeYear=intake, activity=activity))
first = ["Aline","Eric","Grace","Jean","Diane","Patrick","Claudine","Emmanuel","Divine","Kevin","Sandrine","Olivier",
         "Ange","Fabrice","Josiane","Samuel","Esther","Yves","Clarisse","David","Linda","Moses","Ruth","Brian"]
last = ["Uwase","Mugisha","Niyonzima","Habimana","Ingabire","Nshuti","Mukamana","Iradukunda","Kamanzi","Uwimana",
        "Ndayisaba","Gatete","Mutoni","Byiringiro","Keza","Rukundo","Ishimwe","Twagira"]
for s in students:
    s["FullName"] = f"{random.choice(first)} {random.choice(last)}"
st_df = pd.DataFrame(students)
st_df["Email"] = st_df.StudentID.str.lower().str.replace("-", ".") + "@students.univ.edu"
st_df[["StudentID", "FullName", "Email", "Department", "Level", "IntakeYear"]].to_csv(
    os.path.join(HERE, "student_master.csv"), index=False)

# ---------------------------------------------------------------- calendar effects
def season(d: dt.date) -> float:
    """Academic seasonality: exam peaks Apr-May & Nov, quiet Jul-Aug & Christmas."""
    m = {1: 0.85, 2: 1.0, 3: 1.1, 4: 1.3, 5: 1.25, 6: 0.8, 7: 0.45, 8: 0.5, 9: 1.0, 10: 1.1, 11: 1.35, 12: 0.7}[d.month]
    if d.month == 12 and d.day > 18: m *= 0.3
    if d.month == 1 and d.day < 6: m *= 0.3
    wd = [1.15, 1.2, 1.2, 1.1, 0.9, 0.45, 0.3][d.weekday()]
    return m * wd

def month_index(d):  # 0..22
    return (d.year - 2024) * 12 + d.month - 1

OUTAGE = (dt.date(2025, 3, 10), dt.date(2025, 3, 16))   # planted anomaly: lending system outage

# ---------------------------------------------------------------- book catalog
cats = {"Textbook": 0.42, "Reference": 0.18, "Fiction": 0.14, "Research Monograph": 0.16, "Periodical": 0.10}
subjects = {
    "Computer Science": ["Algorithms", "Data Mining", "Database Systems", "Machine Learning", "Operating Systems", "Computer Networks", "Software Engineering", "Cyber Security"],
    "Engineering": ["Thermodynamics", "Structural Analysis", "Circuit Theory", "Fluid Mechanics", "Control Systems", "Engineering Mathematics"],
    "Business": ["Marketing Management", "Corporate Finance", "Accounting Principles", "Business Strategy", "Entrepreneurship"],
    "Medicine & Health Sciences": ["Human Anatomy", "Physiology", "Pharmacology", "Pathology", "Public Health", "Clinical Medicine"],
    "Law": ["Constitutional Law", "Contract Law", "Criminal Law", "International Law", "Law of Torts", "Legal Research"],
    "Education": ["Educational Psychology", "Curriculum Design", "Teaching Methods", "Inclusive Education"],
    "Arts & Humanities": ["African History", "Modern Philosophy", "World Literature", "Linguistics", "Art History"],
    "Natural Sciences": ["Organic Chemistry", "Cell Biology", "Quantum Physics", "Ecology", "Statistics"],
}
prefixes = ["Introduction to", "Principles of", "Foundations of", "Advanced", "Essentials of", "A Practical Guide to", "Handbook of", "Readings in"]
authors = ["A. Mensah", "J. Okafor", "M. Smith", "L. Chen", "R. Patel", "K. Mutua", "S. Garcia", "P. Dubois", "T. Nakamura", "E. Habimana", "N. Banda", "H. Muller"]
fiction = ["The River Between Hills", "Songs of the Thousand Hills", "A Season of Rain", "The Last Library", "Echoes of Kigali",
           "The Glass Orchard", "Night Train to Nairobi", "Paper Lanterns", "The Quiet Archivist", "Salt and Honey",
           "Children of the Lake", "The Weaver's Daughter", "Under the Jacaranda", "Midnight at the Market"]
books = []
def make_isbn():
    core = "978" + "".join(str(random.randint(0, 9)) for _ in range(9))
    s = sum(int(c) * (1 if i % 2 == 0 else 3) for i, c in enumerate(core))
    return core + str((10 - s % 10) % 10)
for i in range(420):
    cat = np.random.choice(list(cats), p=list(cats.values()))
    dept = random.choice(DNAMES)
    if cat == "Fiction":
        title, dept = random.choice(fiction) + ("" if random.random() < .6 else f" (Vol. {random.randint(2,3)})"), "Arts & Humanities"
    elif cat == "Periodical":
        title = f"{random.choice(subjects[dept])} Review, Vol. {random.randint(10, 48)}"
    elif cat == "Reference":
        title = f"{random.choice(['Dictionary of', 'Encyclopedia of', 'Handbook of', 'Oxford Companion to'])} {random.choice(subjects[dept])}"
    else:
        title = f"{random.choice(prefixes)} {random.choice(subjects[dept])}" + (f", {random.randint(2, 9)}th ed." if random.random() < .4 else "")
    books.append(dict(ISBN=make_isbn(), Title=title, Author=random.choice(authors), Category=cat,
                      SubjectDepartment=dept, Publisher=random.choice(["Pearson", "Springer", "Elsevier", "Wiley", "Oxford UP", "Cambridge UP", "McGraw-Hill", "East African Publishers"]),
                      PubYear=random.randint(1998, 2025), Copies=random.randint(1, 8),
                      pop=min(np.random.pareto(2.4) + 0.3, 4.0)))
bk_df = pd.DataFrame(books).drop_duplicates("ISBN")
if WRITE_EXTRAS:
    bk_df.drop(columns=["pop"]).to_csv(os.path.join(HERE, "reference", "book_catalog.csv"), index=False)

# ---------------------------------------------------------------- rooms
rooms = [  # code, name, floor, capacity, type, projector, whiteboard, pcs, quiet, popularity
    ("R101", "Collaboration Pod A", 1, 6, "Group", 1, 1, 0, 0, 1.6),
    ("R102", "Collaboration Pod B", 1, 6, "Group", 1, 1, 0, 0, 1.5),
    ("R103", "Silent Study 1", 1, 1, "Individual", 0, 0, 0, 1, 0.9),
    ("R104", "Silent Study 2", 1, 1, "Individual", 0, 0, 0, 1, 0.85),
    ("R105", "Media Lab", 1, 8, "Group", 1, 1, 4, 0, 1.9),
    ("R201", "Seminar Room", 2, 20, "Seminar", 1, 1, 0, 0, 0.8),
    ("R202", "Group Study 1", 2, 4, "Group", 0, 1, 0, 0, 1.1),
    ("R203", "Group Study 2", 2, 4, "Group", 0, 1, 0, 0, 1.0),
    ("R204", "Quiet Carrel Block", 2, 2, "Individual", 0, 0, 1, 1, 0.75),
    ("R301", "Postgraduate Research Room", 3, 10, "Seminar", 1, 1, 6, 1, 0.7),
    ("R302", "Presentation Practice Room", 3, 8, "Group", 1, 0, 1, 0, 1.2),
    ("R303", "Rooftop Study Lounge", 3, 12, "Group", 0, 0, 0, 0, 0.55),
]
rm_df = pd.DataFrame(rooms, columns=["RoomNumber", "RoomName", "Floor", "Capacity", "RoomType", "HasProjector",
                                      "HasWhiteboard", "PCs", "QuietZone", "pop"])
if WRITE_EXTRAS:
    rm_df.drop(columns="pop").assign(Branch="Main Library").to_csv(os.path.join(HERE, "reference", "room_catalog.csv"), index=False)

# ---------------------------------------------------------------- date format helpers
def fmt_iso(d): return d.strftime("%Y-%m-%d")
def fmt_us(d): return d.strftime("%m/%d/%Y")            # 01/15/2024
def fmt_ydm(d): return d.strftime("%Y-%d-%m")           # 2024-15-01
def fmt_mon(d): return d.strftime("%b %d, %Y")          # Jan 15, 2024
def fmt_dmy(d): return d.strftime("%d-%b-%Y")           # 15-Mar-2024
def fmt_dmy_slash(d): return d.strftime("%d/%m/%Y")     # historical MySQL import

stu_w = st_df.activity.values / st_df.activity.sum()

# ================================================================ SOURCE 1: BOOKS
book_rows = []
tid = 1001
pop_w = bk_df["pop"].values / bk_df["pop"].sum()
for d in DAYS:
    if OUTAGE[0] <= d <= OUTAGE[1]:
        n = np.random.poisson(1)       # lending system down: almost nothing recorded
    else:
        trend = 1 - 0.012 * month_index(d)      # physical slowly declining
        n = np.random.poisson(30 * season(d) * trend)
    for _ in range(n):
        s = st_df.iloc[np.random.choice(len(st_df), p=stu_w)]
        if random.random() > APPETITE[s.Department][0] / 1.7:
            continue
        # graduates and own-department books more likely
        b = bk_df.iloc[np.random.choice(len(bk_df), p=pop_w)]
        if b.SubjectDepartment != s.Department and b.Category in ("Textbook", "Reference") and random.random() < .55:
            same = bk_df[bk_df.SubjectDepartment == s.Department]
            b = same.iloc[np.random.choice(len(same), p=same["pop"].values / same["pop"].sum())]
        base = {"Textbook": 18, "Reference": 7, "Fiction": 16, "Research Monograph": 27, "Periodical": 6}[b.Category]
        dur = max(1, int(np.random.gamma(2.2, base / 2.2) * (1.35 if s.Level == "Graduate" else 1) *
                         {"Law": 1.15, "Medicine & Health Sciences": 1.1, "Arts & Humanities": 1.2}.get(s.Department, 1)))
        ret = d + dt.timedelta(dur)
        not_returned = ret > END or random.random() < 0.035      # still out / lost
        book_rows.append(dict(TransactionID=tid, StudentID=s.StudentID, BookISBN=b.ISBN, CheckoutDate=d,
                              ReturnDate=None if not_returned else ret, Department=s.Department,
                              BookCategory=b.Category))
        tid += 1
bt = pd.DataFrame(book_rows)

# ---- inject issues
def messy_dept(name):
    r = random.random()
    return random.choice(DEPTS[name][1]) if r < 0.75 else name
bt["Department"] = bt.Department.map(messy_dept)
miss = bt.sample(frac=0.03, random_state=1).index           # 3% missing dept
bt.loc[miss, "Department"] = None
bt["CheckoutDate_s"] = bt.CheckoutDate.map(fmt_iso)
bt["ReturnDate_s"] = bt.ReturnDate.map(lambda x: fmt_iso(x) if x else None)
hist = bt.CheckoutDate < dt.date(2024, 7, 1)                # historical data in legacy formats
idx = bt[hist].index
for i in idx:
    f = random.choice([fmt_dmy_slash, fmt_mon, fmt_iso])
    bt.at[i, "CheckoutDate_s"] = f(bt.at[i, "CheckoutDate"])
    if bt.at[i, "ReturnDate"]:
        bt.at[i, "ReturnDate_s"] = f(bt.at[i, "ReturnDate"])
bt["BookISBN"] = bt.BookISBN.map(lambda x: f"{x[:3]}-{x[3:]}" if random.random() < .5 else x)   # 978-0134685991 vs 9780134685991
bt["BookCategory"] = bt.BookCategory.map(lambda c: c.upper() if random.random() < .04 else (c.lower() if random.random() < .04 else c))
lower = bt.sample(frac=0.02, random_state=3).index
bt.loc[lower, "StudentID"] = bt.loc[lower, "StudentID"].str.lower() + " "      # whitespace / case noise
# a few invalid rows: return before checkout, unknown ISBN
bad = bt.sample(12, random_state=5).index
bt.loc[bad, "ReturnDate_s"] = bt.loc[bad, "CheckoutDate"].map(lambda x: fmt_iso(x - dt.timedelta(random.randint(1, 9))))
bad2 = bt.sample(6, random_state=6).index
bt.loc[bad2, "BookISBN"] = "978-0000000000"
# exact duplicates (same TransactionID twice) and logical duplicates (same student/book/date, new ID)
exact = bt.sample(frac=0.012, random_state=7)
logical = bt.sample(frac=0.006, random_state=8).copy()
logical["TransactionID"] = range(tid, tid + len(logical)); tid += len(logical)
bt = pd.concat([bt, exact, logical]).sort_values(["CheckoutDate", "TransactionID"]).reset_index(drop=True)
src1 = bt[["TransactionID", "StudentID", "BookISBN", "CheckoutDate_s", "ReturnDate_s", "Department", "BookCategory"]].rename(
    columns={"CheckoutDate_s": "CheckoutDate", "ReturnDate_s": "ReturnDate"})
src1.to_csv(os.path.join(HERE, "book_transactions.csv"), index=False)

# MySQL dump version of source 1
with open(os.path.join(HERE, "book_transactions_mysql.sql") if WRITE_EXTRAS else os.devnull, "w") as f:
    f.write("-- MySQL dump of legacy Book Lending System (library_lending)\n")
    f.write("CREATE DATABASE IF NOT EXISTS library_lending;\nUSE library_lending;\n")
    f.write("DROP TABLE IF EXISTS book_transactions;\nCREATE TABLE book_transactions (\n  TransactionID INT,\n"
            "  StudentID VARCHAR(20),\n  BookISBN VARCHAR(20),\n  CheckoutDate VARCHAR(20),  -- legacy rows hold text dates\n"
            "  ReturnDate VARCHAR(20) NULL,\n  Department VARCHAR(50),\n  BookCategory VARCHAR(50)\n) ENGINE=InnoDB;\n")
    def q(v):
        return "NULL" if v is None or (isinstance(v, float) and math.isnan(v)) else "'" + str(v).replace("'", "''") + "'"
    rows = src1.values.tolist()
    for i in range(0, len(rows), 500):
        chunk = rows[i:i + 500]
        f.write("INSERT INTO book_transactions VALUES\n" + ",\n".join(
            "(" + ",".join([str(r[0])] + [q(x) for x in r[1:]]) + ")" for r in chunk) + ";\n")

# ================================================================ SOURCE 2: DIGITAL
journals = ["Journal of Data Science", "IEEE Transactions on Knowledge and Data Engineering", "The Lancet Global Health",
            "African Journal of Business Management", "Journal of Engineering Education", "Harvard Law Review",
            "Nature Climate Change", "BMC Public Health", "ACM Computing Surveys", "Journal of African History",
            "Computers & Education", "Journal of Finance", "Medical Education", "Structural Safety", "Ecology Letters",
            "Journal of Legal Studies", "International Journal of Educational Research", "Journal of Physics: Conference Series"]
j_dept = ["Computer Science", "Computer Science", "Medicine & Health Sciences", "Business", "Engineering", "Law",
          "Natural Sciences", "Medicine & Health Sciences", "Computer Science", "Arts & Humanities", "Education", "Business",
          "Medicine & Health Sciences", "Engineering", "Natural Sciences", "Law", "Education", "Natural Sciences"]
j_pop = np.array([2.2, 1.6, 2.6, 1.3, 1.5, 1.4, 1.0, 2.0, 1.3, 0.7, 0.9, 1.1, 1.2, 0.9, 0.8, 0.9, 0.8, 1.0])
ebooks = [(t, d) for t, d in zip(bk_df.Title[:80], bk_df.SubjectDepartment[:80])]
articles = [(f"Open-access article: {random.choice(subjects[d])} ({random.randint(2019, 2025)})", d) for d in random.choices(DNAMES, k=40)]
dbs = [("Scopus", None), ("JSTOR", None), ("PubMed Central", None), ("HeinOnline", "Law"), ("IEEE Xplore", "Computer Science")]

dig = []
staff_ids = [f"STF-{i:03d}" for i in range(1, 61)] + [f"FAC-{i:03d}" for i in range(1, 121)]
staff_dept = {s: random.choice(DNAMES) for s in staff_ids}
for d in DAYS:
    trend = 1 + 0.032 * month_index(d)          # digital growing ~3%/month
    n = np.random.poisson(26 * season(d) * trend)
    if d.month == 10 and d.year == 2025 and 6 <= d.day <= 12:
        n = int(n * 0.35)                       # planted anomaly: proxy/authentication outage
    for _ in range(n):
        r = random.random()
        if r < 0.80:
            s = st_df.iloc[np.random.choice(len(st_df), p=stu_w)]
            if random.random() > APPETITE[s.Department][1] / 1.8:
                continue
            uid, dept = s.StudentID, s.Department
            utype = "Grad Student" if s.Level == "Graduate" else "Student"
        else:
            uid = random.choice(staff_ids); dept = staff_dept[uid]
            utype = "Faculty" if uid.startswith("FAC") else "Staff"
        grad = utype in ("Grad Student", "Faculty")
        rt = np.random.choice(["Journal", "E-book", "Article", "Database"],
                              p=[.45, .25, .22, .08] if grad else [.22, .48, .25, .05])
        if rt == "Journal":
            pw = j_pop * np.where(np.array(j_dept) == dept, 3.0, 1.0)
            title = journals[np.random.choice(len(journals), p=pw / pw.sum())]
        elif rt == "E-book":
            cand = [t for t, dd in ebooks if dd == dept] or [t for t, _ in ebooks]
            title = random.choice(cand)
        elif rt == "Article":
            title = random.choice(articles)[0]
        else:
            title = random.choice(dbs)[0]
        cnt = max(1, int(np.random.geometric(0.35)))
        if utype in ("Staff", "Faculty") and random.random() < 0.004:
            cnt = random.randint(1000, 1600)    # bulk/systematic download batch (formatted with comma later)
        durm = int(max(3, np.random.gamma(2, 22 if rt != "Article" else 12) * (1.3 if grad else 1)))
        dig.append(dict(date=d, UserID=uid, UserType=utype, ResourceType=rt, ResourceTitle=title, Faculty=dept,
                        DownloadCount=cnt, Duration_Minutes=durm))
dg = pd.DataFrame(dig)
# ---- inject issues
FAC_VARIANTS = {k: v[1] for k, v in DEPTS.items()}
dg["Faculty"] = dg.Faculty.map(lambda f: random.choice(FAC_VARIANTS[f]) if random.random() < .7 else f)
dg["ResourceType"] = dg.ResourceType.map(lambda t: {"E-book": random.choice(["E-book", "e-Book", "EBOOK", "eBook"]),
                                                    "Journal": random.choice(["Journal", "journal", "Journal"]),
                                                    "Article": random.choice(["Article", "article"]),
                                                    "Database": "Database"}[t])
dg["UserType"] = dg.UserType.map(lambda u: {"Student": random.choice(["Student", "student", "UG Student"]),
                                            "Grad Student": random.choice(["Grad Student", "Graduate Student", "Postgrad"]),
                                            "Staff": "Staff", "Faculty": random.choice(["Faculty", "Lecturer"])}[u])
old = dg.date < dt.date(2024, 9, 1)               # legacy system did not capture reading time
dg.loc[old & (np.random.rand(len(dg)) < 0.62), "Duration_Minutes"] = None
dg.loc[dg.sample(frac=0.03, random_state=9).index, "Duration_Minutes"] = None
dg["DownloadCount"] = dg.DownloadCount.map(lambda c: f"{c:,}" if c >= 1000 else c)
neg = dg.sample(8, random_state=10).index; dg.loc[neg, "DownloadCount"] = -1                # invalid
txt = dg.sample(5, random_state=11).index; dg.loc[txt, "DownloadCount"] = "n/a"             # type mismatch
dg = pd.concat([dg, dg.sample(frac=0.008, random_state=12)])                                # duplicate rows
dg = dg.sort_values("date").reset_index(drop=True)
sheets = {
    "Downloads_2024H1": (dg[dg.date < dt.date(2024, 7, 1)], fmt_us),           # 01/15/2024
    "Downloads_2024H2": (dg[(dg.date >= dt.date(2024, 7, 1)) & (dg.date < dt.date(2025, 1, 1))], fmt_ydm),  # 2024-15-01
    "Downloads_2025":   (dg[dg.date >= dt.date(2025, 1, 1)], fmt_mon),          # Jan 15, 2024
}
with pd.ExcelWriter(os.path.join(HERE, "digital_usage.xlsx"), engine="openpyxl") as xw:
    for name, (df, f) in sheets.items():
        out = df.copy()
        out.insert(0, "Date", out.pop("date").map(f))
        out = out[["Date", "UserID", "UserType", "ResourceType", "ResourceTitle", "Faculty", "DownloadCount", "Duration_Minutes"]]
        out.to_excel(xw, sheet_name=name, index=False)
    pd.DataFrame({"Note": ["Export from Digital Resources System (EZproxy + vendor COUNTER reports).",
                           "Each sheet was exported by a different staff member - date formats differ per sheet.",
                           "Duration_Minutes was not captured before Sept 2024 for most sessions."]}).to_excel(xw, sheet_name="README", index=False)

# ================================================================ SOURCE 3: ROOMS
slots = [(8, 10), (10, 12), (12, 14), (14, 16), (16, 18), (18, 20), (20, 22)]
slot_w = np.array([0.55, 0.95, 0.85, 1.35, 1.25, 0.9, 0.4])
purposes = ["Study", "Group Project", "Meeting", "Exam Preparation", "Presentation Practice", "Tutoring"]
rm = []
bid = 5001
room_w = rm_df["pop"].values / rm_df["pop"].sum()
for d in DAYS:
    trend = 1 + 0.008 * month_index(d)
    n = np.random.poisson(17 * season(d) * trend)
    for _ in range(n):
        walk = random.random() < 0.08
        s = st_df.iloc[np.random.choice(len(st_df), p=stu_w)]
        if not walk and random.random() > APPETITE[s.Department][2] / 1.6:
            continue
        room = rm_df.iloc[np.random.choice(len(rm_df), p=room_w)]
        sl = slots[np.random.choice(len(slots), p=slot_w / slot_w.sum())]
        exam = d.month in (4, 5, 11)
        purp = np.random.choice(purposes, p=[.30, .25, .10, .20, .08, .07] if exam else [.33, .30, .14, .08, .08, .07])
        if room.RoomType == "Individual": purp = random.choice(["Study", "Exam Preparation"])
        dur = random.choice([1.0, 1.5, 2.0, 2.0, 2.0, 2.5, 3.0, 3.5, 4.0])
        rm.append(dict(BookingID=bid, RoomNumber=room.RoomNumber, date=d, slot=sl,
                       StudentID=None if walk else s.StudentID, DurationHours=dur, Purpose=purp))
        bid += 1
rb = pd.DataFrame(rm)
# ---- inject issues
rb["RoomNumber"] = rb.RoomNumber.map(lambda r: random.choice([r, r, f"R-{r[1:]}", f"Room{r[1:]}", f"room {r[1:]}"]))
rb["BookingDate"] = rb.date.map(lambda x: fmt_iso(x) if random.random() < .6 else fmt_dmy(x))
def slot_text(sl):
    a, b = sl
    def h(x): return f"{x if x <= 12 else x - 12}{'AM' if x < 12 else 'PM'}"
    r = random.random()
    if r < 0.55: return f"{h(a)}-{h(b)}"                         # 8AM-10AM
    if r < 0.70: return f"{a:02d}:00-{b:02d}:00"                 # 14:00-16:00
    if r < 0.85: return "Morning" if a < 12 else ("Afternoon" if a < 17 else "Evening")
    return "AM" if a < 12 else "PM"
rb["TimeSlot"] = rb.slot.map(slot_text)
rb["DurationHours"] = rb.DurationHours.map(lambda x: x if random.random() < .9 else random.choice([f"{x}", f"{x}h", str(x).replace(".", ",")]))
badd = rb.sample(4, random_state=13).index; rb.loc[badd, "DurationHours"] = random.choice(["-2", "25", "abc"])
rb["Purpose"] = rb.Purpose.map(lambda p: p if random.random() < .9 else p.lower())
exact = rb.sample(frac=0.015, random_state=14)                        # system double-submit
near = rb.sample(frac=0.01, random_state=15).copy()                   # re-entered with new ID and slightly different slot text
near["BookingID"] = range(bid, bid + len(near)); bid += len(near)
near["TimeSlot"] = near.slot.map(lambda sl: f"{sl[0]:02d}:00-{sl[1]:02d}:00")
rb = pd.concat([rb, exact, near]).sort_values(["date", "BookingID"]).reset_index(drop=True)
rb[["BookingID", "RoomNumber", "BookingDate", "TimeSlot", "StudentID", "DurationHours", "Purpose"]].to_csv(
    os.path.join(HERE, "room_bookings.csv"), index=False)

# ================================================================ INCREMENTAL DELTA (Dec 2025)
# 1) returns for loans that were open at the end of November, 2) brand-new December loans
open_loans = src1[src1.ReturnDate.isna()].drop_duplicates("TransactionID").sample(60, random_state=16).copy()
open_loans["ReturnDate"] = [fmt_iso(dt.date(2025, 12, random.randint(1, 5))) for _ in range(len(open_loans))]
new = []
next_id = int(src1.TransactionID.max()) + 1
for d in [dt.date(2025, 12, i) for i in range(1, 6)]:
    for _ in range(np.random.poisson(30 * season(d))):
        s = st_df.iloc[np.random.choice(len(st_df), p=stu_w)]
        b = bk_df.iloc[np.random.choice(len(bk_df), p=pop_w)]
        new.append(dict(TransactionID=next_id, StudentID=s.StudentID, BookISBN=b.ISBN, CheckoutDate=fmt_iso(d),
                        ReturnDate=None, Department=messy_dept(s.Department), BookCategory=b.Category))
        next_id += 1
pd.concat([open_loans, pd.DataFrame(new)]).to_csv(os.path.join(HERE, "incremental", "book_transactions_delta.csv"), index=False)

print(f"book_transactions.csv  rows={len(src1):,}")
print(f"digital_usage.xlsx     rows={len(dg):,}  sheets={list(sheets)}")
print(f"room_bookings.csv      rows={len(rb):,}")
print(f"students={len(st_df)}, books={len(bk_df)}, rooms={len(rm_df)}, delta rows={len(open_loans) + len(new)}")
