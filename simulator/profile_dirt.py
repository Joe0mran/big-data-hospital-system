import os
import pandas as pd

CSV_PATH = "data/raw/Hospital_Operations_Dataset_Dirty.csv"
OUT_PATH = "docs/dirt_profile.csv"

# ---- Load everything as text so no dirt is hidden ----
df = pd.read_csv(CSV_PATH, dtype=str, keep_default_na=False)
total = len(df)
rows = []  # the final table is collected here


def add(dirt_type, column, count, example=""):
    rows.append({
        "dirt_type": dirt_type,
        "column": column,
        "count": int(count),
        "pct_of_rows": round(100 * int(count) / total, 2),
        "example": example,
    })


def first_example(mask, col):
    vals = df.loc[mask, col]
    return str(vals.iloc[0]) if len(vals) else ""


def blank(col):
    return df[col].str.strip() == ""


# ---- 1. First look ----
print("=" * 70)
print("1. SHAPE AND COLUMNS")
print("=" * 70)
print(df.shape)
print(df.columns.tolist())
print(df.head(5).to_string())

# ---- 2. Department ----
print("\n" + "=" * 70)
print("2. DEPARTMENT (repr shows hidden spaces)")
print("=" * 70)
print(df["Department"].map(repr).value_counts().to_string())

CANONICAL = ["Emergency", "ICU", "Cardiology", "Neurology", "Oncology",
             "Orthopedics", "General Surgery", "Gynecology", "Pediatrics",
             "Dermatology"]
dep = df["Department"]
dep_strip = dep.str.strip()
dep_blank = dep_strip == ""
dep_unknown = dep_strip.str.lower().isin(["?", "unknown"])
dep_spaces = (dep != dep_strip) & ~dep_blank
dep_variant = ~dep_blank & ~dep_unknown & ~dep_strip.isin(CANONICAL)

add("Department blank", "Department", dep_blank.sum(), "")
add("Department '?' or 'Unknown'", "Department", dep_unknown.sum(),
    first_example(dep_unknown, "Department"))
add("Department extra spaces", "Department", dep_spaces.sum(),
    repr(first_example(dep_spaces, "Department")))
add("Department spelling/case variant", "Department", dep_variant.sum(),
    first_example(dep_variant, "Department"))

print("\nVariants (after trimming spaces) that are not one of the 10 names:")
print(dep_strip[dep_variant].value_counts().to_string())

# ---- 3. Other text columns: show every distinct value ----
for col in ["Severity_Level", "Gender", "Insurance_Type", "Outcome",
            "Readmission_Flag"]:
    print("\n" + "=" * 70)
    print(f"3. {col} (repr shows hidden spaces)")
    print("=" * 70)
    print(df[col].map(repr).value_counts().to_string())

sev = df["Severity_Level"]
add("Severity blank", "Severity_Level", blank("Severity_Level").sum(), "")
add("Severity extra spaces", "Severity_Level",
    ((sev != sev.str.strip()) & ~blank("Severity_Level")).sum(),
    repr(first_example((sev != sev.str.strip()) & ~blank("Severity_Level"),
                       "Severity_Level")))
add("Severity distinct spellings (look at list above)", "Severity_Level",
    sev.str.strip().nunique(), "")

# ---- 4. Numbers: blanks, text mixed in, negative, absurd ----
def profile_number(col, low=None, high=None):
    st = df[col].str.strip()
    is_blank = st == ""
    pure = st.str.fullmatch(r"-?\d+(\.\d+)?")
    mixed = ~is_blank & ~pure
    num = pd.to_numeric(
        st.str.replace(",", "", regex=False).str.extract(r"(-?\d+\.?\d*)")[0],
        errors="coerce")
    add("Missing value", col, is_blank.sum(), "")
    add("Text mixed into number", col, mixed.sum(), first_example(mixed, col))
    if low is not None:
        bad = num < low
        add(f"Value below {low}", col, bad.sum(), first_example(bad, col))
    if high is not None:
        bad = num > high
        add(f"Value above {high}", col, bad.sum(), first_example(bad, col))


profile_number("Age", low=0, high=120)
profile_number("Wait_Time_Minutes", low=0, high=1000)
profile_number("Length_of_Stay_Days", low=0, high=365)
profile_number("Treatment_Cost_USD", low=0)

# ---- 5. Dates ----
print("\n" + "=" * 70)
print("5. DATE SAMPLES")
print("=" * 70)
for col in ["Admission_Date", "Discharge_Date"]:
    print(col, df[col].sample(5, random_state=1).tolist())
    print("text lengths:", df[col].str.len().value_counts().to_dict())

parsed = {}
for col in ["Admission_Date", "Discharge_Date"]:
    st = df[col].str.strip()
    is_blank = st == ""
    date_only = st.str.fullmatch(r"\d{4}-\d{2}-\d{2}")
    parsed[col] = pd.to_datetime(st.where(~is_blank), errors="coerce",
                                 format="mixed")
    unparseable = ~is_blank & parsed[col].isna()
    add("Missing value", col, is_blank.sum(), "")
    add("Date-only (no time)", col, date_only.sum(),
        first_example(date_only, col))
    add("Unparseable date", col, unparseable.sum(),
        first_example(unparseable, col))

before = parsed["Discharge_Date"] < parsed["Admission_Date"]
add("Discharge before admission", "Discharge_Date", before.sum(),
    first_example(before, "Discharge_Date"))

# ---- 6. Duplicates and repeated patient IDs ----
pid_blank = blank("Patient_ID")
full_dup = df.duplicated()
id_repeat = df.duplicated("Patient_ID") & ~pid_blank
id_only = id_repeat & ~full_dup

add("Patient_ID blank", "Patient_ID", pid_blank.sum(), "")
add("Exact duplicate row (extra copy)", "all columns", full_dup.sum(),
    first_example(full_dup, "Patient_ID"))
add("Repeated Patient_ID, different row (readmission?)", "Patient_ID",
    id_only.sum(), first_example(id_only, "Patient_ID"))
add("Distinct Patient_IDs that appear more than once", "Patient_ID",
    df.loc[df.duplicated("Patient_ID", keep=False) & ~pid_blank,
           "Patient_ID"].nunique(), "")

# ---- 7. Final table ----
table = pd.DataFrame(rows)
print("\n" + "=" * 70)
print(f"FINAL TABLE OF DIRT COUNTS (total rows = {total})")
print("=" * 70)
print(table.to_string(index=False))

os.makedirs("docs", exist_ok=True)
table.to_csv(OUT_PATH, index=False)
print(f"\nSaved to {OUT_PATH}")

# ================= 8. EXTRA CHECKS =================
print("\n" + "=" * 70)
print("8A. THE BAD ADMISSION DATES (length 10)")
print("=" * 70)
bad_adm = df["Admission_Date"].str.len() == 10
print("rows:", bad_adm.sum(), "| of them unparseable:",
      parsed["Admission_Date"][bad_adm].isna().sum())
print(df.loc[bad_adm, "Admission_Date"]
      .str.replace(r"\d", "9", regex=True).value_counts().to_string())
print(df.loc[bad_adm, "Admission_Date"].sample(12, random_state=1).tolist())

print("\n" + "=" * 70)
print("8B. REPEATED Patient_ID, NOT exact copies")
print("=" * 70)
rep = df[df.duplicated("Patient_ID", keep=False) & ~df.duplicated(keep=False)]
print("rows:", len(rep))
cols = ["Patient_ID", "Department", "Admission_Date", "Discharge_Date",
        "Length_of_Stay_Days", "Wait_Time_Minutes", "Outcome"]
print(rep.sort_values("Patient_ID").head(12)[cols].to_string())

print("\n" + "=" * 70)
print("8C. WAIT TIME BREAKDOWN")
print("=" * 70)
w = df["Wait_Time_Minutes"].str.strip()
w_blank = w == ""
w_text = ~w_blank & ~w.str.fullmatch(r"-?\d+(\.\d+)?")
w_num = pd.to_numeric(w.str.extract(r"(-?\d+\.?\d*)")[0], errors="coerce")
print("text patterns:",
      w[w_text].str.replace(r"\d+", "9", regex=True).value_counts().to_dict())
print("rows to reject (blank, negative or above 1000):",
      (w_blank | (w_num < 0) | (w_num > 1000)).sum())

print("\n" + "=" * 70)
print("8D. DISCHARGE vs ADMISSION + STAY DAYS")
print("=" * 70)
adm = parsed["Admission_Date"]
dis = parsed["Discharge_Date"]
los = pd.to_numeric(df["Length_of_Stay_Days"], errors="coerce")
diff = (dis - adm).dt.total_seconds() / 86400
print("rows with both dates:", diff.notna().sum(),
      "| discharge = admission + stay days:", ((diff - los).abs() < 0.001).sum())
print("discharge before admission:", before.sum(),
      "| of those with negative stay:", (before & (los < 0)).sum())

print("\n8E. Unusable departments (blank, ?, Unknown, NULL):",
      dep_strip.str.lower().isin(["", "?", "unknown", "null"]).sum())

# ================= 9. BED TABLE (total_beds, starting_occupied) =================
import math

REBUILD_DISCHARGE = True   # True = rebuild bad discharge from stay days; False = reject them

MAP = {"emergency": "EMERGENCY", "emergancy": "EMERGENCY", "icu": "ICU",
       "icu-adults": "ICU", "cardiology": "CARDIOLOGY",
       "cardiology dept.": "CARDIOLOGY", "neurology": "NEUROLOGY",
       "oncology": "ONCOLOGY", "orthopedics": "ORTHOPEDICS",
       "general surgery": "GENERAL_SURGERY", "gynecology": "GYNECOLOGY",
       "pediatrics": "PEDIATRICS", "dermatology": "DERMATOLOGY"}

c = df.drop_duplicates().copy()
c["dep"] = c["Department"].str.strip().str.lower().map(MAP)
c["adm"] = pd.to_datetime(c["Admission_Date"].str.strip(), errors="coerce", format="mixed")
dis_txt = c["Discharge_Date"].str.strip()
c["dis"] = pd.to_datetime(dis_txt.where(dis_txt != ""), errors="coerce", format="mixed")
c["los"] = pd.to_numeric(c["Length_of_Stay_Days"], errors="coerce")

c = c[c["dep"].notna() & c["adm"].notna()].copy()
print("\nclean rows:", len(c))

if REBUILD_DISCHARGE:
    fix = (c["dis"].isna() | (c["dis"] < c["adm"])) & c["los"].between(0, 365)
    c.loc[fix, "dis"] = c.loc[fix, "adm"] + pd.to_timedelta(c.loc[fix, "los"], unit="D")
c = c[c["dis"].notna() & (c["dis"] >= c["adm"])]

START, END = pd.Timestamp("2026-04-26"), pd.Timestamp("2026-06-26")
res = []
for d, x in c.groupby("dep"):
    start = int(((x["adm"] < START) & (x["dis"] >= START)).sum())
    a = x.loc[(x["adm"] >= START) & (x["adm"] < END), "adm"]
    o = x.loc[(x["dis"] >= START) & (x["dis"] < END), "dis"]
    ev = pd.concat([pd.DataFrame({"t": a, "d": 1}), pd.DataFrame({"t": o, "d": -1})])
    ev = ev.sort_values(["t", "d"])
    peak = max(start, int((start + ev["d"].cumsum()).max()))
    res.append({"department": d, "total_beds": math.ceil(peak * 1.15),
                "starting_occupied": start, "peak": peak})
print(pd.DataFrame(res).to_string(index=False))

# ================= 10. FINAL CORRECTED TABLE =================
total = len(df)
rows = []
def add(n, dirt, col, count, example, action):
    rows.append({"no": n, "dirt": dirt, "column": col, "count": int(count),
                 "pct": round(100 * int(count) / total, 2),
                 "example": example, "m3_action": action})

def num(col):
    s = df[col].str.strip()
    return s, pd.to_numeric(s.str.extract(r"(-?\d+\.?\d*)")[0], errors="coerce")

dep = df["Department"]; ds = dep.str.strip(); dl = ds.str.lower()
unusable = dl.isin(["", "?", "unknown", "null"])
spaced = (dep != ds) & ~unusable
alias = dl.isin(["emergancy", "icu-adults", "cardiology dept."])
adm_txt = df["Admission_Date"].str.strip()
dis_txt = df["Discharge_Date"].str.strip()
adm = pd.to_datetime(adm_txt, errors="coerce", format="mixed")
dis = pd.to_datetime(dis_txt.where(dis_txt != ""), errors="coerce", format="mixed")
w, wn = num("Wait_Time_Minutes")
a, an = num("Age"); l, ln = num("Length_of_Stay_Days"); c, cn = num("Treatment_Cost_USD")
sev_ok = df["Severity_Level"].isin(["Low", "Medium", "High", "Critical"])
gen_ok = df["Gender"].isin(["Male", "Female"])
full_dup = df.duplicated()
id_rep = df.duplicated("Patient_ID") & ~full_dup

add(1, "Exact duplicate rows (extra copies)", "all", full_dup.sum(), "PAT075722", "Drop (not reject)")
add(2, "Repeated Patient_ID, different data", "Patient_ID", id_rep.sum(), "PAT000027", "Keep (readmission)")
add(3, "Department extra spaces / lower case", "Department", spaced.sum(), "' icu '", "Trim, lower, look up")
add(4, "Department misspelling or alias", "Department", alias.sum(), "Emergancy, ICU-Adults, Cardiology Dept.", "Map to code")
add(5, "Department unusable", "Department", unusable.sum(), "blank, ?, NULL, Unknown", "Reject UNKNOWN_DEPARTMENT")
add(6, "Admission date unreadable", "Admission_Date", (adm_txt.ne("") & adm.isna()).sum(), "not-a-date, 2025-13-40, 02/30/2025", "Reject BAD_TIMESTAMP")
add(7, "Date-only (valid) values", "both dates", ((adm_txt.str.len() == 10) & adm.notna()).sum() + ((dis_txt.str.len() == 10) & dis.notna()).sum(), "none", "Nothing to do")
add(8, "Discharge missing", "Discharge_Date", (dis_txt == "").sum(), "blank", "TEAM DECISION")
add(9, "Discharge before admission", "Discharge_Date", (dis < adm).sum(), "", "TEAM DECISION")
add(10, "Wait text mixed in", "Wait_Time_Minutes", (w.ne("") & ~w.str.fullmatch(r"-?\d+(\.\d+)?")).sum(), "184 min", "Strip 'min'")
add(11, "Wait blank", "Wait_Time_Minutes", (w == "").sum(), "", "Reject BAD_WAIT")
add(12, "Wait negative", "Wait_Time_Minutes", (wn < 0).sum(), "-20", "Reject BAD_WAIT")
add(13, "Wait above 1000", "Wait_Time_Minutes", (wn > 1000).sum(), "9999", "Reject BAD_WAIT")
add(14, "Severity not Low/Medium/High/Critical", "Severity_Level", (~sev_ok).sum(), "low, CRITICAL , Severe, Very High", "Not in contract")
add(15, "Gender not Male/Female", "Gender", (~gen_ok).sum(), "U, X, N/A, blank", "Not in contract")
add(16, "Insurance blank", "Insurance_Type", (df["Insurance_Type"].str.strip() == "").sum(), "", "Not in contract")
add(17, "Age text", "Age", (a.ne("") & ~a.str.fullmatch(r"-?\d+(\.\d+)?")).sum(), "92 years", "Not in contract")
add(18, "Age negative or above 120", "Age", ((an < 0) | (an > 120)).sum(), "-5, 999", "Not in contract")
add(19, "Stay negative or above 365", "Length_of_Stay_Days", ((ln < 0) | (ln > 365)).sum(), "-3, 999", "Not in contract")
add(20, "Cost with $ sign", "Treatment_Cost_USD", c.str.contains(r"\$").sum(), "$302", "Not in contract")
add(21, "Cost negative", "Treatment_Cost_USD", (cn < 0).sum(), "-500", "Not in contract")

final = pd.DataFrame(rows)
print("\n" + "=" * 70)
print("CORRECTED ONE-PAGE TABLE (total rows =", total, ")")
print("=" * 70)
print(final.to_string(index=False))
final.to_csv("docs/dirt_profile.csv", index=False)
print("\nSaved to docs/dirt_profile.csv (replaced the old version)")

# ================= 11. SAVE department_ref + variants =================
import csv

ref = (pd.DataFrame(res)[["department", "total_beds", "starting_occupied"]]
       .sort_values("department"))
assert len(ref) == 10, "expected 10 departments, got " + str(len(ref))
ref.to_csv("data/department_ref.csv", index=False)
print("\nSaved data/department_ref.csv")
print(ref.to_string(index=False))

raw_counts = df["Department"].value_counts()
var = pd.DataFrame({"raw_department": raw_counts.index,
                    "count": raw_counts.values})
var["department"] = var["raw_department"].str.strip().str.lower().map(MAP)
var["action"] = var["department"].map(lambda x: "REJECT" if pd.isna(x) else "MAP")
var["department"] = var["department"].fillna("")
var = var.sort_values(["action", "department", "raw_department"])
var[["raw_department", "department", "action", "count"]].to_csv(
    "docs/department_variants.csv", index=False, quoting=csv.QUOTE_ALL)
print("\nSaved docs/department_variants.csv:", len(var), "raw spellings")