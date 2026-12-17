# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "98b565cc-add8-48fd-987f-7855e72a692e",
# META       "default_lakehouse_name": "lh_DeliveryOrders",
# META       "default_lakehouse_workspace_id": "0146430d-3680-4486-9790-c21f1a98f87f",
# META       "known_lakehouses": [
# META         {
# META           "id": "98b565cc-add8-48fd-987f-7855e72a692e"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "dbc9c808-2493-913e-40e8-9bdb51186a26",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

import pdfplumber
import re
import os
import shutil
import uuid
from datetime import datetime, timezone
from pyspark.sql import Row
from pyspark.sql.types import *


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


from notebookutils import mssparkutils

PDF_FOLDER     = "/lakehouse/default/Files/Order"
SUCCESS_FOLDER = "/lakehouse/default/Files/Order/Success"
FAILED_FOLDER  = "/lakehouse/default/Files/Order/Failed"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# (No filename-based "already processed" skip anymore — every PDF sitting in
# PDF_FOLDER is reprocessed and MERGEd on every run. That's what lets an
# updated PDF that reuses a prior filename actually apply its changes;
# once a file merges successfully it's moved to SUCCESS_FOLDER, so it won't
# be seen again unless someone puts it back to force a reprocess.)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import timedelta

_MONTHS = "Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec"

def _contract_period(text: str):
    """(start, end) dates from 'Contract: 150245/3 Nov 1, 2026 - Nov 30, 2026 ...', or None."""
    m = re.search(rf"Contract:[^\n]*?\b((?:{_MONTHS})\w*\s+\d{{1,2}},\s*20\d\d)\s*-\s*((?:{_MONTHS})\w*\s+\d{{1,2}},\s*20\d\d)",
                  text or "", re.IGNORECASE)
    if not m:
        return None
    try:
        return tuple(datetime.strptime(re.sub(r"^(\w{3})\w*\s+(\d{1,2}),\s*", r"\1 \2, ", g), "%b %d, %Y").date()
                     for g in m.groups())
    except ValueError:
        return None

def parse_order_date(date_str: str, reference_text: str) -> str:
    """'23-Mar' (no year) or 'Mar 1, 2026' -> ISO string.
    A day-month without year gets the year that puts it in (or nearest to) the contract
    period, so a January discharge on a December order lands in the next year."""
    if not date_str:
        return None
    raw = date_str.strip()

    try:
        return datetime.strptime(raw, "%b %d, %Y").strftime("%Y-%m-%dT00:00:00.000Z")
    except ValueError:
        pass

    m = re.match(r"^(\d{1,2})-(\w{3})", raw)
    if not m:
        return None

    period = _contract_period(reference_text)
    if period:
        start, end = period
        candidates = []
        for y in range(start.year - 1, end.year + 2):
            try:
                candidates.append(datetime.strptime(f"{m.group(1)}-{m.group(2)}-{y}", "%d-%b-%Y").date())
            except ValueError:
                pass
        if candidates:
            dist = lambda d: 0 if start <= d <= end else min(abs((d - start).days), abs((d - end).days))
            return min(candidates, key=dist).strftime("%Y-%m-%dT00:00:00.000Z")

    # No contract period: first year mentioned in the document (old behaviour)
    year_match = re.search(r'\b(20\d{2})\b', reference_text or "")
    year = int(year_match.group(1)) if year_match else datetime.now().year
    try:
        return datetime.strptime(f"{m.group(1)}-{m.group(2)}-{year}", "%d-%b-%Y").strftime("%Y-%m-%dT00:00:00.000Z")
    except ValueError:
        return None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import date, timedelta

def _easter_sunday(year: int) -> date:
    # Anonymous Gregorian algorithm
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day)

def danish_holidays(year: int) -> set:
    easter = _easter_sunday(year)
    holidays = {
        date(year, 1, 1),                  # New Year's Day
        easter - timedelta(days=3),        # Maundy Thursday
        easter - timedelta(days=2),        # Good Friday
        easter,                            # Easter Sunday
        easter + timedelta(days=1),        # Easter Monday
        easter + timedelta(days=39),       # Ascension Day
        easter + timedelta(days=49),       # Whit Sunday
        easter + timedelta(days=50),       # Whit Monday
        date(year, 12, 25),                # Christmas Day
        date(year, 12, 26),                # 2nd Christmas Day
    }
    if year < 2024:
        # Store Bededag (General Prayer Day) - abolished as a public holiday from 2024
        holidays.add(easter + timedelta(days=26))
    return holidays

def is_danish_workday(d: date) -> bool:
    return d.weekday() < 5 and d not in danish_holidays(d.year)

def earliest_workday_before(d: date) -> date:
    prev = d - timedelta(days=1)
    while not is_danish_workday(prev):
        prev -= timedelta(days=1)
    return prev

def _tidy_city(city: str) -> str:
    """'OUD-AlBLAS' -> 'Oud-Alblas', 'BRANDWIJK' -> 'Brandwijk'; 'Den Ham' / "'s-Hertogenbosch" unchanged."""
    parts = re.split(r"([ \-])", city)
    return "".join(p.capitalize() if len(p) > 1 and any(ch.isupper() for ch in p[1:]) else p for p in parts)

_POSTCODE_CITY = [
    re.compile(r"^\d{4}\s?[A-Z]{2}\s+(.+)$"),   # NL: 9206 AJ Drachten / 2969LC Oud-Alblas
    re.compile(r"^\d{4,5}\s+(.+)$"),            # BE / DE / DK: 2900 Schoten
]

def city_from_address(address: str) -> str:
    """City from the discharge address: the text after the postcode, e.g.
    'De Meerpaal 9, 9206 AJ Drachten, The Netherlands' -> 'Drachten'. Blank if no postcode line."""
    for part in (address or "").split(","):
        part = part.strip()
        for rx in _POSTCODE_CITY:
            m = rx.match(part)
            if m:
                return _tidy_city(m.group(1).strip())
    return ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# --- Order table, read by column position ------------------------------------------
# Cefetra's order table: Order nr | Loading date | Discharge date | Tonnage | Loading Nr |
# Discharge Nr | License plate | Discharge time. The values of a line sit a few pt above
# its order number; remarks (e.g. **ORDER CANCELLED**, **NEW DATES**) on the line below.
# Plain text loses the columns (a customer's own C-number in Discharge Nr was once taken
# for the order number), so positions are used. Text patterns remain as a fallback.
_TABLE_COLS = [("orderNr", r"^Order"), ("loadingDate", r"^Loading\s*date"), ("dischargeDate", r"^Discharge$"),
               ("tonnage", r"^Tonnage"), ("loadingNr", r"^Loading\s*Nr"), ("dischargeNr", r"^Discharge\s*Nr"),
               ("licensePlate", r"^License"), ("dischargeTime", r"^Discharge\s*time")]
_ORDER_NR_RE = re.compile(r"^C\s*(\d{5,7}/\d{1,3})$")
_CANCEL_RE = re.compile(r"CANCEL+E?D", re.IGNORECASE)
_DAY_MON_RE = re.compile(r"^\d{1,2}-[A-Za-z]{3}$")

def _merge_header_words(words):
    out = []
    for w in sorted(words, key=lambda w: w["x0"]):
        if out and w["x0"] - out[-1]["x1"] < 4 and not re.match(r"^(Order|Loading|Discharge|Tonnage|License)", w["text"]):
            out[-1] = {**out[-1], "text": out[-1]["text"] + w["text"], "x1": w["x1"]}
        else:
            out.append(dict(w))
    return out

def parse_order_table(pdf_path: str):
    """Order lines from page 1 by column position. Returns (rows, error)."""
    with pdfplumber.open(pdf_path) as pdf:
        words = pdf.pages[0].extract_words(x_tolerance=2, y_tolerance=2)
    ton = [w for w in words if w["text"] == "Tonnage"]
    if len(ton) != 1:
        return [], f"order table header not found ({len(ton)} 'Tonnage' headers)"
    htop = ton[0]["top"]
    header = _merge_header_words([w for w in words if abs(w["top"] - htop) < 3])
    cols = {}
    for name, pat in _TABLE_COLS:
        hit = [w for w in header if re.match(pat, w["text"], re.IGNORECASE)]
        if not hit:
            return [], f"column '{name}' not found in header {[w['text'] for w in header]}"
        cols[name] = hit[0]["x0"]
    order_x = cols["orderNr"]
    starts = sorted(cols.items(), key=lambda kv: kv[1])

    def col_of(x):
        name = starts[0][0]
        for n, x0 in starts:
            if x + 3 >= x0:
                name = n
        return name

    body = [w for w in words if w["top"] > htop + 15]
    end = min([w["top"] for w in body if w["text"] == "Please" and abs(w["x0"] - order_x) < 5] + [10 ** 6])
    body = [w for w in body if w["top"] < end - 2]

    orders, used = [], set()
    for w in sorted(body, key=lambda w: (round(w["top"]), w["x0"])):
        if abs(w["x0"] - order_x) > 6:
            continue
        txt, ids = w["text"], [id(w)]
        if txt == "C":
            nxt = [v for v in body if abs(v["top"] - w["top"]) < 2 and 0 <= v["x0"] - w["x1"] < 8]
            if nxt:
                txt, ids = "C" + nxt[0]["text"], ids + [id(nxt[0])]
        m = _ORDER_NR_RE.match(txt)
        if m:
            orders.append({"top": w["top"], "orderNumber": "C " + m.group(1)})
            used.update(ids)
    if not orders:
        return [], "no order numbers found in the order table"
    orders.sort(key=lambda o: o["top"])

    rest = [w for w in body if id(w) not in used]

    def has_date(ws):
        return any(col_of(w["x0"]) in ("loadingDate", "dischargeDate") and _DAY_MON_RE.match(w["text"]) for w in ws)

    # Values line of each order. Normally just above its order number; when the remark next
    # to the order number wraps onto two lines, the values sit ~9-10 pt higher and the
    # remark's first line is on the order-number line itself.
    picks, taken = [], set()
    for o in orders:
        data = [w for w in rest if o["top"] - 8 <= w["top"] <= o["top"] + 1]
        on_line = []
        if not has_date(data):
            above = [w for w in rest if o["top"] - 13 <= w["top"] < o["top"] - 8]
            if has_date(above):
                on_line = [w for w in data if col_of(w["x0"]) != "orderNr"]
                data = above + [w for w in data if col_of(w["x0"]) == "orderNr"]
        picks.append((o, data, on_line))
        taken.update(id(w) for w in data)

    rows = []
    for k, (o, data, on_line) in enumerate(picks):
        nxt_top = orders[k + 1]["top"] if k + 1 < len(orders) else end
        rem = [w for w in rest if o["top"] + 1 < w["top"] < min(nxt_top - 8, o["top"] + 30) and id(w) not in taken]
        r = {c: "" for c, _ in _TABLE_COLS if c != "orderNr"}
        extra = []
        for w in sorted(data, key=lambda w: w["x0"]):
            c = col_of(w["x0"])
            if c == "orderNr":
                extra.append(w["text"])
            else:
                r[c] = (r[c] + " " + w["text"]).strip()
        r["orderNumber"] = o["orderNumber"]
        r["remark"] = " ".join(extra + [w["text"] for w in sorted(on_line, key=lambda w: w["x0"])]
                               + [w["text"] for w in sorted(rem, key=lambda w: (round(w["top"]), w["x0"]))]).strip()
        r["cancelled"] = bool(_CANCEL_RE.search(" ".join(str(v) for v in r.values())))
        rows.append(r)
    return rows, None

def order_lines_from_text(text_p1: str):
    """Fallback: the earlier text-pattern parser (used only if the table can't be read)."""
    cancelled_set = set()
    for m in re.finditer(r"(C\s*\d+/\d+)[^\n]*(?:\n[^\n*]*)?\*+[^*\n]*CANCEL+E?D[^*\n]*\*+", text_p1, re.IGNORECASE):
        cancelled_set.add(m.group(1).replace(" ", ""))
    for m in re.finditer(r"(?:^|\n)[ \t]*\*+\s*(?:CANCEL+E?D|order\s*cancel+e?d)\s*\*+[\s\S]{0,5}?(C\s*\d+/\d+)", text_p1, re.IGNORECASE):
        cancelled_set.add(m.group(1).replace(" ", ""))
    nr_last = r"(\d{1,2}-\w{3})\s+(\d+(?:\.\d+)?\s*MT)\s+((?:(?!C\s*\d+/\d+)(?!\d{1,2}[:.]\d{2}-\d{1,2}[:.]\d{2}).)+?)?\s*(?:\d{1,2}[:.]\d{2}-\d{1,2}[:.]\d{2}\s+)?(C\s*\d+/\d+)"
    nr_first = r"(C\s*\d+/\d+)\s+(\d{1,2}-\w{3})(?:\s+\d{1,2}-\w{3})?\s+(\d+(?:\.\d+)?\s*MT)\s*([\w\d\.\_\+]*?)\s*(?:\d{1,2}[:.]\d{2}-\d{1,2}[:.]\d{2})?(?=\s|$)"
    found = re.findall(nr_last, text_p1) + [(d, t, l, o) for o, d, t, l in re.findall(nr_first, text_p1)]
    seen, out = set(), []
    for d, t, l, o in found:
        key = o.replace(" ", "")
        if key in seen:
            continue
        seen.add(key)
        out.append({"orderNumber": o, "dischargeDate": d, "tonnage": t, "dischargeNr": (l or "").strip(),
                    "dischargeTime": "", "remark": "", "cancelled": key in cancelled_set})
    return out

def extract_delivery_orders(pdf_path: str) -> list:
    try:
        with pdfplumber.open(pdf_path) as pdf:
            text_p1 = pdf.pages[0].extract_text(x_tolerance=2, y_tolerance=2) or ""
            text_p2 = pdf.pages[1].extract_text(x_tolerance=2, y_tolerance=2) if len(pdf.pages) > 1 else ""

        filename = os.path.basename(pdf_path)

        def find(pattern, text=text_p1, group=1, flags=re.IGNORECASE):
            m = re.search(pattern, text, flags)
            return m.group(group).strip() if m else None

        product = find(r"For the franco\s+(.+?)(?:Bulk|GMP\+|assured)", flags=re.IGNORECASE | re.DOTALL)
        if product:
            product = re.sub(r'\s+', ' ', product).strip().rstrip('-').strip()
            product = re.sub(r'\s*,\s*', ' ', product).strip()  # "Horse beans, hulls" -> "Horse beans hulls"

        contract  = find(r"Contract:\s+([^\n]+)")
        your_ref  = find(r"your ref:\s+([^\n]+)")

        buyer_block = find(r"Discharge address\s*([\s\S]+?)(?=Order\s*nr)", flags=re.IGNORECASE)
        buyer_lines = [l.strip() for l in buyer_block.splitlines() if l.strip() and not l.strip().startswith("tel.")] if buyer_block else []
        buyer_name    = buyer_lines[0] if len(buyer_lines) > 0 else ""
        buyer_address = ", ".join(buyer_lines[1:]) if len(buyer_lines) > 1 else ""

        material_legal_name = find(r"5\.\s+The\s+materials?\s+legal\s+name[:\s]+([^\n]+)", text=text_p2)
        idtf_code           = find(r"6\.\s+The\s+IDTF[- ]code[:\s]+([^\n]+)", text=text_p2)
        buyer2_name         = find(r"2\.\s+Our\s+name[:\s]+([^,\n]+)", text=text_p2)
        buyer2_address      = find(r"2\.\s+Our\s+name[:\s]+[^,\n]+,\s*([^\n]+)", text=text_p2)

        main_order_nr = find(r"Order\s+nr\s+(C\s*\d+)\s+page", text=text_p1)

        # --- Order lines (see parse_order_table) ---
        table_rows, table_err = parse_order_table(pdf_path)
        if table_err:
            print(f"  ! {filename}: {table_err} - falling back to text patterns")
            table_rows = order_lines_from_text(text_p1)

        rows = []
        for tr in table_rows:
            order_nr           = tr["orderNumber"]
            discharge_date_raw = tr["dischargeDate"]
            tonnage            = tr["tonnage"]
            discharge_nr         = tr["dischargeNr"]   # Cefetra's "Discharge Nr"; printed as the waybill's discharge number
            if re.fullmatch(r"C\s*\d+/\d+", discharge_nr or ""):
                discharge_nr = re.sub(r"^C\s*", "C ", discharge_nr)   # same "C 248085/1" format as order numbers
            is_cancelled       = tr["cancelled"]

            discharge_date = parse_order_date(discharge_date_raw, text_p1)

            if discharge_date:
                discharge_dt = datetime.strptime(discharge_date, "%Y-%m-%dT00:00:00.000Z").date()
                loading_date = earliest_workday_before(discharge_dt).strftime("%Y-%m-%dT00:00:00.000Z")
            else:
                loading_date = "1900-01-01T00:00:00.000Z"

            rows.append({
                "orderNumber":         re.sub(r"^C\s*", "C ", order_nr.strip()),
                "mainOrderNumber":     re.sub(r"^C\s*", "C ", main_order_nr) if main_order_nr else main_order_nr,
                "contract":            contract,
                "yourRef":             your_ref,
                "itemDescription":     product or "",
                "materialLegalName":   material_legal_name,
                "idtfCode":            idtf_code,
                "loadingDate":         loading_date,
                "dischargeDate":       discharge_date or "1900-01-01T00:00:00.000Z",
                "tonnage":             tonnage,
                "dischargeNumber":       discharge_nr.strip(),
                "manufacturerName":    "Aarhus Protein A/S",
                "manufacturerAddress": "Sydhavnsgade 1, 8000 Aarhus C, Denmark",
                "buyerName":           buyer_name,
                "buyerAddress":        buyer_address,
                "dischargeCity":       city_from_address(buyer_address),
                "buyerCefetraName":    buyer2_name,
                "buyerCefetraAddress": buyer2_address,
                "feedMaterialType":    find(r"3\.\s+The\s+words[:\s]+([^\n]+)", text=text_p2),
                "cancelled":           is_cancelled,
                "remark":              tr.get("remark", ""),
                "dischargeTime":       tr.get("dischargeTime", ""),
                "sourcePdfFilename":   filename,
            })

        return rows

    except Exception as e:
        print(f"Failed to extract {pdf_path}: {e}")
        return []

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import StructType, StructField, StringType, BooleanType

DELIVERY_ORDER_SCHEMA = StructType([
    StructField("id",                   StringType(),  False),
    StructField("orderNumber",          StringType(),  True),
    StructField("mainOrderNumber",      StringType(),  True),
    StructField("contract",             StringType(),  True),
    StructField("yourRef",              StringType(),  True),
    StructField("itemDescription",      StringType(),  True),
    StructField("materialLegalName",    StringType(),  True),
    StructField("idtfCode",             StringType(),  True),
    StructField("loadingDate",          StringType(),  True),
    StructField("dischargeDate",        StringType(),  True),
    StructField("tonnage",              StringType(),  True),
    StructField("dischargeNumber",        StringType(),  True),
    StructField("manufacturerName",     StringType(),  True),
    StructField("manufacturerAddress",  StringType(),  True),
    StructField("buyerName",            StringType(),  True),
    StructField("buyerAddress",         StringType(),  True),
    StructField("buyerCefetraName",     StringType(),  True),
    StructField("buyerCefetraAddress",  StringType(),  True),
    StructField("feedMaterialType",     StringType(),  True),
    StructField("cancelled",            BooleanType(), True),
    StructField("sourcePdfFilename",    StringType(),  True),
    StructField("lastUpdatedAt",        StringType(),  True),
    StructField("remark",               StringType(),  True),   # note under the order line, e.g. **NEW DATES**
    StructField("dischargeTime",        StringType(),  True),
    StructField("dischargeCity",        StringType(),  True),   # city from buyerAddress (display only, not compared)
])

# --- Order status --------------------------------------------------------------
# orderStatus: Active    = first version of the order line
#              Modified  = a later PDF changed one of COMPARE_FIELDS
#              Cancelled = the latest PDF marks the line cancelled
# changedFields   = every field that has changed since the first version
# statusChangedAt = when orderStatus/changedFields last changed
# A PDF identical to what's stored changes nothing (lastUpdatedAt included), so
# re-reading the same mails doesn't regenerate waybills. A PDF from an *older*
# mail than the stored one never overwrites it (dorder-<yyyyMMddHHmmss>- prefix).
# loadingDate is derived from dischargeDate, so it isn't compared on its own.
COMPARE_FIELDS = ["contract", "yourRef", "itemDescription", "materialLegalName", "idtfCode",
                  "dischargeDate", "tonnage", "dischargeNumber", "buyerName", "buyerAddress",
                  "buyerCefetraName", "buyerCefetraAddress", "feedMaterialType", "cancelled",
                  "remark", "dischargeTime"]
UPDATE_FIELDS = [f.name for f in DELIVERY_ORDER_SCHEMA.fields if f.name != "id"]
STATUS_COLUMNS = {"orderStatus": "STRING", "changedFields": "STRING", "statusChangedAt": "STRING",
                  "remark": "STRING", "dischargeTime": "STRING",
                  "dischargeCity": "STRING"}   # columns added to an existing table

def _stamp(alias):
    return f"regexp_extract(coalesce({alias}.sourcePdfFilename, ''), '^dorder-([0-9]{{14}})-', 1)"

_DIFF = "concat_ws(', ', " + ", ".join(
    f"CASE WHEN NOT (t.{c} <=> s.{c}) THEN '{c}' END" for c in COMPARE_FIELDS) + ")"
_NOT_OLDER = f"({_stamp('s')} = '' OR {_stamp('t')} = '' OR {_stamp('s')} >= {_stamp('t')})"
_ACC_FIELDS = f"array_join(array_distinct(filter(split(concat_ws(', ', t.changedFields, {_DIFF}), ', '), x -> x <> '')), ', ')"

# --- Change log ------------------------------------------------------------------
# OrderChanges gets one row per changed field (old -> new, formatted for reading) each
# time a later PDF changes an order line; written just before the MERGE applies it.
# changedAt = time of the mail that brought the change. Shown as a pop-up in the report.
FIELD_LABELS = {"contract": "Cefetra contract", "yourRef": "Contract #", "itemDescription": "Product",
                "materialLegalName": "Legal name", "idtfCode": "IDTF code", "dischargeDate": "Discharge date",
                "tonnage": "Tonnage", "dischargeNumber": "Discharge #", "buyerName": "Buyer",
                "buyerAddress": "Discharge address", "buyerCefetraName": "Cefetra name",
                "buyerCefetraAddress": "Cefetra address", "feedMaterialType": "Feed material",
                "cancelled": "Cancelled", "remark": "Remark", "dischargeTime": "Discharge time"}

def _fmt(alias, c):
    if c == "dischargeDate":
        return f"date_format(try_to_timestamp({alias}.{c}), 'dd-MM-yyyy')"
    if c == "cancelled":
        return f"CASE WHEN {alias}.{c} THEN 'Yes' WHEN {alias}.{c} IS NULL THEN NULL ELSE 'No' END"
    return f"CAST({alias}.{c} AS STRING)"

spark.sql("""CREATE TABLE IF NOT EXISTS OrderChanges (orderNumber STRING, changedAt TIMESTAMP, field STRING,
             fieldLabel STRING, oldValue STRING, newValue STRING, sourcePdfFilename STRING, loggedAt TIMESTAMP) USING DELTA""")

_FIELD_STRUCTS = ", ".join(
    f"named_struct('field', '{c}', 'label', '{FIELD_LABELS[c]}', 'o', {_fmt('t', c)}, 'n', {_fmt('s', c)}, "
    f"'d', NOT (t.{c} <=> s.{c}))" for c in COMPARE_FIELDS)
LOG_SQL = f"""
    INSERT INTO OrderChanges
    SELECT t.orderNumber,
           coalesce(try_to_timestamp({_stamp('s')}, 'yyyyMMddHHmmss'), current_timestamp()),
           f.field, f.label, f.o, f.n, s.sourcePdfFilename, current_timestamp()
    FROM DeliveryOrders t
    JOIN _new_order s ON replace(t.orderNumber, ' ', '') = replace(s.orderNumber, ' ', '')
    LATERAL VIEW inline(array({_FIELD_STRUCTS})) f
    WHERE f.d AND {_NOT_OLDER}
"""

MERGE_SQL = f"""
    MERGE INTO DeliveryOrders AS t
    USING _new_order AS s
    ON replace(t.orderNumber, ' ', '') = replace(s.orderNumber, ' ', '')
    WHEN MATCHED AND {_DIFF} <> '' AND {_NOT_OLDER} THEN UPDATE SET
        {", ".join(f"t.{c} = s.{c}" for c in UPDATE_FIELDS)},
        t.orderStatus     = CASE WHEN s.cancelled THEN 'Cancelled' ELSE 'Modified' END,
        t.changedFields   = {_ACC_FIELDS},
        t.statusChangedAt = s.lastUpdatedAt
    WHEN NOT MATCHED THEN INSERT ({", ".join(["id"] + UPDATE_FIELDS)}, orderStatus, changedFields, statusChangedAt)
        VALUES ({", ".join("s." + c for c in ["id"] + UPDATE_FIELDS)},
                CASE WHEN s.cancelled THEN 'Cancelled' ELSE 'Active' END, NULL, s.lastUpdatedAt)
"""

if spark.catalog.tableExists("DeliveryOrders"):
    _have = set(spark.table("DeliveryOrders").columns)
    _add = [f"{c} {t}" for c, t in STATUS_COLUMNS.items() if c not in _have]
    if _add:
        spark.sql(f"ALTER TABLE DeliveryOrders ADD COLUMNS ({', '.join(_add)})")
        print(f"Added columns: {_add}")
    # dischargeCity is derived from buyerAddress: fill it for rows written before the column existed
    _missing = spark.sql("SELECT id, buyerAddress FROM DeliveryOrders WHERE dischargeCity IS NULL").collect()
    if _missing:
        spark.createDataFrame([(r.id, city_from_address(r.buyerAddress)) for r in _missing],
                              "id string, dischargeCity string").createOrReplaceTempView("_city_fill")
        spark.sql("""MERGE INTO DeliveryOrders AS t USING _city_fill AS s ON t.id = s.id
                     WHEN MATCHED AND t.dischargeCity IS NULL THEN UPDATE SET t.dischargeCity = s.dischargeCity""")
        print(f"dischargeCity filled for {len(_missing)} existing row(s)")

def post_delivery_order(order: dict) -> str | None:
    order_id = str(uuid.uuid4())

    try:
        row = [{
            **{c: order.get(c) for c in UPDATE_FIELDS},
            "id":            order_id,
            "lastUpdatedAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
        }]

        df_order = spark.createDataFrame(row, schema=DELIVERY_ORDER_SCHEMA)

        # Upsert on orderNumber (the per-line order key, e.g. "C 246761/1" —
        # distinct from mainOrderNumber, e.g. "C 246761", which one PDF may
        # carry several lines of). An updated/replacement PDF for the same
        # order line overwrites that line only — other lines on the same
        # order are untouched, since not all lines on a multi-line order
        # necessarily get cancelled/updated together.
        if spark.catalog.tableExists("DeliveryOrders"):
            df_order.createOrReplaceTempView("_new_order")
            try:
                spark.sql(LOG_SQL)
            except Exception as e:
                print(f"Change log not written for {order.get('orderNumber')}: {e}")
            spark.sql(MERGE_SQL)
        else:
            from pyspark.sql.functions import lit, when, col
            df_order \
                .withColumn("orderStatus", when(col("cancelled"), lit("Cancelled")).otherwise(lit("Active"))) \
                .withColumn("changedFields", lit(None).cast("string")) \
                .withColumn("statusChangedAt", col("lastUpdatedAt")) \
                .write.format("delta").option("mergeSchema", "true").save("Tables/DeliveryOrders")

        return order_id

    except Exception as e:
        print(f"Failed to insert {order.get('orderNumber')} from {order.get('sourcePdfFilename')}: {e}")
        return None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

os.makedirs(SUCCESS_FOLDER, exist_ok=True)
os.makedirs(FAILED_FOLDER, exist_ok=True)

pdf_files = sorted([
    f for f in os.listdir(PDF_FOLDER)
    if f.endswith(".pdf") and not f.endswith("x.pdf")
])

print(f"Found {len(pdf_files)} PDFs to process.\n")

results = {"success": 0, "failed": 0}

for filename in pdf_files:
    pdf_path = os.path.join(PDF_FOLDER, filename)

    # Extract — returns list of order line dicts
    orders = extract_delivery_orders(pdf_path)
    if not orders:
        print(f"Moving {filename} to Failed (no orders extracted)")
        shutil.move(pdf_path, os.path.join(FAILED_FOLDER, filename))
        results["failed"] += 1
        continue

    # Insert each order line
    all_ok = True
    for order in orders:
        order_id = post_delivery_order(order)
        if order_id:
            print(f"  ✓ {order.get('orderNumber')} — {order.get('dischargeDate', '')[:10]} — {order.get('buyerName', '')[:40]}")
            results["success"] += 1
        else:
            all_ok = False
            results["failed"] += 1

    # Move PDF based on overall success
    if all_ok:
        shutil.move(pdf_path, os.path.join(SUCCESS_FOLDER, filename))
    else:
        shutil.move(pdf_path, os.path.join(FAILED_FOLDER, filename))

print(f"\nDone! ✓ {results['success']} rows created/updated  ✗ {results['failed']} failed")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("delta").load("Tables/DeliveryOrders")
print(f"Total rows: {df.count()}")
display(df.select("orderNumber", "buyerName", "dischargeDate", "tonnage", "dischargeNumber", "cancelled", "orderStatus", "changedFields", "lastUpdatedAt").orderBy("dischargeDate"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
