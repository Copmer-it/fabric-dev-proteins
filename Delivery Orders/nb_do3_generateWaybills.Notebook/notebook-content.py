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

# =============================================================================
# Fabric Notebook: generate_delivery_notes
# =============================================================================
# Reads flagged orders from DeliveryOrders, generates a filled delivery-note
# PDF per order, writes to OneLake Files under a year/week folder structure,
# and updates the GeneratedDeliveryNotes Delta table with metadata.
#
# SETUP (one-time):
#   1. Upload master_template.pdf to:
#      Files/templates/master_template.pdf   (in this lakehouse)
#   2. pip install pypdf reportlab  (first cell below)
#
# PARAMETERS (passed from Power Automate or run manually):
#   order_numbers  -- comma-separated string of order numbers to generate
#                     e.g. "C240171/2,C240820/1"
#                     Pass "*" to generate all orders loading from Monday of
#                     the current week onwards (no end date), so early orders
#                     get a waybill right away and later changes update it.
#                     Pass "all" to generate every order in DeliveryOrders,
#                     whatever the discharge date (catch-up / backfill).
#                     "*" and "all" only act on orders that are new or changed
#                     since their last waybill; an explicit list always acts.
#                     Pass "rebuild" to rebuild every existing waybill from the
#                     template (e.g. after a layout change). Versions only go up
#                     when the order content really changed.
#
# VERSION BOX: every waybill carries a box right of the Truck Number line with "Version <n>",
#   the version date and "Last change: <fields of the latest change in OrderChanges>".
#   n starts at 1 and goes up by one whenever the order content (COMPARE_FIELDS,
#   the same fields that make an order "Modified" in DeliveryOrders) changes,
#   including a cancellation. The date is the mail date of the order PDF that
#   brought that version (dorder-<yyyyMMddHHmmss>- prefix).
# =============================================================================

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -----------------------------------------------------------------------------
# Cell 1 — Install dependencies
# -----------------------------------------------------------------------------
# %pip install pypdf reportlab --quiet


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

# -----------------------------------------------------------------------------
# Cell 2 — Parameters
# (Fabric parameter cell — Power Automate injects order_numbers here)
# -----------------------------------------------------------------------------
order_numbers = "*"   # "*" = loading date from this Monday onwards, "all" = every order, "rebuild" = every existing waybill, or "C240171/2,C240820/1"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -----------------------------------------------------------------------------
# Cell 3 — Imports and field layout
# (field_layout.py inlined so the notebook is self-contained)
# -----------------------------------------------------------------------------
import os
import io
import re
from datetime import datetime, timezone
from pyspark.sql import Row
from pyspark.sql.functions import col
from pypdf import PdfReader, PdfWriter
from reportlab.pdfgen import canvas
from reportlab.lib.colors import CMYKColor
from reportlab.pdfbase.pdfmetrics import stringWidth

PAGE_W = 1167.06
PAGE_H = 1650.35
BLACK  = CMYKColor(0, 0, 0, 1)
FONT        = "Times-Roman"
FONT_BOLD   = "Times-Bold"
FONT_SIZE       = 15
FONT_SIZE_SMALL = 13
UNDERLINE_GAP   = 5

# Shared left start-point for every field below. Discharge Address is the one
# genuine exception, kept wider/further left since it needs the room for long
# addresses; everything else — including Discharge Date, which the template's
# own line inconsistently offset — is unified to this point for visual
# consistency across the whole form.
FIELD_X0 = 440

SINGLE_LINE_FIELDS = {
    "order_number":           (FIELD_X0, 790, 247.9),
    "loading_date_batch":     (FIELD_X0, 790, 300.3),
    "item_number":            (FIELD_X0, 790, 352.5),
    "loading_number_field":   (FIELD_X0, 790, 404.7),
    "discharge_number_field": (FIELD_X0, 790, 457.0),
    "discharge_address":      (385, 950, 509.7),
    "discharge_date":         (FIELD_X0, 790, 561.9),
    "feed_material_words":    (FIELD_X0, 585, 753.5),
    "material_legal_name":    (FIELD_X0, 565, 840.6),
    "idtf_code":              (FIELD_X0, 495, 875.4),
}

# Fields whose *value* (not label — labels are pre-printed on the template) is bold.
BOLD_SINGLE_LINE_FIELDS = {"order_number", "discharge_address"}

# Order Number through Discharge Address have their text centered on the line.
# Discharge Date, like points 1-6 (feed material, material legal name, idtf
# code, plus the manufacturer/buyer multi-line fields below), is left-aligned
# so it starts at the same point as the rest instead of floating mid-line.
CENTERED_SINGLE_LINE_FIELDS = {
    "order_number", "loading_date_batch", "item_number",
    "loading_number_field", "discharge_number_field",
    "discharge_address", "discharge_date",
}

MULTI_LINE_FIELDS = {
    "manufacturer": {
        "lines": [(FIELD_X0, 570, 614.2), (FIELD_X0, 548, 631.6), (FIELD_X0, 608, 649.0)],
    },
    "buyer": {
        "lines": [(FIELD_X0, 600, 683.8), (FIELD_X0, 522, 701.3), (FIELD_X0, 572, 718.7)],
    },
}

# Version box (right of the Truck Number line) and template line fixes: see Cell 4.

# Must match COMPARE_FIELDS in cl_readPDFOrders: a change in any of these is a new version.
VERSION_FIELDS = ["contract", "yourRef", "itemDescription", "materialLegalName", "idtfCode",
                  "dischargeDate", "tonnage", "dischargeNumber", "buyerName", "buyerAddress",
                  "buyerCefetraName", "buyerCefetraAddress", "feedMaterialType", "cancelled",
                  "remark", "dischargeTime"]

def content_hash(row: dict) -> str:
    import hashlib, json
    return hashlib.sha1(json.dumps([str(row.get(c)) for c in VERSION_FIELDS]).encode()).hexdigest()

def mail_date(row: dict) -> str:
    """dd-mm-yyyy of the mail that brought the order's current content."""
    m = re.match(r"^dorder-(\d{4})(\d{2})(\d{2})\d{6}-", row.get("sourcePdfFilename") or "")
    if m:
        return f"{m.group(3)}-{m.group(2)}-{m.group(1)}"
    s = (row.get("statusChangedAt") or row.get("lastUpdatedAt") or "")[:10]
    if re.match(r"^\d{4}-\d{2}-\d{2}$", s):
        return f"{s[8:10]}-{s[5:7]}-{s[0:4]}"
    return datetime.now().strftime("%d-%m-%Y")

def next_version(row: dict):
    """(version, versionDate, contentHash) for the waybill about to be written."""
    h = content_hash(row)
    prev_v, prev_h, prev_d = row.get("_lastVersion"), row.get("_lastHash"), row.get("_lastVersionDate")
    if prev_v is None:
        # First versioned waybill. One that already existed before versioning was
        # introduced gets 2 if the order has since been modified or cancelled.
        existed = bool(row.get("_lastOnelakePath"))
        v = 2 if existed and (row.get("orderStatus") or "Active") != "Active" else 1
        return v, mail_date(row), h
    if prev_h != h:
        return int(prev_v) + 1, mail_date(row), h
    return int(prev_v), prev_d or mail_date(row), h

TEMPLATE_PATH = "/lakehouse/default/Files/templates/master_template.pdf"
OUTPUT_ROOT   = "/lakehouse/default/Files/DeliveryNotes"
TABLE_NAME    = "GeneratedDeliveryNotes"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -----------------------------------------------------------------------------
# Cell 4 — PDF fill function
# -----------------------------------------------------------------------------
def draw_field(c, x0, bottom, text, size=FONT_SIZE, bold=False):
    if not text:
        return
    c.setFont(FONT_BOLD if bold else FONT, size)
    c.setFillColor(BLACK)
    c.drawString(x0, PAGE_H - bottom, text)


def draw_field_centered(c, x0, x1, bottom, text, size=FONT_SIZE, bold=False):
    """Like draw_field, but centers the text within the (x0, x1) line instead of
    left-aligning it at x0."""
    if not text:
        return
    c.setFont(FONT_BOLD if bold else FONT, size)
    c.setFillColor(BLACK)
    c.drawCentredString((x0 + x1) / 2.0, PAGE_H - bottom, text)


# --- Template line fixes (drawn over the unchanged master_template.pdf) ---------------------
# Truck Number, Loading Date/Batch, Discharge Date and net-weight lines get the Order Number line's
# length (x 440-790) as hairlines; their text is centred on it, "Kilo" stays right-aligned.
LINE_X0, LINE_X1 = 440, 790
LINE_FIXES = [  # ((wipe x0, x1, top, bottom) of the old line, y of the new line) - top-down coordinates
    ((436, 842, 192.0, 197.0), 193.7),   # Truck Number
    ((436, 842, 299.8, 307.0), 304.8),   # Loading Date/Batch number
    ((436, 745, 564.5, 569.0), 566.4),   # Discharge Date
    ((436, 697, 786.8, 791.0), 788.4),   # The net weight in kilogram
]
SLASH = {"old": (646, 663, 154.0, 192.3), "baseline": 1466.33, "size": 36}      # pre-printed "/" on the truck line
KILO  = {"old": (662, 692, 772.0, 789.5), "baseline": 865.06, "size": 14.12, "gap": 2.26}

def draw_line_fixes(cv):
    white = CMYKColor(0, 0, 0, 0)
    def wipe(x0, x1, top, bottom):
        cv.setFillColor(white)
        cv.rect(x0, PAGE_H - bottom, x1 - x0, bottom - top, stroke=0, fill=1)
    # wipe everything old first, then draw: a later wipe must not cut into a new line
    wipe(*SLASH["old"]); wipe(*KILO["old"])
    for box, _ in LINE_FIXES:
        wipe(*box)
    cv.setStrokeColor(BLACK); cv.setLineWidth(0)          # hairline, like the template's other lines
    for _, y in LINE_FIXES:
        cv.line(LINE_X0, PAGE_H - y, LINE_X1, PAGE_H - y)
    cv.setFillColor(BLACK)
    cv.setFont(FONT_BOLD, SLASH["size"]); cv.drawCentredString((LINE_X0 + LINE_X1) / 2, SLASH["baseline"], "/")
    cv.setFont(FONT_BOLD, KILO["size"]);  cv.drawRightString(LINE_X1 - KILO["gap"], KILO["baseline"], "Kilo")

# --- Version box: right of the Truck Number line -------------------------------------------
BOX_X0, BOX_X1, BOX_TOP, BOX_PAD = 858, 1132, 146, 9
BOX_S1, BOX_S2, BOX_S3 = 16, 15, 13          # version / date / last change (field values use 15)

def draw_version_box(cv, version, version_date, last_change):
    from reportlab.lib.utils import simpleSplit
    w = BOX_X1 - BOX_X0 - 2 * BOX_PAD
    label = "Last change: "
    lw = stringWidth(label, FONT_BOLD, BOX_S3)
    words, first = (last_change or "").split(" "), ""
    # the first line shares the row with the bold label; the rest wraps at full width
    while words and stringWidth((first + " " + words[0]).strip(), FONT, BOX_S3) <= w - lw:
        first = (first + " " + words.pop(0)).strip()
    rest = simpleSplit(" ".join(words), FONT, BOX_S3, w) if words else []
    h = BOX_PAD + BOX_S1 + 4 + BOX_S2 + 4 + (BOX_S3 + 2) * (1 + len(rest)) + BOX_PAD - 2
    cv.setStrokeColor(CMYKColor(0, 0, 0, 0.6)); cv.setLineWidth(1)
    cv.rect(BOX_X0, PAGE_H - BOX_TOP - h, BOX_X1 - BOX_X0, h, stroke=1, fill=0)
    cv.setFillColor(BLACK)
    y = PAGE_H - BOX_TOP - BOX_PAD - BOX_S1 + 3
    cv.setFont(FONT_BOLD, BOX_S1); cv.drawString(BOX_X0 + BOX_PAD, y, f"Version {version}")
    y -= BOX_S2 + 4
    cv.setFont(FONT, BOX_S2); cv.drawString(BOX_X0 + BOX_PAD, y, version_date or "")
    y -= BOX_S3 + 6
    cv.setFont(FONT_BOLD, BOX_S3); cv.drawString(BOX_X0 + BOX_PAD, y, label.strip())
    cv.setFont(FONT, BOX_S3); cv.drawString(BOX_X0 + BOX_PAD + lw, y, first)
    for ln in rest:
        y -= BOX_S3 + 2
        cv.drawString(BOX_X0 + BOX_PAD, y, ln)

# --- "Last change": the fields of the order's latest change in OrderChanges -------------------
# Same names as the report's Change log; most important first; a discharge-date change that moves
# the loading week (loading day = previous weekday, holidays ignored) says so.
LAST_CHANGE_PRIORITY = ["cancelled", "dischargeDate", "dischargeTime", "tonnage", "dischargeNumber", "buyerName",
                        "buyerAddress", "itemDescription", "materialLegalName", "idtfCode", "feedMaterialType",
                        "yourRef", "contract", "remark", "buyerCefetraName", "buyerCefetraAddress"]
_LAST_CHANGES = None

def _dmy_date(s):
    try:
        return datetime.strptime((s or "").strip(), "%d-%m-%Y")
    except Exception:
        return None

def _week_moved(field, old, new):
    from datetime import timedelta
    o, n = _dmy_date(old), _dmy_date(new)
    if field != "dischargeDate" or not o or not n:
        return False
    load = lambda d: d - timedelta(days={0: 3, 6: 2}.get(d.weekday(), 1))
    return load(o).isocalendar()[:2] != load(n).isocalendar()[:2]

def last_changes():
    """{orderNumber: (dd-mm-yyyy, "Field, Field, ...")} for every order with a logged change."""
    global _LAST_CHANGES
    if _LAST_CHANGES is None:
        _LAST_CHANGES, by_order = {}, {}
        if spark.catalog.tableExists("OrderChanges"):
            for r in spark.table("OrderChanges").select("orderNumber", "changedAt", "field", "fieldLabel",
                                                        "oldValue", "newValue").collect():
                if r["changedAt"] is not None:
                    by_order.setdefault(r["orderNumber"], []).append(r)
        for order, rows in by_order.items():
            last = max(r["changedAt"] for r in rows)
            latest = {r["field"]: r for r in rows if r["changedAt"] == last}.values()
            latest = sorted(latest, key=lambda r: LAST_CHANGE_PRIORITY.index(r["field"]) if r["field"] in LAST_CHANGE_PRIORITY else 99)
            labels = [(r["fieldLabel"] or r["field"]) + (" (loading week moved)" if _week_moved(r["field"], r["oldValue"], r["newValue"]) else "")
                      for r in latest]
            _LAST_CHANGES[order] = (last.strftime("%d-%m-%Y"), ", ".join(labels))
    return _LAST_CHANGES


def fill_delivery_note(order: dict, output_path: str, version=None, version_date: str = "", last_change: str = ""):
    buf = io.BytesIO()
    cv = canvas.Canvas(buf, pagesize=(PAGE_W, PAGE_H))

    draw_line_fixes(cv)
    if version is not None:
        draw_version_box(cv, version, version_date, last_change)

    for name, (x0, x1, bottom) in SINGLE_LINE_FIELDS.items():
        text = order.get(name, "") or ""
        bold = name in BOLD_SINGLE_LINE_FIELDS
        if name in CENTERED_SINGLE_LINE_FIELDS:
            draw_field_centered(cv, x0, x1, bottom, text, bold=bold)
        else:
            draw_field(cv, x0, bottom, text, bold=bold)

    for name, field in MULTI_LINE_FIELDS.items():
        values = order.get(name, [])
        for i, ((x0, x1, bottom), text) in enumerate(zip(field["lines"], values)):
            size = FONT_SIZE if i == 0 else FONT_SIZE_SMALL
            draw_field(cv, x0, bottom, text or "", size=size)
 
    cv.save()
    buf.seek(0)
    overlay = PdfReader(buf).pages[0]
 
    # pypdf 7+: pages must belong to the writer before they're modified,
    # so copy the template's first page into the writer first, then merge onto it.
    writer = PdfWriter()
    writer.append(TEMPLATE_PATH, pages=[0])
    writer.pages[0].merge_page(overlay)
 
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "wb") as f:
        writer.write(f)


def stamp_cancelled(pdf_path: str):
    """Overlay a red diagonal 'CANCELLED' watermark onto every page of an
    already-generated waybill PDF, in place. Used when an order that already
    has a waybill transitions to cancelled — rather than deleting/replacing
    the file, the existing document is marked up so there's still a record
    of what was originally issued."""
    buf = io.BytesIO()
    cv = canvas.Canvas(buf, pagesize=(PAGE_W, PAGE_H))
    cv.saveState()
    cv.translate(PAGE_W / 2, PAGE_H / 2)
    cv.rotate(45)
    cv.setFont(FONT_BOLD, 90)
    cv.setFillColorRGB(0.8, 0, 0)
    cv.setFillAlpha(0.35)

    # Spread the letters out so the stamped word renders ~50% wider than its
    # natural tight width, by adding extra space after each character.
    watermark_text = "CANCELLED"
    base_width = stringWidth(watermark_text, FONT_BOLD, 90)
    char_space = (base_width * 0.5) / (len(watermark_text) - 1)
    cv.drawCentredString(0, 0, watermark_text, charSpace=char_space)
    cv.restoreState()
    cv.save()
    buf.seek(0)
    overlay = PdfReader(buf).pages[0]

    # pypdf 7+: clone the document into the writer, then stamp the writer's pages.
    # Read into memory first, because the same file is overwritten below.
    with open(pdf_path, "rb") as f:
        writer = PdfWriter(clone_from=io.BytesIO(f.read()))
    for page in writer.pages:
        page.merge_page(overlay)

    with open(pdf_path, "wb") as f:
        writer.write(f)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -----------------------------------------------------------------------------
# Cell 5 — Load orders from Delta table
# -----------------------------------------------------------------------------
df_all = spark.table("DeliveryOrders")

from pyspark.sql.functions import to_timestamp

_mode = order_numbers.strip()
_auto = _mode == "*" or _mode.lower() == "all"     # history-aware runs
_rebuild = _mode.lower() == "rebuild"

# Version columns on the metadata table (added once; nb_uploadWaybills ignores them).
VERSION_COLUMNS = {"version": "INT", "versionDate": "STRING", "contentHash": "STRING"}
if spark.catalog.tableExists(TABLE_NAME):
    _have = set(spark.table(TABLE_NAME).columns)
    _add = [f"{c} {t}" for c, t in VERSION_COLUMNS.items() if c not in _have]
    if _add:
        spark.sql(f"ALTER TABLE {TABLE_NAME} ADD COLUMNS ({', '.join(_add)})")
        print(f"Added columns to {TABLE_NAME}: {_add}")

if _rebuild:
    print("REBUILD every existing waybill from the template")
    df_candidates = df_all
elif _mode.lower() == "all":
    # Every order, whatever its discharge date (catch-up / backfill).
    print("Run for ALL orders (any discharge date)")
    df_candidates = df_all
elif _mode == "*":
    # Automatic runs: every order loading from Monday of the current week onwards
    # (no end date). Early orders get a waybill right away; later changes update it
    # (only new/changed orders are acted on, see below). Monday rather than today,
    # so corrections to orders that already loaded earlier this week are still caught.
    # 2026-12-14: was next week only (WEEK_OFFSET = 1, Monday-to-Monday).
    from datetime import timedelta
    _today = datetime.now().date()
    _window_start = _today - timedelta(days=_today.weekday())
    print(f"Automatic run: loading dates from {_window_start} onwards")
    parsed = df_all.withColumn("_dt", to_timestamp(col("loadingDate")))
    df_candidates = parsed.filter(col("_dt") >= str(_window_start))
else:
    # An explicit order list always (re)generates/re-stamps exactly what was
    # asked for, regardless of history — this is how testing/reruns of a
    # specific order are done.
    order_list = [o.strip() for o in order_numbers.split(",")]
    df_candidates = df_all.filter(col("orderNumber").isin(order_list))

df_candidates = df_candidates.withColumn("_lastUpdated", to_timestamp(col("lastUpdatedAt")))

# Look up each order's latest real outcome — a successful generation ("OK")
# or a cancellation stamp ("CANCELLED"). ERROR attempts are excluded so
# they always get retried rather than treated as "already handled".
if spark.catalog.tableExists("GeneratedDeliveryNotes"):
    from pyspark.sql import Window
    from pyspark.sql.functions import row_number, desc

    latest_outcome_window = Window.partitionBy("orderNumber").orderBy(desc("generatedAt"))
    latest_outcome = spark.table("GeneratedDeliveryNotes") \
        .filter(col("status").isin(["OK", "CANCELLED"])) \
        .withColumn("_rn", row_number().over(latest_outcome_window)) \
        .filter(col("_rn") == 1) \
        .select(
            col("orderNumber").alias("_o"),
            col("generatedAt").alias("_lastGeneratedAt"),
            col("onelakePath").alias("_lastOnelakePath"),
            col("status").alias("_lastStatus"),
            col("version").alias("_lastVersion"),
            col("versionDate").alias("_lastVersionDate"),
            col("contentHash").alias("_lastHash"),
        )

    df_candidates = df_candidates \
        .join(latest_outcome, col("orderNumber") == col("_o"), "left") \
        .drop("_o")
else:
    from pyspark.sql.functions import lit
    df_candidates = df_candidates \
        .withColumn("_lastGeneratedAt", lit(None).cast("timestamp")) \
        .withColumn("_lastOnelakePath", lit(None).cast("string")) \
        .withColumn("_lastStatus", lit(None).cast("string")) \
        .withColumn("_lastVersion", lit(None).cast("int")) \
        .withColumn("_lastVersionDate", lit(None).cast("string")) \
        .withColumn("_lastHash", lit(None).cast("string"))

# Automatic ("*" / "all") runs only act on an order if it's new, or its data has
# changed since the last successful outcome (generation or stamp). An
# explicit order list always acts, regardless of history.
if _rebuild:
    df_relevant = df_candidates.filter(col("_lastOnelakePath").isNotNull())
elif _auto:
    df_relevant = df_candidates.filter(
        col("_lastGeneratedAt").isNull() | (col("_lastGeneratedAt") < col("_lastUpdated"))
    )
else:
    df_relevant = df_candidates

df_to_generate = df_relevant.filter((col("cancelled").isNull()) | (col("cancelled") == False))

# Cancelled orders only get stamped if a waybill already exists for them —
# not all lines on a multi-line order are necessarily cancelled together,
# so this is checked per orderNumber, not per PDF/mainOrderNumber.
df_to_stamp = df_relevant.filter((col("cancelled") == True) & col("_lastOnelakePath").isNotNull())

never_generated_cancelled = df_relevant.filter(
    (col("cancelled") == True) & col("_lastOnelakePath").isNull()
).count()
if never_generated_cancelled:
    print(f"Skipping {never_generated_cancelled} cancelled order line(s) that never had a waybill.")

rows = df_to_generate.collect()
stamp_rows = df_to_stamp.collect()
print(f"Orders to generate: {len(rows)}")
print(f"Orders to stamp as cancelled: {len(stamp_rows)}")



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -----------------------------------------------------------------------------
# Cell 6 — Product name translation (materialLegalName / batch number / item
# number overrides, keyed by the raw product name in DeliveryOrders.itemDescription)
#
# productTranslation is a standalone table maintained directly in the
# lakehouse (not created/seeded by this notebook), so new products can be
# added there at any time without a code change here.
# -----------------------------------------------------------------------------
PRODUCT_TRANSLATION_TABLE = "productTranslation"

if spark.catalog.tableExists(PRODUCT_TRANSLATION_TABLE):
    product_translation = {
        r["productName"]: {
            "translatedName": r["translatedName"],
            "batchNumber":    r["batchNumber"],
            "itemNumber":     r["itemNumber"],
        }
        for r in spark.table(PRODUCT_TRANSLATION_TABLE).collect()
    }
else:
    print(f"  ⚠  '{PRODUCT_TRANSLATION_TABLE}' table not found — no product translations will be applied.")
    product_translation = {}


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -----------------------------------------------------------------------------
# Cell 7 — Generate PDFs and write to OneLake Files
# -----------------------------------------------------------------------------

def safe_filename(order_number, city):
    """Build a filesystem-safe filename from order number and city."""
    safe = re.sub(r"[^a-zA-Z0-9_-]", "_", f"{order_number}_{city}")
    return f"{safe}.pdf"


def extract_city(buyer_address: str) -> str:
    """Pull the city out of a 'street, postcode city, country' style address (Dutch postcode format)."""
    m = re.search(r"\b\d{4}\s?[A-Z]{2}\s+([A-Za-z’'\-\s]+?)(?:,|$)", buyer_address or "")
    return m.group(1).strip() if m else ""


metadata_rows = []

# loadingDate / dischargeDate are ISO strings e.g. "2026-02-24T00:00:00.000Z"
def parse_date(s):
    try: return datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=None) if s else None
    except Exception: return None
 
def build_waybill(row: dict, cancelled: bool):
    """Fill a waybill from the template (with its version stamp) and, for a cancelled
    order, stamp it CANCELLED. Returns the GeneratedDeliveryNotes row."""
    discharge_dt = parse_date(row["dischargeDate"])
    loading_dt   = parse_date(row["loadingDate"])

    if not discharge_dt:
        print(f"  ✗  {row['orderNumber']}  — missing/unparseable dischargeDate, skipping")
        return None

    # Folder week follows the LOADING date (as the report does); ISO year + ISO week,
    # so e.g. a load on 1 Jan 2027 lands in 2026/W53, not 2027/W53.
    _week_dt = loading_dt if loading_dt and loading_dt.year > 1900 else discharge_dt
    _iso_year, _iso_week, _ = _week_dt.isocalendar()
    year_str = str(_iso_year)
    week_str = f"W{_iso_week:02d}"

    # City: prefer the city parsed from the buyer's address (postcode + city); some buyers use a
    # "<name> - Locatie <city>" naming convention instead, which takes priority when present.
    # Only fall back to the last word of the buyer name (which is often a legal suffix like
    # "B.V." rather than a city) if neither of those yields anything.
    buyer_name = row.get("buyerName") or ""
    buyer_addr = row.get("buyerAddress") or ""
    if " - Locatie " in buyer_name:
        city = buyer_name.split(" - Locatie ")[-1].strip()
    else:
        city = extract_city(buyer_addr)
        if not city:
            city = buyer_name.split()[-1].strip() if buyer_name else "Unknown"

    # Discharge address = buyer name + buyer address (mirrors the original PDF layout)
    discharge_address = f"{buyer_name}, {buyer_addr}".strip(", ")

    filename     = safe_filename(row["orderNumber"], city)
    output_path  = f"{OUTPUT_ROOT}/{year_str}/{week_str}/{filename}"
    onelake_path = f"Files/DeliveryNotes/{year_str}/{week_str}/{filename}"

    # Look up the raw product name (itemDescription) in productTranslation for
    # the legal name to print, plus the batch/item numbers that go with it.
    translation = product_translation.get(row.get("itemDescription") or "", {})

    loading_date_batch = (loading_dt.strftime("%d  -  %m  -  %Y") if loading_dt else "")
    batch_number = translation.get("batchNumber")
    if batch_number:
        loading_date_batch = f"{loading_date_batch}  /  {batch_number}" if loading_date_batch else batch_number

    order_dict = {
        "order_number":           f"{row['orderNumber']}  -  {city}",
        "loading_date_batch":     loading_date_batch,
        "item_number":            translation.get("itemNumber") or "",
        "loading_number_field":   row.get("yourRef") or "",
        "discharge_number_field": row.get("dischargeNumber") or "",
        "discharge_address":      discharge_address,
        "discharge_date":         discharge_dt.strftime("%d  -  %m  -  %Y"),
        "feed_material_words":    row.get("feedMaterialType") or "FEED MATERIALS",
        "material_legal_name":    translation.get("translatedName") or row.get("materialLegalName") or "",
        "idtf_code":              str(row.get("idtfCode") or ""),
        "manufacturer": [
            row.get("manufacturerName") or "Aarhus Protein A/S",
            *(row.get("manufacturerAddress") or "Sydhavnsgade 1, 8000 Aarhus C, Denmark").split(", ", 1),
        ],
        "buyer": [
            row.get("buyerCefetraName") or "Cefetra Feed Service B.V.",
            *(row.get("buyerCefetraAddress") or "Postbus 113 , 3000 AC Rotterdam").split(", ", 1),
        ],
    }

    version, version_date, chash = next_version(row)
    version_text = f"Version {version} / {version_date}"

    try:
        _lc = last_changes().get(row["orderNumber"])
        fill_delivery_note(order_dict, output_path, version, version_date, _lc[1] if _lc else "none (original order)")
        if cancelled:
            stamp_cancelled(output_path)
        size_kb = round(os.path.getsize(output_path) / 1024, 1)
        status  = "CANCELLED" if cancelled else "OK"
        print(f"  {'⊘' if cancelled else '✓'}  {onelake_path}  {version_text}{'  CANCELLED' if cancelled else ''}  ({size_kb} KB)")
        # Moved (other loading week / other city in the name): remove the old lakehouse copy.
        # nb_uploadWaybills removes the old SharePoint copy after uploading the new one.
        _old = row.get("_lastOnelakePath")
        if _old and _old != onelake_path and os.path.exists(f"/lakehouse/default/{_old}"):
            os.remove(f"/lakehouse/default/{_old}")
            print(f"     ✂  removed old copy {_old}")
    except Exception as e:
        size_kb = 0.0
        status  = f"ERROR: {e}"
        print(f"  ✗  {row['orderNumber']}  {status}")

    return Row(
        orderNumber   = row["orderNumber"],
        year          = int(year_str),
        weekNumber    = week_str,
        filename      = filename,
        onelakePath   = onelake_path,
        generatedAt   = datetime.now(timezone.utc),
        sizeKb        = size_kb,
        status        = status,
        version       = int(version),
        versionDate   = version_date,
        contentHash   = chash,
    )


for row in rows:
    meta = build_waybill(row.asDict(), cancelled=False)
    if meta is not None:
        metadata_rows.append(meta)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -----------------------------------------------------------------------------
# Cell 7b — Cancelled orders that already had a waybill: rebuild the waybill with
# its new version stamp, then stamp it CANCELLED (rebuilt rather than stamped on
# top, so the old version text doesn't stay underneath).
# -----------------------------------------------------------------------------
for row in stamp_rows:
    meta = build_waybill(row.asDict(), cancelled=True)
    if meta is not None:
        metadata_rows.append(meta)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -----------------------------------------------------------------------------
# Cell 8 — Update GeneratedDeliveryNotes metadata table
# (merge so re-runs overwrite existing rows for same orderNumber)
# -----------------------------------------------------------------------------
# Never write ERROR rows: a failed re-run must not overwrite a previous OK/CANCELLED row
# (Cell 5 relies on that row to know a PDF exists). Errors are already printed in Cell 7.
_errors = [r for r in metadata_rows if str(r.status).startswith("ERROR")]
metadata_rows = [r for r in metadata_rows if not str(r.status).startswith("ERROR")]
if _errors:
    print(f"Skipped writing {len(_errors)} ERROR row(s) to '{TABLE_NAME}' (see output from Cell 7).")

# Only this notebook's own columns are written. Other columns on the table
# (sharepointUrl / uploadedAt, maintained by nb_uploadWaybills) are left untouched;
# a newer generatedAt tells nb_uploadWaybills the file must be uploaded again.
OWN_COLS = ["orderNumber", "year", "weekNumber", "filename", "onelakePath", "generatedAt", "sizeKb", "status",
            "version", "versionDate", "contentHash"]

if not metadata_rows:
    print(f"\nNo orders were processed — '{TABLE_NAME}' left unchanged.")
else:
    df_meta = spark.createDataFrame(metadata_rows).select(*OWN_COLS) \
        .withColumn("version", col("version").cast("int"))
    df_meta.createOrReplaceTempView("_new_meta")

    if spark.catalog.tableExists(TABLE_NAME):
        set_clause  = ", ".join(f"target.{c} = source.{c}" for c in OWN_COLS)
        insert_cols = ", ".join(OWN_COLS)
        insert_vals = ", ".join(f"source.{c}" for c in OWN_COLS)
        spark.sql(f"""
            MERGE INTO {TABLE_NAME} AS target
            USING _new_meta          AS source
            ON target.orderNumber = source.orderNumber
            WHEN MATCHED THEN UPDATE SET {set_clause}
            WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """)
    else:
        df_meta.write.format("delta").saveAsTable(TABLE_NAME)

    print(f"\nMetadata table '{TABLE_NAME}' updated — {len(metadata_rows)} rows.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
