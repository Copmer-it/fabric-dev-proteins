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
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_uploadWaybills — waybills OneLake → SharePoint
# 
# Uploads waybills from `Files/DeliveryNotes` to SharePoint via Microsoft Graph (app-only, service principal + client secret from Key Vault).
# 
# **What gets uploaded:** every row in `GeneratedDeliveryNotes` with status `OK` or `CANCELLED` where
# - it has never been uploaded (`sharepointUrl` is empty), **or**
# - it was regenerated / CANCELLED-stamped after the last upload (`generatedAt` > `uploadedAt`).
# 
# Each successful upload stores the file's `sharepointUrl` and `uploadedAt` on the row. A failed upload changes nothing, so it's retried next run.
# The notebook fails at the end if any upload failed, so the pipeline turns red.
# 
# **Carrier mail:** afterwards, for every loading week whose orders/waybills changed, it builds
# `Carrier mail W<ww> <yyyy>.eml` (the week's order table in the body, all its waybills attached,
# cancelled ones included) in the same SharePoint week folder, tracked in table `CarrierMails`.
# Opening the file in Outlook gives a new unsent mail; the report links to it per week.
# # Runs after `DeliveryOrders` in the pipeline. Safe to re-run at any time.

# PARAMETERS CELL ********************

# Parameters
SP_TENANT_ID  = "22294443-4ba1-4eeb-b353-736bc863cd69"
SP_CLIENT_ID  = "05a79bab-1962-41f5-9260-f985292484e5"     # sp-m365-prd-write-deliveryorders
SP_KV_URL     = "https://kv-executionagent.vault.azure.net/"
SP_KV_SECRET  = "sp-m365-prd-write-deliveryorders-secret"

SPO_HOST      = "copenhagenmerchants.sharepoint.com"
SPO_SITE_PATH = "/sites/AarhusProtein"
SPO_LIBRARY   = "Operations"                  # library URL name (display name: Operations_Aarhus Protein)
SPO_FOLDER    = "Execution - DeliveryOrders"  # waybills land in <folder>/<year>/<week>/

# Environment: a workspace named "[DEV] ..." or "[Test] ..." is not PROD. It writes to its own SharePoint folder
# ("<folder> DEV") and marks its mails ("DEV - "), so the same code runs in DEV and PROD without edits.
import re as _re, notebookutils as _nu
_m = _re.match(r"\[(DEV|TEST)\]", _nu.runtime.context.get("currentWorkspaceName", ""), _re.I)
ENV_LABEL = _m.group(1).upper() if _m else "PROD"
if ENV_LABEL != "PROD":
    SPO_FOLDER += f" {ENV_LABEL}"
SUBJECT_PREFIX = f"{ENV_LABEL} - " if ENV_LABEL != "PROD" else ""
print(f"Environment: {ENV_LABEL} -> SharePoint folder '{SPO_FOLDER}'")

TABLE_NAME    = "GeneratedDeliveryNotes"
MAX_UPLOADS   = 500                           # safety cap per run

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import urllib.parse, time, requests
from datetime import datetime, timezone
from azure.identity import ClientSecretCredential
import notebookutils

GRAPH = "https://graph.microsoft.com/v1.0"
_cred = ClientSecretCredential(SP_TENANT_ID, SP_CLIENT_ID,
                               notebookutils.credentials.getSecret(SP_KV_URL, SP_KV_SECRET))

def _graph(method, url, **kw):
    extra = kw.pop("headers", {})          # kept across retries
    for attempt in range(6):
        h = {"Authorization": f"Bearer {_cred.get_token('https://graph.microsoft.com/.default').token}", **extra}
        r = requests.request(method, url, headers=h, timeout=120, **kw)
        if r.status_code in (429, 503, 504):
            time.sleep(int(r.headers.get("Retry-After", 2 ** attempt))); continue
        return r
    return r

def _q(path):  # URL-encode a drive path, keep the slashes
    return urllib.parse.quote(path.strip("/"), safe="/")

# Resolve site -> the Operations library's drive id
_r = _graph("GET", f"{GRAPH}/sites/{SPO_HOST}:{SPO_SITE_PATH}")
_r.raise_for_status()
_site_id = _r.json()["id"]
_r = _graph("GET", f"{GRAPH}/sites/{_site_id}/drives", params={"$select": "id,name,webUrl"})
_r.raise_for_status()
_drive = next((d for d in _r.json()["value"]
               if urllib.parse.unquote(d["webUrl"]).rstrip("/").endswith(f"{SPO_SITE_PATH}/{SPO_LIBRARY}")), None)
if not _drive:
    raise RuntimeError(f"Library '{SPO_LIBRARY}' not found on {SPO_SITE_PATH}. "
                       f"Drives seen: {[d['webUrl'] for d in _r.json()['value']]}")
DRIVE = f"{GRAPH}/drives/{_drive['id']}"

_known_folders = set()
def ensure_folder(path: str):
    """Create every missing folder in 'a/b/c' under the library root."""
    parent = ""
    for seg in path.strip("/").split("/"):
        current = f"{parent}/{seg}" if parent else seg
        if current not in _known_folders:
            if _graph("GET", f"{DRIVE}/root:/{_q(current)}").status_code == 404:
                parent_url = f"{DRIVE}/root:/{_q(parent)}:/children" if parent else f"{DRIVE}/root/children"
                r = _graph("POST", parent_url, json={"name": seg, "folder": {},
                                                     "@microsoft.graph.conflictBehavior": "fail"})
                if r.status_code not in (201, 409):      # 409 = created meanwhile, fine
                    raise RuntimeError(f"Create folder '{current}' -> {r.status_code}: {r.text[:300]}")
            _known_folders.add(current)
        parent = current

def upload(local_path: str, sp_folder: str, filename: str, content_type: str = "application/pdf") -> str:
    """Upload (or overwrite) one file; returns its SharePoint webUrl."""
    ensure_folder(sp_folder)
    with open(local_path, "rb") as f:
        content = f.read()                  # bytes, so a throttling retry can resend them
    r = _graph("PUT", f"{DRIVE}/root:/{_q(sp_folder + '/' + filename)}:/content",
               data=content, headers={"Content-Type": content_type})
    if r.status_code not in (200, 201):
        raise RuntimeError(f"{r.status_code}: {r.text[:300]}")
    return r.json()["webUrl"]


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# Add the tracking columns the first time
_cols = spark.table(TABLE_NAME).columns
_missing = [c for c in ("sharepointUrl", "uploadedAt") if c not in _cols]
if _missing:
    spark.sql(f"ALTER TABLE {TABLE_NAME} ADD COLUMNS (sharepointUrl STRING, uploadedAt TIMESTAMP)"
              if len(_missing) == 2 else
              f"ALTER TABLE {TABLE_NAME} ADD COLUMNS ({_missing[0]} {'STRING' if _missing[0]=='sharepointUrl' else 'TIMESTAMP'})")
    print(f"Added column(s) {_missing} to {TABLE_NAME}")

pending = (spark.table(TABLE_NAME)
           .filter(col("status").isin(["OK", "CANCELLED"]))
           .filter(col("sharepointUrl").isNull() | col("uploadedAt").isNull()
                   | (col("generatedAt") > col("uploadedAt")))
           .select("orderNumber", "year", "weekNumber", "filename", "onelakePath", "sharepointUrl")
           .limit(MAX_UPLOADS)
           .collect())
print(f"Waybills to upload: {len(pending)}\n")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def sp_path_from_url(url):
    """Library-relative path of an uploaded file, e.g. 'Execution - DeliveryOrders/2026/W22/x.pdf'."""
    marker = f"{SPO_SITE_PATH}/{SPO_LIBRARY}/"
    u = urllib.parse.unquote(url or "")
    return u.split(marker, 1)[1] if marker in u else None

def remove_old_copy(old_path: str):
    """Delete a superseded waybill (it goes to the site's recycle bin) and its folder if now empty.
    Never fails the run: a leftover copy is only reported."""
    try:
        r = _graph("GET", f"{DRIVE}/root:/{_q(old_path)}")
        if r.status_code == 404:
            return
        d = _graph("DELETE", f"{DRIVE}/items/{r.json()['id']}")
        if d.status_code != 204:
            print(f"     ! could not remove old copy {old_path}: {d.status_code}"); return
        print(f"     ✂  removed old copy {old_path}")
        folder = old_path.rsplit("/", 1)[0]
        ch = _graph("GET", f"{DRIVE}/root:/{_q(folder)}:/children", params={"$top": "1"})
        if ch.status_code == 200 and not ch.json().get("value"):
            fid = _graph("GET", f"{DRIVE}/root:/{_q(folder)}").json()["id"]
            if _graph("DELETE", f"{DRIVE}/items/{fid}").status_code == 204:
                _known_folders.discard(folder)
                print(f"     ✂  removed empty folder {folder}")
    except Exception as e:
        print(f"     ! could not remove old copy {old_path}: {e}")

results, failures = [], []
for r in pending:
    local     = f"/lakehouse/default/{r['onelakePath']}"
    sp_folder = f"{SPO_FOLDER}/{r['year']}/{r['weekNumber']}"
    try:
        url = upload(local, sp_folder, r["filename"])
        _old = sp_path_from_url(r["sharepointUrl"])
        if _old and _old != f"{sp_folder}/{r['filename']}":   # waybill moved week / was renamed
            remove_old_copy(_old)
        results.append((r["orderNumber"], url, datetime.now(timezone.utc)))
        print(f"  ⇪  {sp_folder}/{r['filename']}")
    except Exception as e:
        failures.append((r["orderNumber"], str(e)[:300]))
        print(f"  ✗  {r['orderNumber']}: {e}")

if results:
    schema = StructType([StructField("orderNumber", StringType()),
                         StructField("sharepointUrl", StringType()),
                         StructField("uploadedAt", TimestampType())])
    spark.createDataFrame(results, schema).createOrReplaceTempView("_uploads")
    spark.sql(f"""
        MERGE INTO {TABLE_NAME} AS t
        USING _uploads AS s
        ON t.orderNumber = s.orderNumber
        WHEN MATCHED THEN UPDATE SET t.sharepointUrl = s.sharepointUrl, t.uploadedAt = s.uploadedAt
    """)

summary = {"pending": len(pending), "uploaded": len(results), "failed": len(failures)}
print("\n", summary)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -----------------------------------------------------------------------------
# Carrier mail — one ready-to-send mail per loading week
# -----------------------------------------------------------------------------
# For every loading week (ISO week of loadingDate, the same week as the waybill
# folders and the report), builds "Carrier mail W<ww> <yyyy>.eml":
#   * body: the week's orders as a table (the report's Delivery orders columns + waybill version)
#   * attachments: every waybill of the week, cancelled ones included
#   * no To / From, header X-Unsent: 1 -> Outlook opens it as a new unsent mail
# and saves it next to the waybills in SharePoint. Only weeks whose content changed
# since the last build are rebuilt (fingerprint in table CarrierMails); a week that
# no longer has any orders loses its mail file.
import hashlib, html, re
from email.message import EmailMessage
from email.policy import SMTP

MAIL_TABLE = "CarrierMails"

def _iso_dt(s):
    try: return datetime.fromisoformat((s or "").replace("Z", "+00:00")).replace(tzinfo=None) if s else None
    except Exception: return None

def _dmy(dt):
    return dt.strftime("%d-%m-%Y") if dt else ""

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

def _changed(o):
    """(date, changed fields) of the order's latest change; ("", "") if it never changed."""
    if not o["changedFields"]:
        return "", ""
    lc = last_changes().get(o["orderNumber"])
    if lc:
        return lc
    m = re.match(r"^dorder-(\d{4})(\d{2})(\d{2})\d{6}-", o["sourcePdfFilename"] or "")
    if m:
        return f"{m.group(3)}-{m.group(2)}-{m.group(1)}", ""
    return _dmy(_iso_dt(o["statusChangedAt"])), ""

notes = {r["orderNumber"]: r for r in spark.table(TABLE_NAME)
         .filter(col("status").isin(["OK", "CANCELLED"]))
         .select("orderNumber", "onelakePath", "filename", "version", "versionDate", "generatedAt").collect()}

weeks = {}
for o in spark.table("DeliveryOrders").select(
        "orderNumber", "dischargeCity", "loadingDate", "dischargeDate", "dischargeNumber", "orderStatus",
        "yourRef", "changedFields", "sourcePdfFilename", "statusChangedAt").collect():
    load_dt, dis_dt = _iso_dt(o["loadingDate"]), _iso_dt(o["dischargeDate"])
    wk_dt = load_dt if load_dt and load_dt.year > 1900 else dis_dt
    if not wk_dt:
        continue
    y, w, _ = wk_dt.isocalendar()
    n = notes.get(o["orderNumber"])
    _chg = _changed(o)
    weeks.setdefault((y, f"W{w:02d}"), []).append({
        "order": o["orderNumber"], "dest": o["dischargeCity"] or "", "load_dt": load_dt,
        "load": _dmy(load_dt), "dis": _dmy(dis_dt), "disno": o["dischargeNumber"] or "",
        "status": o["orderStatus"] or "", "ref": o["yourRef"] or "", "changed": _chg[0], "changed_what": _chg[1],
        "version": f"{n['version']} / {n['versionDate']}" if n and n["version"] else "",
        "gen": str(n["generatedAt"]) if n else "",
        "pdf": n["onelakePath"] if n else None, "pdfname": n["filename"] if n else None,
    })

def _week_hash(rows):
    return hashlib.sha1(repr([h for h, _ in COLS] + [(r["order"], r["dest"], r["load"], r["dis"], r["disno"], r["status"], r["ref"],
                                r["changed"], r["changed_what"], r["version"], r["pdf"], r["gen"]) for r in rows]).encode()).hexdigest()

COLS = [("Order #", "order"), ("Destination", "dest"), ("Loading Date", "load"), ("Discharge Date", "dis"),
        ("Discharge #", "disno"), ("Status", "status"), ("Contract #", "ref"), ("Changed", "changed"),
        ("Waybill version", "version")]

def _cell(r, k):
    """Table cell HTML; 'Changed' = date with the changed fields underneath in small grey."""
    if k == "changed" and r.get("changed_what"):
        return (f'{html.escape(r["changed"])}<br><span style="font-size:9.5pt;color:#595959">'
                f'{html.escape(r["changed_what"])}</span>')
    return html.escape(str(r[k]))

def build_eml(year, week, rows):
    td = "border:1px solid #bfbfbf;padding:4px 8px;font-family:Calibri,Arial,sans-serif;font-size:11pt;vertical-align:top"
    head = "".join(f'<th style="{td};background:#f2f2f2;text-align:left">{h}</th>' for h, _ in COLS)
    body_rows = "".join(
        "<tr>" + "".join(
            f'<td style="{td}{";color:#c00000" if r["status"] == "Cancelled" else ""}">{_cell(r, k)}</td>'
            for _, k in COLS) + "</tr>" for r in rows)
    n_pdf = sum(1 for r in rows if r["pdf"])
    html_body = (f'<p style="font-family:Calibri,Arial,sans-serif;font-size:11pt">Hello,</p>'
                 f'<p style="font-family:Calibri,Arial,sans-serif;font-size:11pt">Please find the delivery orders '
                 f'for week {week[1:]} {year} below. The {n_pdf} waybill(s) are attached; cancelled orders '
                 f'are included and marked as such.</p>'
                 f'<table style="border-collapse:collapse">{"<tr>" + head + "</tr>"}{body_rows}</table><p></p>')
    text_body = "\n".join(" | ".join((f"{r[k]} {r['changed_what']}".strip() if k == "changed" else str(r[k])) for _, k in COLS) for r in rows)

    msg = EmailMessage(policy=SMTP)
    msg["Subject"] = f"{SUBJECT_PREFIX}Delivery orders week {week[1:]} {year}"
    msg["X-Unsent"] = "1"
    msg.set_content(f"Delivery orders week {week[1:]} {year}\n\n{text_body}\n")
    msg.add_alternative(html_body, subtype="html")
    for r in rows:
        if r["pdf"]:
            with open(f"/lakehouse/default/{r['pdf']}", "rb") as f:
                msg.add_attachment(f.read(), maintype="application", subtype="pdf", filename=r["pdfname"])
    return msg.as_bytes(), n_pdf

if not spark.catalog.tableExists(MAIL_TABLE):
    spark.sql(f"""CREATE TABLE {MAIL_TABLE} (year INT, weekNumber STRING, filename STRING, contentHash STRING,
                  orders INT, waybills INT, sharepointUrl STRING, builtAt TIMESTAMP) USING DELTA""")
built = {(r["year"], r["weekNumber"]): r for r in spark.table(MAIL_TABLE).collect()}

# Lakehouse copy of each weekly mail: udf_CarrierMailDraft turns it into a draft in the shared mailbox.
import os
LH_MAIL_DIR = "/lakehouse/default/Files/CarrierMail"
def lh_mail_path(year, week):
    return f"{LH_MAIL_DIR}/{year}/{week}/Carrier mail {week} {year}.eml"

mail_rows, mail_removed, mail_failures = [], [], []
for (year, week), rows in sorted(weeks.items()):
    rows.sort(key=lambda r: (r["load_dt"] or datetime.max, r["order"]))
    h = _week_hash(rows)
    prev = built.get((year, week))
    if prev and prev["contentHash"] == h and prev["sharepointUrl"] and os.path.exists(lh_mail_path(year, week)):
        continue
    fname = f"Carrier mail {week} {year}.eml"
    local = f"/tmp/{fname}"
    try:
        data, n_pdf = build_eml(year, week, rows)
        with open(local, "wb") as f:
            f.write(data)
        os.makedirs(os.path.dirname(lh_mail_path(year, week)), exist_ok=True)
        with open(lh_mail_path(year, week), "wb") as f:
            f.write(data)
        url = upload(local, f"{SPO_FOLDER}/{year}/{week}", fname, "message/rfc822")
        mail_rows.append((year, week, fname, h, len(rows), n_pdf, url, datetime.now(timezone.utc)))
        print(f"  ✉  {SPO_FOLDER}/{year}/{week}/{fname}  ({len(rows)} orders, {n_pdf} waybills, {len(data)//1024} KB)")
    except Exception as e:
        mail_failures.append((f"{year} {week}", str(e)[:300]))
        print(f"  ✗  carrier mail {year} {week}: {e}")

# Weeks that no longer have orders: remove their mail
for (year, week), prev in built.items():
    if (year, week) not in weeks:
        _old = sp_path_from_url(prev["sharepointUrl"])
        if _old:
            remove_old_copy(_old)
        if os.path.exists(lh_mail_path(year, week)):
            os.remove(lh_mail_path(year, week))
        mail_removed.append((year, week))

if mail_rows:
    spark.createDataFrame(mail_rows, "year int, weekNumber string, filename string, contentHash string, "
                                     "orders int, waybills int, sharepointUrl string, builtAt timestamp") \
         .createOrReplaceTempView("_mails")
    spark.sql(f"""MERGE INTO {MAIL_TABLE} t USING _mails s ON t.year = s.year AND t.weekNumber = s.weekNumber
                  WHEN MATCHED THEN UPDATE SET *
                  WHEN NOT MATCHED THEN INSERT *""")
for year, week in mail_removed:
    spark.sql(f"DELETE FROM {MAIL_TABLE} WHERE year = {year} AND weekNumber = '{week}'")

summary.update({"carrier_mails_built": len(mail_rows), "carrier_mails_removed": len(mail_removed),
                "carrier_mails_failed": len(mail_failures)})
failures += [(f"carrier mail {w}", e) for w, e in mail_failures]
print("\n", summary)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
if failures:
    raise RuntimeError(f"{len(failures)} upload(s) failed — retried next run: " + json.dumps(failures)[:2000])
notebookutils.notebook.exit(json.dumps(summary))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
