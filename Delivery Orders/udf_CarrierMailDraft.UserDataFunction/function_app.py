"""udf_CarrierMailDraft - called by the "Mail" button in the DeliveryOrders report.

create_draft(weekLabel) takes the weekly carrier mail that nb_uploadWaybills keeps in the lakehouse
(Files/CarrierMail/<year>/<Www>/Carrier mail <Www> <year>.eml) and creates it as a DRAFT in the shared
mailbox, so it is sent from that mailbox by a person (the service principal can't send).

  * An earlier draft for the same week that nobody has touched is replaced.
  * An earlier draft that someone has edited is left alone; the new one is created next to it.
  * Every attempt (also failures) is written to sqldb_DeliveryOrders.dbo.CarrierMailDrafts. The table reaches
    the report via the semantic model (DirectQuery on the SQL database); statusText is shown next to the button.

Mail identity: one service principal, the settings below (switch here when the dedicated SP arrives).
"""
import base64
import email
import logging
import re
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import fabric.functions as fn
import requests

udf = fn.UserDataFunctions()

# --- service principal used for the mailbox (Graph app-only) ---
TENANT_ID = "22294443-4ba1-4eeb-b353-736bc863cd69"
CLIENT_ID = "05a79bab-1962-41f5-9260-f985292484e5"     # sp-m365-prd-write-deliveryorders
KV_URL = "https://kv-executionagent.vault.azure.net/"
KV_SECRET = "sp-m365-prd-write-deliveryorders-secret"

MAILBOX = "copenhagen.execution@copmer.com"
MAILBOX_SHORT = "copenhagen.execution"
GRAPH = "https://graph.microsoft.com/v1.0"
LOCAL_TZ = ZoneInfo("Europe/Copenhagen")
EDIT_GRACE = timedelta(seconds=90)   # a draft modified later than this after creation counts as edited

STATUS_DDL = """
IF OBJECT_ID('dbo.CarrierMailDrafts') IS NULL
CREATE TABLE dbo.CarrierMailDrafts (
    id            INT IDENTITY(1,1) PRIMARY KEY,
    year          INT            NOT NULL,
    weekNumber    NVARCHAR(8)    NOT NULL,
    requestedAt   DATETIME2(0)   NOT NULL,   -- Danish local time
    requestedBy   NVARCHAR(200)  NULL,
    result        NVARCHAR(10)   NOT NULL,   -- OK / WARNING / ERROR
    message       NVARCHAR(500)  NOT NULL,   -- full message (also shown to the user in the pop-up)
    waybills      INT            NULL,
    draftId       NVARCHAR(400)  NULL
);
IF COL_LENGTH('dbo.CarrierMailDrafts', 'statusText') IS NULL
    ALTER TABLE dbo.CarrierMailDrafts ADD statusText NVARCHAR(120) NULL;   -- short text next to the button
IF COL_LENGTH('dbo.CarrierMailDrafts', 'requestedAtUtc') IS NULL
    ALTER TABLE dbo.CarrierMailDrafts ADD requestedAtUtc DATETIME2(0) NULL;   -- compared with CarrierMails.builtAt (UTC)
"""


def _now_local():
    return datetime.now(LOCAL_TZ).replace(tzinfo=None, microsecond=0)


def _log(sqlDB, year, week, user, result, message, status_text, waybills=None, draft_id=None):
    """Write one attempt to the status table. Never raises (the user still gets the message)."""
    try:
        conn = sqlDB.connect()
        cur = conn.cursor()
        cur.execute(STATUS_DDL)
        conn.commit()
        cur.execute("INSERT INTO dbo.CarrierMailDrafts (year, weekNumber, requestedAt, requestedBy, result, message, "
                    "waybills, draftId, statusText, requestedAtUtc) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    year, week, _now_local(), user, result, message[:500], waybills, draft_id, status_text[:120],
                    datetime.utcnow().replace(microsecond=0))
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:  # status logging must not hide the real outcome
        logging.error(f"status log failed: {e}")


def _previous_draft(sqlDB, year, week):
    try:
        conn = sqlDB.connect()
        cur = conn.cursor()
        cur.execute(STATUS_DDL)
        conn.commit()
        cur.execute("SELECT TOP 1 draftId FROM dbo.CarrierMailDrafts WHERE year = ? AND weekNumber = ? "
                    "AND draftId IS NOT NULL ORDER BY id DESC", year, week)
        row = cur.fetchone()
        cur.close()
        conn.close()
        return row[0] if row else None
    except Exception:
        return None


def _fail(sqlDB, year, week, user, message, status_text):
    _log(sqlDB, year, week, user, "ERROR", message, status_text)
    raise fn.UserThrownError(message)


def _graph_token(keyVault) -> str:
    from azure.keyvault.secrets import SecretClient
    secret = SecretClient(vault_url=KV_URL, credential=keyVault.get_access_token()).get_secret(KV_SECRET).value
    r = requests.post(f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token", data={
        "grant_type": "client_credentials", "client_id": CLIENT_ID, "client_secret": secret,
        "scope": "https://graph.microsoft.com/.default"}, timeout=30)
    r.raise_for_status()
    return r.json()["access_token"]


def _ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")) if s else None


@udf.connection(argName="lakehouse", alias="lhDeliveryOrders")
@udf.connection(argName="sqlDB", alias="sqldbDeliveryOrders")
@udf.generic_connection(argName="keyVault", audienceType="KeyVault")
@udf.context(argName="ctx")
@udf.function()
def create_draft(lakehouse: fn.FabricLakehouseClient, sqlDB: fn.FabricSqlConnection, keyVault: fn.FabricItem,
                 ctx: fn.UserDataFunctionContext, weekLabel: str) -> str:
    user = None
    try:
        user = (ctx.executing_user or {}).get("PreferredUsername")
    except Exception:
        pass

    m = re.fullmatch(r"\s*W(\d{1,2})\s+(\d{4})\s*", weekLabel or "")
    if not m:
        raise fn.UserThrownError("Pick one week in the week filter (or search one order) before creating the draft.")
    week, year = f"W{int(m.group(1)):02d}", int(m.group(2))
    label = f"{week} {year}"

    # 1. the weekly mail built by the pipeline
    path = f"CarrierMail/{year}/{week}/Carrier mail {week} {year}.eml"
    try:
        files = lakehouse.connectToFiles()
        fc = files.get_file_client(path)
        if not fc.exists():
            files.close()
            _fail(sqlDB, year, week, user,
                  f"No carrier mail for {label} yet: no orders that week, or the pipeline hasn't run since.",
                  "No carrier mail for this week")
        eml = fc.download_file().readall()
        fc.close()
        files.close()
    except fn.UserThrownError:
        raise
    except Exception as e:
        _fail(sqlDB, year, week, user, f"Could not read the carrier mail for {label} ({type(e).__name__}).",
              "Could not read the carrier mail")
    n_pdf = sum(1 for p in email.message_from_bytes(eml).walk() if p.get_content_type() == "application/pdf")

    # 2. mailbox access
    try:
        auth = {"Authorization": f"Bearer {_graph_token(keyVault)}"}
    except Exception as e:
        _fail(sqlDB, year, week, user, f"Mailbox sign-in failed ({type(e).__name__}); draft not created.",
              "Mailbox sign-in failed")

    # 3. earlier draft for this week: replace if untouched, keep if edited
    note, result, short = "", "OK", f"Draft created ({n_pdf} waybills)"
    prev = _previous_draft(sqlDB, year, week)
    if prev:
        try:
            g = requests.get(f"{GRAPH}/users/{MAILBOX}/messages/{prev}?$select=isDraft,createdDateTime,lastModifiedDateTime",
                             headers=auth, timeout=30)
            if g.status_code == 200 and g.json().get("isDraft"):
                j = g.json()
                if _ts(j["lastModifiedDateTime"]) - _ts(j["createdDateTime"]) > EDIT_GRACE:
                    note, result = " The earlier draft had been edited, so it was kept next to the new one.", "WARNING"
                    short = "New draft; edited earlier draft kept"
                else:
                    requests.delete(f"{GRAPH}/users/{MAILBOX}/messages/{prev}", headers=auth, timeout=30)
                    note = " It replaces the earlier draft for that week."
                    short = f"Draft replaced ({n_pdf} waybills)"
        except Exception:
            pass  # can't check -> just create the new draft

    # 4. create the draft from the complete mail (MIME): same layout and attachments as the .eml
    try:
        c = requests.post(f"{GRAPH}/users/{MAILBOX}/messages", headers={**auth, "Content-Type": "text/plain"},
                          data=base64.b64encode(eml), timeout=120)
    except Exception as e:
        _fail(sqlDB, year, week, user, f"Mailbox not reachable ({type(e).__name__}); draft not created.",
              "Mailbox not reachable")
    if c.status_code == 403:
        _fail(sqlDB, year, week, user, f"No permission to create drafts in {MAILBOX_SHORT}; draft not created.",
              "No permission on the mailbox")
    if c.status_code >= 300:
        _fail(sqlDB, year, week, user, f"Draft not created: the mailbox answered {c.status_code}.",
              f"Mailbox error {c.status_code}")

    msg = f"Draft for {label} created in {MAILBOX_SHORT} ({n_pdf} waybills).{note}"
    _log(sqlDB, year, week, user, result, msg, short, n_pdf, c.json().get("id"))
    return msg
