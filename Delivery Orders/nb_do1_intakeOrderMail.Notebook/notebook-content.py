# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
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

# MARKDOWN ********************

# # nb_intakeOrderMail — orders mailbox → lakehouse
# 
# Reads Cefetra emails from the shared orders mailbox via Microsoft Graph
# (app-only, service principal + client secret from Key Vault).
# 
# - Reads from **`SOURCE_FOLDER`** — `inbox` in production. For testing it can point at any other folder by name
#   (top level or under the Inbox), e.g. the team's *Cefetra bookings faba hulls*.
# - Only emails from **`SENDER_DOMAINS`** are touched; everything else in the mailbox is left alone.
# - Every **PDF** attachment is saved to `Files/Order` as `dorder-<received yyyyMMddHHmmss>-<original name>.pdf`.
# - **Live mode:** the email is then moved to **`PROCESSED_FOLDER`**. A Cefetra email without a PDF stays where it is.
# - If anything fails, the email stays where it is and is retried on the next run.
# 
# **Test mode** (`LIVE_MODE = False`): PDFs are saved, emails are not touched and no folder is created. Re-running is harmless:
#   a PDF that's already in Order / Success / Failed is skipped, so only new emails cost time.

# PARAMETERS CELL ********************

# Parameters
MAILBOX           = "copenhagen.execution@copmer.com"
PROCESS_FROM_DATE = "2026-11-10T00:00:00Z"   # only emails received on/after this (UTC, ISO 8601)

TENANT_ID = "22294443-4ba1-4eeb-b353-736bc863cd69"
CLIENT_ID = "05a79bab-1962-41f5-9260-f985292484e5"     # sp-m365-prd-write-deliveryorders
KV_URL    = "https://kv-executionagent.vault.azure.net/"
KV_SECRET = "sp-m365-prd-write-deliveryorders-secret"           # the SP's client secret

TARGET_FOLDER    = "/lakehouse/default/Files/Order"
SOURCE_FOLDER    = "Cefetra bookings faba hulls"                 # production: "inbox". Test: e.g. "Cefetra bookings faba hulls"
SENDER_DOMAINS   = ["cefetra.nl"]          # only emails from these domains are processed
PROCESSED_FOLDER = "Processed"             # live mode: handled emails are moved here
PAGE_SIZE        = 50
MAX_MESSAGES     = 2000                    # safety cap per run (a full read of the folder is ~500 mails)
LIVE_MODE        = False                   # False = test mode: save PDFs, don't touch the emails

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import base64, json, os, re, time
import requests
import notebookutils
from azure.identity import ClientSecretCredential

GRAPH = "https://graph.microsoft.com/v1.0"
USER  = f"{GRAPH}/users/{MAILBOX}"

# Client secret from Key Vault -> app-only Graph token (cached and refreshed by the credential)
_credential = ClientSecretCredential(TENANT_ID, CLIENT_ID,
                                     notebookutils.credentials.getSecret(KV_URL, KV_SECRET))

def _headers(json_body=False):
    h = {"Authorization": f"Bearer {_credential.get_token('https://graph.microsoft.com/.default').token}"}
    if json_body:
        h["Content-Type"] = "application/json"
    return h

def graph(method, url, **kwargs):
    """Graph call with basic throttling/retry handling (429 / 503 / 504)."""
    for attempt in range(6):
        r = requests.request(method, url, headers=_headers("json" in kwargs), timeout=60, **kwargs)
        if r.status_code in (429, 503, 504):
            time.sleep(int(r.headers.get("Retry-After", 2 ** attempt)))
            continue
        if not r.ok:
            raise RuntimeError(f"{method} {url} -> {r.status_code}: {r.text[:500]}")
        return r
    raise RuntimeError(f"{method} {url} -> still throttled after retries")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def find_folder(name: str) -> str:
    """Id of a mail folder by display name — looked up at top level first, then under the Inbox.
    'inbox' is Graph's well-known name and is used as-is."""
    if name.lower() == "inbox":
        return "inbox"
    flt = {"$filter": f"displayName eq '{name.replace(chr(39), chr(39) * 2)}'", "$select": "id"}
    for parent in (f"{USER}/mailFolders", f"{USER}/mailFolders/inbox/childFolders"):
        found = graph("GET", parent, params=flt).json().get("value", [])
        if found:
            return found[0]["id"]
    raise RuntimeError(f"Mail folder '{name}' not found at top level or under the Inbox")

def list_inbox_page(next_link=None, folder_id="inbox"):
    """Oldest-first page of emails with attachments in a folder, received on/after PROCESS_FROM_DATE.
    receivedDateTime must come first in $filter because it's also in $orderby (Graph rule).
    Returns (messages, next_link)."""
    if next_link:
        body = graph("GET", next_link).json()
        return body.get("value", []), body.get("@odata.nextLink")
    params = {
        "$filter":  f"receivedDateTime ge {PROCESS_FROM_DATE} and hasAttachments eq true",
        "$orderby": "receivedDateTime asc",
        "$top":     str(PAGE_SIZE),
        "$select":  "id,subject,from,receivedDateTime",
    }
    body = graph("GET", f"{USER}/mailFolders/{folder_id}/messages", params=params).json()
    return body.get("value", []), body.get("@odata.nextLink")

def list_file_attachments(message_id: str):
    r = graph("GET", f"{USER}/messages/{message_id}/attachments", params={"$select": "id,name,size"})
    return [a for a in r.json().get("value", [])
            if a.get("@odata.type") == "#microsoft.graph.fileAttachment"]

def download_attachment(message_id: str, attachment_id: str) -> bytes:
    return graph("GET", f"{USER}/messages/{message_id}/attachments/{attachment_id}/$value").content

def get_or_create_folder(name: str) -> str:
    """Id of a top-level mail folder, created if it doesn't exist."""
    flt = {"$filter": f"displayName eq '{name.replace(chr(39), chr(39) * 2)}'", "$select": "id"}
    found = graph("GET", f"{USER}/mailFolders", params=flt).json().get("value", [])
    if found:
        return found[0]["id"]
    print(f"Created mail folder '{name}'")
    return graph("POST", f"{USER}/mailFolders", json={"displayName": name}).json()["id"]

def move_message(message_id: str, folder_id: str):
    graph("POST", f"{USER}/messages/{message_id}/move", json={"destinationId": folder_id})

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

os.makedirs(TARGET_FOLDER, exist_ok=True)
domains = tuple("@" + d.lower().lstrip("@") for d in SENDER_DOMAINS)

def sender_of(msg) -> str:
    return ((msg.get("from") or {}).get("emailAddress") or {}).get("address", "").lower()

def target_name(msg, original: str) -> str:
    """dorder-<received yyyyMMddHHmmss>-<original>.pdf
    - the timestamp keeps two emails with e.g. 'scan.pdf' from overwriting each other
    - characters that are awkward in file paths are replaced
    - a stem ending in 'x' gets '_' appended, so cl_readPDFOrders' 'x = parked' rule
      isn't triggered by accident (the rule is for files renamed by hand)"""
    stamp = re.sub(r"\D", "", msg["receivedDateTime"])[:14]
    stem  = re.sub(r"[^\w.\- ]", "_", os.path.splitext(original)[0]).strip() or "attachment"
    if stem.lower().endswith("x"):
        stem += "_"
    return f"dorder-{stamp}-{stem}.pdf"

# A PDF already harvested (same name in Order, Order/Success or Order/Failed) isn't downloaded again.
# This keeps scheduled test-mode runs cheap: the emails stay in the folder, only new ones are fetched.
_HARVESTED_DIRS = [TARGET_FOLDER, os.path.join(TARGET_FOLDER, "Success"), os.path.join(TARGET_FOLDER, "Failed")]
def already_harvested(name: str) -> bool:
    return any(os.path.exists(os.path.join(d, name)) for d in _HARVESTED_DIRS)

source_id = find_folder(SOURCE_FOLDER)
if LIVE_MODE:
    processed_id = get_or_create_folder(PROCESSED_FOLDER)
else:
    print("TEST MODE — PDFs are saved, emails are not touched\n")

# 1) Collect candidates first (read-only paging), THEN process.
#    Moving emails while paging would shift the result set and skip emails.
candidates, scanned, next_link = [], 0, None
while True:
    page, next_link = list_inbox_page(next_link, source_id)
    scanned += len(page)
    candidates += [m for m in page if sender_of(m).endswith(domains)]
    if not next_link or len(candidates) >= MAX_MESSAGES:
        break
candidates = candidates[:MAX_MESSAGES]
print(f"'{SOURCE_FOLDER}': scanned {scanned} email(s) with attachments; "
      f"{len(candidates)} from {', '.join(SENDER_DOMAINS)}\n")

# 2) Process the candidates
log = []
for msg in candidates:
    entry = {"received": msg["receivedDateTime"], "from": sender_of(msg),
             "subject": msg.get("subject"), "saved": []}
    try:
        for att in list_file_attachments(msg["id"]):
            if att["name"].lower().endswith(".pdf"):
                name = target_name(msg, att["name"])
                if already_harvested(name):
                    entry.setdefault("skipped", []).append(name)
                    continue
                with open(os.path.join(TARGET_FOLDER, name), "wb") as f:
                    f.write(download_attachment(msg["id"], att["id"]))
                entry["saved"].append(name)
        if entry["saved"] or entry.get("skipped"):
            if LIVE_MODE:
                move_message(msg["id"], processed_id)
            entry["result"] = "Processed" if entry["saved"] else "Already harvested"
        else:
            entry["result"] = "No PDF (left as is)"
    except Exception as e:
        entry["result"] = "FAILED (retried next run)"
        entry["error"]  = str(e)[:300]
    log.append(entry)
    tag = "" if LIVE_MODE else "(test) "
    print(f"{tag}{entry['result']:<24} {entry['received'][:16]}  {entry['subject']!r}  {entry['saved']}")

summary = {
    "mode":      "live" if LIVE_MODE else "test (emails untouched)",
    "scanned":   scanned,
    "matched":   len(log),
    "processed": sum(e["result"] == "Processed" for e in log),
    "no_pdf":    sum(e["result"].startswith("No PDF") for e in log),
    "failed":    sum(e["result"].startswith("FAILED") for e in log),
    "pdfs":      sum(len(e["saved"]) for e in log),
    "already":   sum(len(e.get("skipped", [])) for e in log),
}
print("\n", summary)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Fail the pipeline activity if anything failed, so alerts fire; otherwise return the summary.
if summary["failed"]:
    raise RuntimeError(f"{summary['failed']} email(s) failed and were not processed: "
                       + json.dumps([e for e in log if e["result"].startswith("FAILED")], default=str)[:2000])
notebookutils.notebook.exit(json.dumps(summary))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
