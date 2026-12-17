# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_do5_refreshModel — refresh sm_DeliveryOrders
# 
# Last step of `pl_DeliveryOrders`. `DeliveryOrders` is imported into the semantic model, so new orders (and their waybills in the
# report) only show up after a refresh. First syncs the lakehouse SQL endpoint (the model reads through it, and it can lag behind
# new rows/columns written by the earlier steps), then refreshes the model with the identity running the pipeline, waits for it,
# and fails if the refresh fails.

# PARAMETERS CELL ********************

# Parameters
MODEL_NAME     = "sm_DeliveryOrders"   # looked up by name in this notebook's own workspace,
LAKEHOUSE_NAME = "lh_DeliveryOrders"   # so the same code runs in Test and PROD
MAX_WAIT_SEC   = 900

# CELL ********************

import json, time, requests
import notebookutils

# 1) Sync the SQL endpoint so the model sees what steps 2-4 just wrote
FABRIC = "https://api.fabric.microsoft.com/v1"
FH = lambda: {"Authorization": "Bearer " + notebookutils.credentials.getToken("pbi"), "Content-Type": "application/json"}
WORKSPACE_ID = notebookutils.runtime.context["currentWorkspaceId"]
def _item_id(kind, name):
    items = requests.get(f"{FABRIC}/workspaces/{WORKSPACE_ID}/{kind}", headers=FH(), timeout=60).json().get("value", [])
    hit = [i for i in items if i["displayName"] == name]
    if not hit:
        raise RuntimeError(f"{name} not found in workspace {WORKSPACE_ID}")
    return hit[0]
DATASET_ID = _item_id("semanticModels", MODEL_NAME)["id"]
SQL_ENDPOINT_ID = _item_id("lakehouses", LAKEHOUSE_NAME)["properties"]["sqlEndpointProperties"]["id"]
print(f"Workspace {WORKSPACE_ID}: model {DATASET_ID}, SQL endpoint {SQL_ENDPOINT_ID}")
r = requests.post(f"{FABRIC}/workspaces/{WORKSPACE_ID}/sqlEndpoints/{SQL_ENDPOINT_ID}/refreshMetadata", headers=FH(), json={}, timeout=60)
if r.status_code == 202:
    op = r.headers["x-ms-operation-id"]; t0 = time.time()
    while time.time() - t0 < 300:
        time.sleep(3)
        s = requests.get(f"{FABRIC}/operations/{op}", headers=FH(), timeout=60).json()
        if s.get("status") in ("Succeeded", "Failed"): break
    r = requests.get(f"{FABRIC}/operations/{op}/result", headers=FH(), timeout=60)
if r.status_code >= 400:
    raise RuntimeError(f"SQL endpoint sync failed: {r.status_code} {r.text[:500]}")
_failed = [t for t in r.json().get("value", []) if t.get("status") == "Failure"]
print(f"SQL endpoint synced ({len(_failed)} table(s) failed: {[t.get('tableName') for t in _failed]})")

# 2) Refresh the semantic model
BASE = f"https://api.powerbi.com/v1.0/myorg/groups/{WORKSPACE_ID}/datasets/{DATASET_ID}/refreshes"
H = lambda: {"Authorization": "Bearer " + notebookutils.credentials.getToken("pbi"), "Content-Type": "application/json"}

r = requests.post(BASE, headers=H(), json={"notifyOption": "NoNotification"}, timeout=60)
if r.status_code not in (200, 202):
    raise RuntimeError(f"Refresh request failed: {r.status_code} {r.text[:500]}")
print("Refresh requested")

start, last = time.time(), {}
while time.time() - start < MAX_WAIT_SEC:
    time.sleep(10)
    last = requests.get(BASE + "?$top=1", headers=H(), timeout=60).json()["value"][0]
    if last["status"] != "Unknown":          # Unknown = still running
        break
print(f"Refresh {last.get('status')}  {last.get('startTime')} -> {last.get('endTime')}")

if last.get("status") != "Completed":
    raise RuntimeError(f"Refresh did not complete: {json.dumps(last)[:1000]}")
notebookutils.notebook.exit(json.dumps({"refresh": last["status"], "endTime": last.get("endTime")}))
