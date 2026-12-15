# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - install the Genie Code / Genie One skills
# MAGIC Copies the four skills in `skills/` into your workspace skills folder (default `/Workspace/Users/<you>/.assistant/skills`),
# MAGIC filling in this deployment's catalog, schemas, warehouse, agent ids, job ids and app URL. Genie Code and Genie One load
# MAGIC skills from that folder automatically.

# COMMAND ----------
import os
import re

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ImportFormat

for name in ("catalog", "schema_prefix", "warehouse_id", "app_name", "skills_dest", "code_root",
             "job_setup", "job_weekly", "job_aemo", "policy_folder"):
    dbutils.widgets.text(name, "")
P = {name: dbutils.widgets.get(name).strip() for name in
     ("catalog", "schema_prefix", "warehouse_id", "app_name", "skills_dest", "code_root", "job_setup", "job_weekly", "job_aemo", "policy_folder")}
if not P["catalog"]:
    raise ValueError("Set the 'catalog' parameter.")

w = WorkspaceClient()
me = w.current_user.me().user_name
nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
code_root = P["code_root"] or os.path.dirname(os.path.dirname(os.path.dirname(nb)))
code_root = code_root[len("/Workspace"):] if code_root.startswith("/Workspace") else code_root
skills_src = f"/Workspace{code_root}/skills"
dest = P["skills_dest"] or f"/Workspace/Users/{me}/.assistant/skills"
prefix = P["schema_prefix"]
gold = f"`{P['catalog']}`.`{prefix}gold`"
ids = {r.key: r.value for r in spark.table(f"{gold}.app_config").collect()}
try:
    app_url = w.apps.get(P["app_name"]).url or "(app URL not available yet)"
except Exception:
    app_url = "(app not deployed)"

values = {
    "HOST": w.config.host.rstrip("/"), "WORKSPACE_ID": str(w.get_workspace_id()), "WAREHOUSE_ID": P["warehouse_id"],
    "CATALOG": P["catalog"], "BRONZE": f"{prefix}bronze", "SILVER": f"{prefix}silver", "GOLD": f"{prefix}gold",
    "AGENT_ID": ids.get("genie_agent_space_id", ""), "RAW_AGENT_ID": ids.get("genie_raw_agent_space_id", ""),
    "APP_URL": app_url, "CODE_ROOT": f"/Workspace{code_root}",
    "JOB_SETUP": P["job_setup"], "JOB_WEEKLY": P["job_weekly"], "JOB_AEMO": P["job_aemo"],
    "POLICY_FOLDER": P["policy_folder"] or "Green Divide - EV and Solar Policy",
}

for skill in sorted(os.listdir(skills_src)):
    src = f"{skills_src}/{skill}/SKILL.md"
    if not os.path.exists(src):
        continue
    text = open(src, encoding="utf-8").read()
    text = re.sub(r"\{\{([A-Z_]+)\}\}", lambda m: values.get(m.group(1), m.group(0)), text)
    missing = sorted(set(re.findall(r"\{\{([A-Z_]+)\}\}", text)))
    w.workspace.mkdirs(f"{dest}/{skill}")
    w.workspace.upload(f"{dest}/{skill}/SKILL.md", text.encode("utf-8"), format=ImportFormat.AUTO, overwrite=True)
    print(f"installed {dest}/{skill}/SKILL.md" + (f"  (unfilled: {missing})" if missing else ""))
