# Databricks notebook source
# MAGIC %md
# MAGIC # Adelaide Green Divide - let the app read the gold tables
# MAGIC The app runs as its own service principal. This grants it `USE CATALOG`, plus `USE SCHEMA` and `SELECT` on the gold
# MAGIC schema (the map) and the bronze schema (reference tables the Genie agent reads), and `CAN_RUN` on both Genie agents
# MAGIC (the Decision Room asks the agent questions). The bundle already gives it the SQL warehouse and the LLM endpoint.

# COMMAND ----------
from databricks.sdk import WorkspaceClient

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema_prefix", "")
dbutils.widgets.text("app_name", "")
CATALOG = dbutils.widgets.get("catalog").strip()
PREFIX = dbutils.widgets.get("schema_prefix").strip()
GOLD, BRONZE = PREFIX + "gold", PREFIX + "bronze"
APP = dbutils.widgets.get("app_name").strip()
if not (CATALOG and APP):
    raise ValueError("Set the 'catalog' and 'app_name' parameters.")

w = WorkspaceClient()
sp = w.apps.get(APP).service_principal_client_id
print(f"App {APP} runs as service principal {sp}")

try:
    spark.sql(f"GRANT USE CATALOG ON CATALOG `{CATALOG}` TO `{sp}`")
except Exception as e:
    # You may not be able to grant on a shared catalog; that's fine if the app already has USE CATALOG (e.g. via a group).
    print(f"Couldn't grant USE CATALOG on {CATALOG} ({type(e).__name__}). If the app shows no data, ask the catalog owner to run:\n"
          f"  GRANT USE CATALOG ON CATALOG `{CATALOG}` TO `{sp}`")
for schema in (GOLD, BRONZE):
    spark.sql(f"GRANT USE SCHEMA, SELECT ON SCHEMA `{CATALOG}`.`{schema}` TO `{sp}`")
display(spark.sql(f"SHOW GRANTS `{sp}` ON SCHEMA `{CATALOG}`.`{GOLD}`"))

ids = {r.key: r.value for r in spark.table(f"`{CATALOG}`.`{GOLD}`.app_config").collect()}
for key in ("genie_agent_space_id", "genie_raw_agent_space_id"):
    if ids.get(key):
        w.api_client.do("PATCH", f"/api/2.0/permissions/genie/{ids[key]}",
                        body={"access_control_list": [{"service_principal_name": sp, "permission_level": "CAN_RUN"}]})
        print(f"CAN_RUN on Genie space {ids[key]} for {sp}")
