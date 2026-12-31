# Databricks notebook source
# MAGIC %md
# MAGIC # Prepare the app
# MAGIC Creates the visits table and lets the app read leads and save visits.
# MAGIC Run it once, after you create the app. Paste the app's **service principal client ID**
# MAGIC (a long ID with dashes) into the `app_client_id` widget.

# COMMAND ----------
dbutils.widgets.text("app_client_id", "")

# COMMAND ----------
import re

app_id = dbutils.widgets.get("app_client_id").strip()
if not re.fullmatch(r"[0-9a-fA-F-]{36}", app_id):
    raise ValueError("Paste the app's service principal client ID into the app_client_id widget.")

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.default.first_order_visits (
  lead_id STRING NOT NULL, name STRING, address STRING, visit_date DATE,
  pitch STRING, pitch_source STRING, booked_at TIMESTAMP
)""")

for grant in (
    "USE CATALOG ON CATALOG workspace",
    "USE SCHEMA ON SCHEMA workspace.default",
    "SELECT ON TABLE workspace.default.first_order_leads",
    "SELECT, MODIFY ON TABLE workspace.default.first_order_visits",
):
    spark.sql(f"GRANT {grant} TO `{app_id}`")
print("The app can now read leads and save visits.")
