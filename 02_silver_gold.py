# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Clean the licenses and score each lead
# MAGIC Silver keeps one good row per business and sends the rest to quarantine with a reason.
# MAGIC Gold scores each new business for a fictional supplier, Lakeside Provisions.

# COMMAND ----------

P = "workspace.default.first_order_"

# Each business keeps only the first reason that applies.
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW checked AS
WITH parsed AS (
  SELECT id,
    get_json_object(payload, '$.account_number') AS account_number,
    get_json_object(payload, '$.site_number') AS site_number,
    trim(get_json_object(payload, '$.doing_business_as_name')) AS name,
    trim(get_json_object(payload, '$.address')) AS address,
    get_json_object(payload, '$.neighborhood') AS neighborhood,
    coalesce(get_json_object(payload, '$.business_activity'), '') AS activity,
    try_cast(left(get_json_object(payload, '$.date_issued'), 10) AS DATE) AS issued_on,
    try_cast(get_json_object(payload, '$.latitude') AS DOUBLE) AS latitude,
    try_cast(get_json_object(payload, '$.longitude') AS DOUBLE) AS longitude,
    CAST(left(fetched_at, 10) AS DATE) AS checked_on
  FROM {P}bronze
),
basic AS (
  SELECT *,
    CASE
      WHEN coalesce(name, '') = '' OR coalesce(address, '') = '' THEN 'missing_name_or_address'
      WHEN issued_on IS NULL OR issued_on > checked_on THEN 'invalid_issue_date'
      WHEN latitude IS NULL OR longitude IS NULL THEN 'missing_location'
      WHEN latitude NOT BETWEEN 41.6 AND 42.1 OR longitude NOT BETWEEN -88.0 AND -87.5 THEN 'outside_chicago'
    END AS basic_reason
  FROM parsed
)
SELECT *,
  CASE
    WHEN basic_reason IS NOT NULL THEN basic_reason
    WHEN row_number() OVER (PARTITION BY account_number, site_number, basic_reason
                            ORDER BY issued_on DESC, id DESC) > 1 THEN 'duplicate_business'
  END AS reject_reason
FROM basic
""")

spark.sql(f"CREATE OR REPLACE TABLE {P}silver AS SELECT * EXCEPT (basic_reason, reject_reason) FROM checked WHERE reject_reason IS NULL")
spark.sql(f"CREATE OR REPLACE TABLE {P}quarantine AS SELECT * EXCEPT (basic_reason) FROM checked WHERE reject_reason IS NOT NULL")

total, good, bad = (spark.table(P + t).count() for t in ("bronze", "silver", "quarantine"))
assert total == good + bad, "Some licenses disappeared between Bronze and Silver."
print(f"{total} licenses = {good} accepted + {bad} rejected")
display(spark.table(P + "quarantine").groupBy("reject_reason").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Score: fit (50) + freshness (30) + distance (20) = 100

# COMMAND ----------

WAREHOUSE_LAT, WAREHOUSE_LON = 41.8860, -87.6480  # fictional warehouse, Fulton Market area

spark.sql(f"""
CREATE OR REPLACE TABLE {P}leads AS
WITH typed AS (
  SELECT *,
    CASE
      WHEN activity LIKE '%With Seating%' OR activity LIKE '%With Dining Area%' THEN 'Restaurant'
      WHEN activity LIKE '%Without Dining Area%' OR activity LIKE '%Preparation of Food%' THEN 'Takeout'
      WHEN activity LIKE '%Perishable Foods%' OR activity LIKE '%Fresh Fruits%' THEN 'Grocery'
      WHEN activity LIKE '%Coffee%' THEN 'Cafe'
      ELSE 'Other shop'
    END AS segment,
    datediff(checked_on, issued_on) AS days_since_license,
    3959 * 2 * asin(sqrt(
      pow(sin(radians(latitude - {WAREHOUSE_LAT}) / 2), 2)
      + cos(radians({WAREHOUSE_LAT})) * cos(radians(latitude))
      * pow(sin(radians(longitude - ({WAREHOUSE_LON})) / 2), 2))) AS miles
  FROM {P}silver
),
points AS (
  SELECT *,
    CASE segment WHEN 'Restaurant' THEN 50 WHEN 'Takeout' THEN 40 WHEN 'Grocery' THEN 30
                 WHEN 'Cafe' THEN 25 ELSE 10 END AS fit_points,
    round(30 * greatest(0, 1 - days_since_license / 90)) AS fresh_points,
    round(20 * greatest(0, 1 - miles / 15)) AS distance_points
  FROM typed
)
SELECT id, name, address, neighborhood, activity, segment, issued_on, days_since_license,
  latitude, longitude, round(miles, 1) AS miles,
  fit_points, CAST(fresh_points AS INT) AS fresh_points, CAST(distance_points AS INT) AS distance_points,
  CAST(fit_points + fresh_points + distance_points AS INT) AS score
FROM points
""")

leads = spark.table(P + "leads")
assert leads.count() == good and leads.where("score NOT BETWEEN 0 AND 100").count() == 0
display(leads.groupBy("segment").agg({"*": "count", "score": "avg"}))
display(leads.orderBy("score", ascending=False).limit(20))
