# Databricks notebook source
import requests

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
instance = ctx.apiUrl().get()
token = ctx.apiToken().get()
headers = {"Authorization": f"Bearer {token}"}

r = requests.post(f"{instance}/api/2.0/secrets/scopes/create", headers=headers, json={"scope": "conn-db", "initial_manage_principal": "users"})
print(r.status_code, r.text)

# COMMAND ----------

dbutils.widgets.text("mongo_uri", "", "URI do MongoDB")

# COMMAND ----------

r = requests.post(f"{instance}/api/2.0/secrets/put", headers=headers, json={"scope": "conn-db", "key": "cnn-mongodb-sampleflix", "string_value": dbutils.widgets.get("mongo_uri")})
print(r.status_code, r.text)
print("tamanho gravado:", len(dbutils.secrets.get("conn-db", "cnn-mongodb-sampleflix")))