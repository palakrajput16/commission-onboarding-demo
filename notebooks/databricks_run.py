# Databricks notebook source
# MAGIC %pip install openpyxl

# COMMAND ----------

import os, sys
root = os.path.abspath("..")          # the repo root inside your Databricks Git folder
sys.path.insert(0, root)
from pipeline.run import main

# Reads the JSON file directly instead of calling the local mock API.
main(spark=spark, out_dir=os.path.join(root, "out"), use_api=False)
