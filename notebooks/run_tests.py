# Databricks notebook source
# run_tests: run the pytest tests in the tests folder. They use made-up data only.
# After you edit transformations.py, click "New session" (or detach and reattach)
# before running again. Otherwise Python keeps using the old version.

# COMMAND ----------

# MAGIC %pip install pytest

# COMMAND ----------

import sys

import pytest

# Do not write .pyc files into the Git folder.
sys.dont_write_bytecode = True

# -v lists every test. The -p option stops pytest writing a cache folder.
result = pytest.main(["../tests", "-v", "-p", "no:cacheprovider"])

# 0 means every test passed. Anything else fails this notebook.
assert result == 0, "Some tests failed. See the output above."
