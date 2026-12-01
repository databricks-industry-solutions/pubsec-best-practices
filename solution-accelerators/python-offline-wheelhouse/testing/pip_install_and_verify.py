# Databricks notebook source
# ruff: noqa: F821, E402  (dbutils is a notebook global; imports follow %pip/restart cells)
# Notebook path: %pip with the release's requirements.txt. No flags needed on
# the command line: --no-index / --find-links / hashes are inside the file.
dbutils.widgets.text("release_dir", "")
dbutils.widgets.text("checks_dir", "")
dbutils.widgets.text("kit", "")
dbutils.widgets.text("smoke_test", "")
release_dir = dbutils.widgets.get("release_dir")
assert release_dir, "release_dir widget is required"
import platform
import subprocess
import sys

# Printed BEFORE %pip so it survives an install failure: which arch did we land on?
print("PLATFORM", platform.machine(), platform.python_version())
print(
    "TAGS",
    subprocess.run(
        [sys.executable, "-m", "pip", "debug", "--verbose"], capture_output=True, text=True
    )
    .stdout.split("Compatible tags:")[-1]
    .split("\n")[1:3],
)

# COMMAND ----------

# MAGIC %pip install -r $release_dir/requirements.txt

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import json
import sys

release_dir = dbutils.widgets.get("release_dir")  # python state was reset by the restart
checks_dir = dbutils.widgets.get("checks_dir")
kit = dbutils.widgets.get("kit")
smoke_test = dbutils.widgets.get("smoke_test")
sys.path.insert(0, checks_dir)
import verify_env

args = [
    "--release-dir",
    release_dir,
    "--kit",
    kit,
    "--label",
    "serverless-notebook-%pip",
]
if smoke_test:
    args += ["--smoke-test", smoke_test]
res = verify_env.main(args)
if not res["ok"]:
    raise RuntimeError(json.dumps(res["failures"]))
dbutils.notebook.exit(json.dumps(res))
