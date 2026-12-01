"""Classic-compute diagnostic: can this cluster read the release on /Volumes?

Checks three access paths separately, because they use different credentials:
  1. POSIX via the /Volumes FUSE mount (what pip and the library installer use)
  2. dbutils.fs (Spark-side UC file access)
  3. the cluster's identity and access mode
Never sys.exit(0): serverless treats it as failure; harmless here too.
"""

import json
import os
import sys
import traceback

rel = sys.argv[1]
out = {"release_dir": rel}


def attempt(name, fn):
    try:
        out[name] = {"ok": True, "value": fn()}
    except Exception as e:  # noqa: BLE001
        out[name] = {
            "ok": False,
            "error": f"{type(e).__name__}: {e}"[:400],
            "trace_tail": traceback.format_exc().splitlines()[-3:],
        }


attempt("fuse_mount_present", lambda: os.path.isdir("/Volumes"))
attempt("fuse_listdir_volumes", lambda: sorted(os.listdir("/Volumes"))[:10])
attempt("fuse_stat_release", lambda: os.path.isdir(rel))
attempt("fuse_read_requirements", lambda: open(f"{rel}/requirements.txt").read()[:120])
try:
    from pyspark.dbutils import DBUtils
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    dbu = DBUtils(spark)
    attempt("dbutils_ls_release", lambda: [f.name for f in dbu.fs.ls(rel)])
    attempt("dbutils_head_requirements", lambda: dbu.fs.head(f"{rel}/requirements.txt", 120))
    attempt("current_user", lambda: spark.sql("select current_user()").first()[0])
    conf = spark.sparkContext.getConf()
    attempt(
        "access_mode", lambda: conf.get("spark.databricks.clusterUsageTags.dataSecurityMode", "?")
    )
    attempt("uc_enabled", lambda: conf.get("spark.databricks.unityCatalog.enabled", "?"))
except Exception as e:  # noqa: BLE001
    out["spark"] = f"{type(e).__name__}: {e}"[:300]
print("DIAG=" + json.dumps(out))
