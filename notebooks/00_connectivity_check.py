# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 0: outbound connectivity check from Databricks Free Edition
# MAGIC
# MAGIC Free Edition is serverless and only allows outbound traffic to some trusted domains.
# MAGIC In this design Databricks never connects to Azure SQL (ADF copies the data out to storage),
# MAGIC so the question that matters is: **can this workspace reach Azure Storage over HTTPS?**
# MAGIC
# MAGIC How to read a result:
# MAGIC - `reachable`: we got an HTTP response back. Any status code counts, even 400 or 403,
# MAGIC   because it proves the network path is open. Permissions are a separate problem.
# MAGIC - `blocked`: DNS failure, connection refused or timeout. The workspace cannot get there.
# MAGIC
# MAGIC Uses only the standard library, so nothing needs installing first.

# COMMAND ----------

import ssl
import urllib.error
import urllib.request

TIMEOUT_SECONDS = 10

# (label, url). The public Azure Open Datasets storage account stands in for "any Azure storage
# account", since we have no Azure account yet. example.com and pypi.org are controls: they tell
# us whether outbound traffic is open in general or filtered by an allowlist.
TARGETS = [
    ("Azure Blob (public account)", "https://azureopendatastorage.blob.core.windows.net/"),
    ("Azure ADLS Gen2 endpoint", "https://azureopendatastorage.dfs.core.windows.net/"),
    ("PyPI (needed to pip install the Azure SDK)", "https://pypi.org/simple/"),
    ("Control: generic website", "https://example.com/"),
]


def check_https(url: str) -> tuple[str, str]:
    """Return (verdict, detail) for one URL."""
    request = urllib.request.Request(url, method="HEAD")
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            return "reachable", f"HTTP {response.status}"
    except urllib.error.HTTPError as error:
        # The server answered, just not with 2xx. The network path works.
        return "reachable", f"HTTP {error.code}"
    except OSError as error:
        # URLError (DNS failure, refused connection) and TimeoutError are both subclasses of OSError.
        reason = getattr(error, "reason", error)
        if isinstance(reason, ssl.SSLError):
            # The TCP connection was made; only certificate checking failed. Not a network block.
            return "reachable (TLS error)", repr(reason)
        return "blocked", repr(reason)


results = [(label, url, *check_https(url)) for label, url in TARGETS]

# COMMAND ----------

display(spark.createDataFrame(results, ["target", "url", "verdict", "detail"]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Interpreting the result
# MAGIC
# MAGIC | Blob/ADLS | Control site | Meaning |
# MAGIC |---|---|---|
# MAGIC | reachable | reachable | Outbound is open. Free Edition can probably read the landing storage in Phase 4. |
# MAGIC | reachable | blocked | Azure Storage is on the allowlist. Good sign for Phase 4. |
# MAGIC | blocked | any | Free Edition cannot reach Azure Storage. Plan on the fallback: a short-lived Azure Databricks workspace paid from the trial credit. |
# MAGIC
# MAGIC Network access is only half of it. Also check in the Catalog UI whether this workspace lets you
# MAGIC create a **storage credential / external location**. If not, reading Azure Storage would need a
# MAGIC workaround (for example copying files into a volume with the Azure SDK). Record what you see.
# MAGIC
# MAGIC Final confirmation still happens on day one of Phase 4 against the real storage account.
