# src/db/init_sqlite.py
import sqlite_utils, os
db = sqlite_utils.Database("data/analytics.db")
if "engagements" not in db.table_names():
    db["engagements"].create({"user_id": str, "campaign": str, "engagements": int}, pk=None)
print("SQLite initialized")
