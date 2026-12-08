"""Reproducible, synthetic source and target data for the local demo."""

from migration_core import opened

DEMO_TOKENS = {"engineer": "local-demo-engineer", "analyst": "local-demo-analyst"}


def demo_config(load=False):
    return {
        "sourceTable": "legacy_load" if load else "legacy_customers",
        "targetTable": "load_customers" if load else "customers",
        "mappings": [
            {"source": "legacy_id", "target": "customer_id", "transform": "identity"},
            {"source": "name_raw", "target": "full_name", "transform": "trim"},
            {"source": "email_raw", "target": "email", "transform": "lower"},
            {"source": "points_raw", "target": "points", "transform": "integer"},
        ],
        "rules": [
            {"field": "email", "kind": "required"},
            {"field": "email", "kind": "email"},
            {"field": "points", "kind": "range", "min": 0, "max": 100},
        ],
    }


def initialize_demo(source, target):
    with opened(source, "rwc") as db:
        for table, count in (("legacy_customers", 12), ("legacy_load", 1000)):
            if db.execute("SELECT 1 FROM sqlite_schema WHERE name=?", (table,)).fetchone():
                continue
            db.execute(f"CREATE TABLE {table}(legacy_id INTEGER PRIMARY KEY, name_raw TEXT, email_raw TEXT, points_raw TEXT)")
            if count == 12:
                defects = {
                    9: (None, "45"),
                    10: ("invalid-address", "30"),
                    11: ("client11@example.test", "abc"),
                    12: ("client12@example.test", "150"),
                }
            else:
                defects = {i: (None, "25") for i in range(50, count + 1, 50)}
            rows = []
            for i in range(1, count + 1):
                email, points = defects.get(i, (f" Client{i:03d}@Example.Test ", str(10 + i % 90)))
                rows.append((i, f" Клиент {i:03d} ", email, points))
            db.executemany(f"INSERT INTO {table} VALUES (?,?,?,?)", rows)

    with opened(target, "rwc") as db:
        for table in ("customers", "load_customers"):
            db.execute(f"""CREATE TABLE IF NOT EXISTS {table} (
              customer_id INTEGER PRIMARY KEY, full_name TEXT NOT NULL,
              email TEXT NOT NULL UNIQUE, points INTEGER NOT NULL CHECK(points BETWEEN 0 AND 100)
            ) STRICT""")
