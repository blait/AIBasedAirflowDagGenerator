"""MWAA 에 live 모드용 Airflow Connection 등록.

- ssh_nublbat01 / ssh_possbat02 / ssh_aums → POC EC2 (10.0.3.233, ec2-user, 개인키)
- db_pnupb1 / db_nuar1 / db_edis → POC RDS MySQL (jobpassdb)
MWAA AVAILABLE 될 때까지 대기 후 등록.
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE / "app"))
import mwaa_client as mc

EC2_IP = "10.0.3.233"
RDS_HOST = "jobpass-poc-db.coztdyijwdme.us-east-1.rds.amazonaws.com"
KEY_PATH = Path.home() / ".ssh" / "jobpass-poc-key.pem"
DB_PW = (BASE / ".db_credentials").read_text().strip().split("=", 1)[1]

# MWAA AVAILABLE 대기
for _ in range(60):
    st = mc.env_status()["status"]
    print(time.strftime("%H:%M:%S"), st, flush=True)
    if st == "AVAILABLE":
        break
    time.sleep(60)
else:
    sys.exit("MWAA not available")

key = KEY_PATH.read_text()

conns = []
for cid in ("ssh_nublbat01", "ssh_possbat02", "ssh_aums"):
    conns.append({
        "connection_id": cid, "conn_type": "ssh",
        "host": EC2_IP, "login": "ec2-user", "port": 22,
        "extra": __import__("json").dumps({"private_key": key, "no_host_key_check": True, "conn_timeout": 30}),
    })
for cid in ("db_pnupb1", "db_nuar1", "db_edis"):
    conns.append({
        "connection_id": cid, "conn_type": "mysql",
        "host": RDS_HOST, "login": "jobpass", "password": DB_PW,
        "schema": "jobpassdb", "port": 3306,
    })

for c in conns:
    cid = c["connection_id"]
    try:
        mc._rest(f"/connections/{cid}", "DELETE")
    except Exception:
        pass
    try:
        r = mc._rest("/connections", "POST", c)
        print("created", cid, "→", r.get("connection_id", r))
    except Exception as e:
        print("FAIL", cid, str(e)[:300])

print("done")
