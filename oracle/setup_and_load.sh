#!/bin/bash
# Runs ON the VM: installs Docker + Oracle XE, then loads alerts from BigQuery into Oracle.
set -e

echo "[1/5] install docker + python"
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq docker.io python3-pip >/dev/null 2>&1
sudo systemctl start docker

echo "[2/5] start Oracle XE container"
sudo docker rm -f oraclexe 2>/dev/null || true
sudo docker run -d --name oraclexe -p 1521:1521 -e ORACLE_PASSWORD=Oracle123 gvenzl/oracle-xe:21-slim >/dev/null

echo "[3/5] wait for Oracle to be ready (image pull + startup)..."
for i in $(seq 1 60); do
  if sudo docker logs oraclexe 2>&1 | grep -q "DATABASE IS READY TO USE"; then
    echo "ORACLE READY (~$((i*15))s)"; break
  fi
  sleep 15
done

echo "[4/5] install python deps (oracledb thin mode + bigquery)"
pip3 install --quiet --break-system-packages oracledb google-cloud-bigquery 2>/dev/null

echo "[5/5] load alerts from BigQuery -> Oracle (downstream sink)"
cat > /tmp/load.py <<'PYEOF'
import oracledb
from google.cloud import bigquery

PROJECT = "project-40017bb9-a46b-4689-872"
conn = oracledb.connect(user="system", password="Oracle123", dsn="localhost:1521/XEPDB1")
cur = conn.cursor()
try:
    cur.execute("DROP TABLE aml_alerts")
except Exception:
    pass
cur.execute("""CREATE TABLE aml_alerts(
  alert_id VARCHAR2(64), customer_id VARCHAR2(32), txn_date DATE,
  rule_code VARCHAR2(32), severity VARCHAR2(16), detail VARCHAR2(400), amount NUMBER)""")

bq = bigquery.Client(project=PROJECT)
rows = list(bq.query(
    "SELECT alert_id, customer_id, txn_date, rule_code, severity, detail, amount "
    "FROM `aml_platform.alerts`").result())
data = [(r["alert_id"], r["customer_id"], r["txn_date"], r["rule_code"],
        r["severity"], r["detail"], float(r["amount"]) if r["amount"] is not None else 0)
        for r in rows]
cur.executemany("INSERT INTO aml_alerts VALUES(:1,:2,:3,:4,:5,:6,:7)", data)
conn.commit()
print("Inserted", len(data), "alerts into Oracle aml_alerts")

cur.execute("SELECT rule_code, COUNT(*) FROM aml_alerts GROUP BY rule_code ORDER BY 2 DESC")
print("Oracle aml_alerts by rule:")
for row in cur:
    print("  ", row[0], row[1])
PYEOF
python3 /tmp/load.py
echo "DONE"
