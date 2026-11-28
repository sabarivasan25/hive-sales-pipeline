#!/bin/bash
cd "$(dirname "$0")"
for f in 01_raw 02_clean 03_fact_dim 04_gold; do
  echo "Running $f ..."
  beeline -u jdbc:hive2://localhost:10000 -n vasan --silent=true -f sql/$f.hql || exit 1
done
echo "Pipeline finished."
