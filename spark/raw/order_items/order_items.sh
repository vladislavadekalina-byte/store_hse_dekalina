#!/usr/bin/env bash
spark-submit \
  --master spark://spark-master:7077 \
  --name order-items \
  --deploy-mode client \
  --conf spark.executor.instances=1 \
  --conf spark.executor.cores=1 \
  --conf spark.cores.max=1 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.dynamicAllocation.enabled=false \
  order_items.py "$@"
