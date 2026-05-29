#!/bin/bash

mkdir -p /usr/lib/spark/external-jars

gsutil cp \
gs://telecom-platform-data-joel/jars/*.jar \
/usr/lib/spark/external-jars/

cat <<EOF >> /etc/spark/conf/spark-defaults.conf
spark.driver.extraClassPath /usr/lib/spark/external-jars/*
spark.executor.extraClassPath /usr/lib/spark/external-jars/*
EOF
