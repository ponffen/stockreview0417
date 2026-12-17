#!/bin/bash
# stockreview 每日 EOD 快照（北京时间 08:05，周二~六）
# 本地 cron 复刻原阿里云 FC 定时器；幂等，重复触发为重算不新增脏数据
export PATH="/usr/local/bin:/usr/bin:/bin:$PATH"
export HOME=/root
DIR=/opt/stockreview0417
LOG=/var/log/stockreview-eod-cron.log
OUT=/tmp/eod-cron.out

set -a; . "$DIR/.env" 2>/dev/null; set +a

echo "[$(date '+%F %T')] freeze-eod start" >> "$LOG"
code=$(curl -s -o "$OUT" -w "%{http_code}" -X POST \
  -H "x-cron-secret: $CRON_SECRET" --max-time 280 \
  http://127.0.0.1:3002/api/cron/freeze-eod)
echo "[$(date '+%F %T')] http=$code body=$(head -c 300 "$OUT")" >> "$LOG"
