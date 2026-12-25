#!/bin/bash
# Runs the Descheduler against one copy: descheduler.sh <policy file>
# Everything in a copy is 20 times faster, so 10 minutes between two rounds are
# 30 seconds here, and 5 requests per second are 100.
set -eu
grep -q 'https://127.0.0.1:' "$KUBECONFIG" || { echo "KUBECONFIG is not a copy"; exit 1; }
exec descheduler --kubeconfig "$KUBECONFIG" --policy-config-file "$1" \
  --descheduling-interval 30s --client-connection-qps 100 --client-connection-burst 200 \
  --bind-address 127.0.0.1 --secure-port $((20000 + $$ % 20000)) --cert-dir "$(dirname "$KUBECONFIG")/descheduler" -v 1
