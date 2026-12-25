#!/usr/bin/env bash
set -euo pipefail
# Signs the exact raw stdin or file bytes with WEBHOOK_SECRET.
# Usage: WEBHOOK_SECRET=... ./scripts/sign_webhook.sh '{"id":"evt-1",...}'
SECRET="${WEBHOOK_SECRET:?WEBHOOK_SECRET env var required}"
BODY="${1:?raw JSON body required}"
TS="$(date -u +%s)"
SIG="$(printf '%s.%s' "$TS" "$BODY" | openssl dgst -sha256 -hmac "$SECRET" -hex | sed 's/^.* //')"
echo "t=${TS},v1=${SIG}"
