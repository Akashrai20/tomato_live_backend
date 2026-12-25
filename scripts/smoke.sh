#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
WEBHOOK_SECRET="${WEBHOOK_SECRET:-whsec_aiopen_r2_test}"

echo "[smoke] 1. Checking /docs, /openapi.json, /readyz"
curl -sf "${BASE_URL}/readyz" | grep -q '"ready"'
curl -sf "${BASE_URL}/docs" | grep -q 'swagger-ui'
curl -sf "${BASE_URL}/openapi.json" | grep -q '/api/orders'

echo "[smoke] 2. Seeding 2 riders, 1 restaurant, 1 customer"
ACTORS="$(curl -sf -X POST "${BASE_URL}/api/eval/actors" \
  -H 'Content-Type: application/json' \
  -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":13.0827,"lng":80.2707},"rider_capacity":2}')"
python3 - <<'PY' "$BASE_URL" "$WEBHOOK_SECRET" "$ACTORS"
import hashlib, hmac, json, sys, time, urllib.request, urllib.error

base, secret, actors_raw = sys.argv[1].rstrip('/'), sys.argv[2], sys.argv[3]
actors = json.loads(actors_raw)
r1, r2 = actors['riders'][0], actors['riders'][1]
rest, cust = actors['restaurants'][0], actors['customers'][0]

def req(method, path, token=None, body=None, headers=None):
    hdrs = {}
    data = None
    if body is not None:
        data = body if isinstance(body, (bytes, bytearray)) else json.dumps(body).encode('utf-8')
        hdrs['Content-Type'] = 'application/json'
    if token:
        hdrs['Authorization'] = f'Bearer {token}'
    if headers:
        hdrs.update(headers)
    r = urllib.request.Request(base + path, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(r, timeout=15) as resp:
            return resp.status, resp.read().decode('utf-8')
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode('utf-8')

def sign(raw_bytes):
    ts = int(time.time())
    mac = hmac.new(secret.encode(), f"{ts}.".encode() + raw_bytes, hashlib.sha256).hexdigest()
    return f"t={ts},v1={mac}"

# Place r1 nearer than r2
req('POST', f"/api/riders/{r1['id']}/location", r1['token'], {'lat': 13.0828, 'lng': 80.2708, 'seq': 1})
req('POST', f"/api/riders/{r2['id']}/location", r2['token'], {'lat': 13.0950, 'lng': 80.2850, 'seq': 1})

# Idempotent create twice
order_body = {'restaurant_id': rest['id'], 'items': [{'name': 'Meal', 'quantity': 1, 'price': 250}], 'total': 250, 'dropoff': {'lat': 13.09, 'lng': 80.28}}
idem = f'smoke-{int(time.time()*1000)}'
s1, b1 = req('POST', '/api/orders', cust['token'], order_body, {'Idempotency-Key': idem})
s2, b2 = req('POST', '/api/orders', cust['token'], order_body, {'Idempotency-Key': idem})
assert s1 == 201 and s2 == 201, (s1, b1, s2, b2)
o1, o2 = json.loads(b1), json.loads(b2)
assert o1['id'] == o2['id']
oid = o1['id']
print(f"[smoke] Order created idempotently: {oid}")

# Unpaid accept rejected
s, b = req('POST', f'/api/orders/{oid}/status', rest['token'], {'status': 'ACCEPTED'})
assert s == 409, (s, b)

# Forged payment rejected
raw_pay = json.dumps({'id': f'evt-{oid}', 'type': 'payment.succeeded', 'data': {'order_id': oid, 'amount': 250}}).encode('utf-8')
s, b = req('POST', '/api/payments/webhook', None, raw_pay, {'X-Signature': 't=1700000000,v1=' + '0'*64})
assert s == 401, (s, b)

# Valid payment + replay
s, b = req('POST', '/api/payments/webhook', None, raw_pay, {'X-Signature': sign(raw_pay)})
assert s == 200, (s, b)
s, b = req('POST', '/api/payments/webhook', None, raw_pay, {'X-Signature': sign(raw_pay)})
assert s == 409, (s, b)

# Accept and READY
s, b = req('POST', f'/api/orders/{oid}/status', rest['token'], {'status': 'ACCEPTED'})
assert s == 200, (s, b)
s, b = req('POST', f'/api/orders/{oid}/status', rest['token'], {'status': 'READY'})
assert s == 200, (s, b)

# Poll nearest rider offer matching this exact order ID
offer1 = None
for _ in range(30):
    s, b = req('GET', f"/api/riders/{r1['id']}/offers", r1['token'])
    offers = [o for o in json.loads(b)['offers'] if o['order_id'] == oid]
    if offers:
        offer1 = offers[0]
        break
    time.sleep(0.2)
assert offer1 and offer1['order_id'] == oid, "nearest rider did not receive offer"
print(f"[smoke] Nearest rider {r1['id']} received offer {offer1['offer_id']}; waiting 31s for timeout...")

# Wait past real 30s timeout
time.sleep(31.5)
offer2 = None
for _ in range(25):
    s, b = req('GET', f"/api/riders/{r2['id']}/offers", r2['token'])
    offers = [o for o in json.loads(b)['offers'] if o['order_id'] == oid]
    if offers:
        offer2 = offers[0]
        break
    time.sleep(0.2)
assert offer2 and offer2['order_id'] == oid, "second rider did not receive cascaded offer"

# Late accept by r1 must fail
s, b = req('POST', f"/api/riders/{r1['id']}/offers/{offer1['offer_id']}/accept", r1['token'])
assert s == 409, (s, b)

# r2 accepts
s, b = req('POST', f"/api/riders/{r2['id']}/offers/{offer2['offer_id']}/accept", r2['token'])
assert s == 200, (s, b)

# Ask AI support both questions
for q in ["Where is my order?", "Why is it late?"]:
    s, b = req('POST', '/api/support/ask', cust['token'], {'order_id': oid, 'question': q})
    assert s == 200, (s, b)
    print(f"[smoke] Support({q}): {json.loads(b)['answer']}")

# Pickup & deliver
s, b = req('POST', f'/api/orders/{oid}/status', r2['token'], {'status': 'PICKED_UP'})
assert s == 200, (s, b)
s, b = req('POST', f'/api/orders/{oid}/status', r2['token'], {'status': 'DELIVERED'})
assert s == 200, (s, b)

# Illegal terminal transition rejected
s, b = req('POST', f'/api/orders/{oid}/status', r2['token'], {'status': 'PICKED_UP'})
assert s == 409, (s, b)
print("[smoke] PASSED complete end-to-end smoke sequence")
PY
