#!/bin/bash
# Ringkas health publik gateway VeriKim jadi {"ok": true/false} saja. V2.
# Patcher line-based TANPA regex: linear, tidak bisa macet backtracking.
# Idempoten, backup + rollback otomatis. Hanya restart verikim-gateway.
set -u
GW="${GW:-/opt/verikim/gateway.py}"
SVC="${SVC:-verikim-gateway}"
BASE="${BASE:-http://127.0.0.1:8080}"
SYSTEMCTL="${SYSTEMCTL:-systemctl}"
STAMP="$(date +%Y%m%d-%H%M%S)"
BACKUP="${GW}.bak-health2-${STAMP}"
log(){ echo "[$(date '+%F %T')] $*"; }
gagal(){ log "GAGAL: $*"; exit 1; }
[ -f "$GW" ] || gagal "gateway tidak ditemukan di $GW"

cek_health(){
  local out code body
  out="$(curl -s -m 10 -w $'\n%{http_code}' "$BASE/health" 2>/dev/null)" || return 1
  code="${out##*$'\n'}"; body="${out%$'\n'*}"
  [ "$code" = "200" ] || return 1
  python3 -c 'import json,sys; d=json.loads(sys.argv[1]); sys.exit(0 if d=={"ok":True} else 1)' "$body" 2>/dev/null
}
cek_401(){
  local code
  code="$(curl -s -m 15 -o /dev/null -w '%{http_code}' -X POST "$BASE$1" -H 'content-type: application/json' -d '{}' 2>/dev/null)"
  [ "$code" = "401" ]
}
verifikasi(){
  local i
  for i in $(seq 1 15); do cek_health && break; sleep 2; done
  cek_health || return 1
  cek_401 /search-corpus || return 1
  cek_401 /detect || return 1
}

if grep -q 'HEALTH-RINGKAS-V2' "$GW"; then
  log "patch V2 sudah terpasang, verifikasi saja"
  [ "${NO_VERIFY:-0}" = "1" ] && { log "=== SELESAI (idempoten, verifikasi dilewati) ==="; exit 0; }
  verifikasi || gagal "patch V2 ada tetapi verifikasi gagal; journalctl -u $SVC -n 50"
  log "=== SELESAI (idempoten): health {\"ok\": true}, POST tanpa token 401 ==="
  exit 0
fi

if [ "${NO_VERIFY:-0}" != "1" ]; then
  awal="$(curl -s -m 10 "$BASE/health" 2>/dev/null)" || gagal "health awal tidak merespons, tidak ada yang diubah"
  python3 -c 'import json,sys; d=json.loads(sys.argv[1]); sys.exit(0 if d.get("ok") is True else 1)' "$awal" \
    || gagal "health awal tidak ok, tidak ada yang diubah"
  log "health awal ok"
fi

cp -a "$GW" "$BACKUP" || gagal "gagal membuat backup"
log "backup: $BACKUP"

timeout 20 python3 - "$GW" <<'PY' || { cp -a "$BACKUP" "$GW"; gagal "patch gagal/timeout, file dipulihkan"; }
import sys
path = sys.argv[1]
lines = open(path, encoding="utf-8").read().splitlines(keepends=True)
start = None
indent = None
for i, line in enumerate(lines):
    stripped = line.lstrip(" ")
    if stripped.startswith("def _health(self):"):
        if start is not None:
            print("def _health lebih dari satu", file=sys.stderr); sys.exit(1)
        start = i
        indent = line[:len(line) - len(stripped)]
if start is None:
    print("def _health tidak ditemukan", file=sys.stderr); sys.exit(1)
end = len(lines)
for j in range(start + 1, len(lines)):
    line = lines[j]
    if line.startswith(indent + "def ") or (line.strip() and not line[0].isspace()):
        end = j
        break
body = [
    indent + "def _health(self):  # HEALTH-RINGKAS-V2\n",
    indent + "    ok = True\n",
    indent + "    for host, port in (PLAGIASI, AI):\n",
    indent + "        try:\n",
    indent + "            conn = http.client.HTTPConnection(host, port, timeout=10)\n",
    indent + "            conn.request('GET', '/health')\n",
    indent + "            resp = conn.getresponse()\n",
    indent + "            data = json.loads(resp.read().decode() or '{}')\n",
    indent + "            conn.close()\n",
    indent + "            sehat = resp.status == 200 and (data.get('ok') is True or data.get('model_loaded') is True)\n",
    indent + "        except Exception:\n",
    indent + "            sehat = False\n",
    indent + "        ok = ok and sehat\n",
    indent + "    self._send_json(200 if ok else 503, {'ok': ok})\n",
]
hasil = "".join(lines[:start] + body + lines[end:])
compile(hasil, path, "exec")
with open(path, "w", encoding="utf-8") as fh:
    fh.write(hasil)
print(f"patch V2 terpasang baris {start+1}-{end}, sintaks lulus")
PY

python3 -m py_compile "$GW" || { cp -a "$BACKUP" "$GW"; gagal "py_compile gagal, file dipulihkan"; }
[ "${NO_RESTART:-0}" = "1" ] && { log "=== SELESAI (tanpa restart, mode uji) backup $BACKUP ==="; exit 0; }
"$SYSTEMCTL" restart "$SVC" || { cp -a "$BACKUP" "$GW"; "$SYSTEMCTL" restart "$SVC"; gagal "restart gateway gagal, backup dipulihkan"; }
if verifikasi; then
  log "=== SELESAI: health publik {\"ok\": true} saja, POST /search-corpus & /detect tanpa token 401, backup $BACKUP ==="
  exit 0
fi
log "verifikasi gagal, memulihkan backup"
cp -a "$BACKUP" "$GW"
"$SYSTEMCTL" restart "$SVC"
sleep 3
curl -s -m 10 "$BASE/health" || true; echo
gagal "health ringkas tidak terverifikasi; gateway dipulihkan"
