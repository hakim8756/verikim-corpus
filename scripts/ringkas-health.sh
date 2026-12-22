#!/bin/bash
# Ringkas health publik gateway VeriKim jadi {"ok": true/false} saja.
# Idempoten, backup + rollback otomatis bila verifikasi gagal.
# Hanya restart verikim-gateway; mesin plagiasi/AI tidak disentuh.
set -u
GW="${GW:-/opt/verikim/gateway.py}"
SVC="${SVC:-verikim-gateway}"
BASE="${BASE:-http://127.0.0.1:8080}"
STAMP="$(date +%Y%m%d-%H%M%S)"
BACKUP="${GW}.bak-health-${STAMP}"
log(){ echo "[$(date '+%F %T')] $*"; }
gagal(){ log "GAGAL: $*"; exit 1; }

[ -f "$GW" ] || gagal "gateway tidak ditemukan di $GW"

cek_health(){ # sukses bila body persis {"ok": true} (spasi bebas) dan HTTP 200
  local out code body
  out="$(curl -s -m 10 -w $'\n%{http_code}' "$BASE/health" 2>/dev/null)" || return 1
  code="${out##*$'\n'}"; body="${out%$'\n'*}"
  [ "$code" = "200" ] || return 1
  python3 -c 'import json,sys; d=json.loads(sys.argv[1]); sys.exit(0 if d=={"ok":True} else 1)' "$body" 2>/dev/null
}
cek_401(){ # $1=path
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
  return 0
}

if grep -q 'HEALTH-RINGKAS-V1' "$GW"; then
  log "patch health ringkas sudah terpasang, verifikasi saja"
  verifikasi || gagal "patch sudah ada tetapi verifikasi gagal; periksa journalctl -u $SVC -n 50"
  log "=== SELESAI (idempoten): health publik {\"ok\": true}, POST /search-corpus & /detect tanpa token 401 ==="
  exit 0
fi

# Gerbang awal: health lama harus sehat (ok true) sebelum mengubah apa pun.
awal="$(curl -s -m 10 "$BASE/health" 2>/dev/null)" || gagal "health awal tidak merespons, tidak ada yang diubah"
python3 -c 'import json,sys; d=json.loads(sys.argv[1]); sys.exit(0 if d.get("ok") is True else 1)' "$awal" \
  || gagal "health awal tidak ok, tidak ada yang diubah: $awal"
log "health awal ok (detail lama akan diringkas)"

cp -a "$GW" "$BACKUP" || gagal "gagal membuat backup"
log "backup: $BACKUP"

python3 - "$GW" <<'PY' || { cp -a "$BACKUP" "$GW"; gagal "patch gagal ditulis, file dipulihkan"; }
import re, sys
path = sys.argv[1]
src = open(path).read()
baru = '''    def _health(self):  # HEALTH-RINGKAS-V1
        ok = True
        for host, port in (PLAGIASI, AI):
            try:
                conn = http.client.HTTPConnection(host, port, timeout=10)
                conn.request("GET", "/health")
                resp = conn.getresponse()
                data = json.loads(resp.read().decode() or "{}")
                conn.close()
                sehat = resp.status == 200 and (data.get("ok") is True or data.get("model_loaded") is True)
            except Exception:
                sehat = False
            ok = ok and sehat
        self._send_json(200 if ok else 503, {"ok": ok})
'''
pola = re.compile(r'(?ms)^    def _health\(self\):\n(?:.*\n)*?(?=    def )')
hasil, n = pola.subn(baru, src, count=1)
if n != 1:
    print("anchor _health tidak ditemukan tepat 1x", file=sys.stderr); sys.exit(1)
compile(hasil, path, "exec")
open(path, "w").write(hasil)
print("patch terpasang, sintaks lulus")
PY

python3 -m py_compile "$GW" || { cp -a "$BACKUP" "$GW"; gagal "py_compile gagal, file dipulihkan"; }
systemctl restart "$SVC" || { cp -a "$BACKUP" "$GW"; systemctl restart "$SVC"; gagal "restart gateway gagal, backup dipulihkan"; }

if verifikasi; then
  log "=== SELESAI: health publik {\"ok\": true} saja, POST /search-corpus & /detect tanpa token 401, backup $BACKUP ==="
  exit 0
fi
log "verifikasi gagal, memulihkan backup"
cp -a "$BACKUP" "$GW"
systemctl restart "$SVC"
sleep 3
curl -s -m 10 "$BASE/health" || true; echo
gagal "health ringkas tidak terverifikasi; gateway dipulihkan ke versi sebelumnya"
