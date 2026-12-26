#!/usr/bin/env bash
# Banc jetable PostgreSQL + Palpo + MAS ; écrit la session du bot et le compte à mot de passe
# (issue #133) dans $WORK/env.
set -euo pipefail
ENGINE=${ENGINE:-docker}
WORK=${WORK:?répertoire de travail}
PG_PORT=${PG_PORT:-55432} PALPO_PORT=${PALPO_PORT:-58008} MAS_PORT=${MAS_PORT:-58080} MAS_HEALTH_PORT=${MAS_HEALTH_PORT:-58081}
PG_IMAGE=docker.io/pgvector/pgvector:pg17
PALPO_IMAGE=ghcr.io/palpo-im/palpo:v0.4.0
MAS_IMAGE=ghcr.io/element-hq/matrix-authentication-service:1.26.0
# Audit 2026-12-18, constat 6 : aucun secret lisible par les autres utilisateurs. Les fichiers lus par
# les conteneurs restent lisibles de leur uid (inconnu : rootless ou non) ; la protection est le
# répertoire parent en 700, qu'aucun autre utilisateur ne traverse.
umask 077
mkdir -p "$WORK"
chmod 700 "$WORK"
[ "$(stat -c %a "$WORK")" = 700 ] || { echo "$WORK doit être en mode 700" >&2; exit 1; }
mkdir -p "$WORK/mas" "$WORK/palpo"
rand() { openssl rand -hex 32; }
PG_PASSWORD=$(rand); MATRIX_SECRET=$(rand); NOVECTOR_PASSWORD=$(rand)

printf '%s' "$(rand)" > "$WORK/mas/encryption"
printf '%s' "$MATRIX_SECRET" > "$WORK/mas/matrix_secret"
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$WORK/mas/rsa_key" 2>/dev/null
cat > "$WORK/mas/config.yaml" <<YAML
http:
  public_base: "http://localhost:$MAS_PORT/"
  issuer: "http://localhost:$MAS_PORT/"
  listeners:
  - name: web
    resources: [{name: discovery}, {name: human}, {name: oauth}, {name: compat}, {name: assets}]
    binds: [{address: "127.0.0.1:$MAS_PORT"}]
  - name: internal
    resources: [{name: health}]
    binds: [{address: "127.0.0.1:$MAS_HEALTH_PORT"}]
database: {uri: "postgres://miryad:$PG_PASSWORD@127.0.0.1:$PG_PORT/mas"}
matrix: {kind: synapse, homeserver: localhost, endpoint: "http://127.0.0.1:$PALPO_PORT", secret_file: /etc/mas/encryption_dir/matrix_secret}
secrets:
  encryption_file: /etc/mas/encryption_dir/encryption
  keys: [{key_file: /etc/mas/encryption_dir/rsa_key}]
passwords: {enabled: true}
# Jetons de compatibilité rafraîchissables à 60 s (issue #133) ; sans effet sur le jeton du bot,
# qui n'expire pas (émis sans jeton de rafraîchissement).
experimental:
  compat_token_ttl: 60
email: {from: "mas <no-reply@localhost>", transport: blackhole}
YAML
chmod -R a+rX "$WORK/mas"

cat > "$WORK/palpo/palpo.toml" <<TOML
server_name = "localhost"
allow_registration = false
[[listeners]]
address = "127.0.0.1:$PALPO_PORT"
[db]
pool_size = 10
[storage]
backend = "fs"
root = "/tmp/media"
[well_known]
client = "http://localhost:$PALPO_PORT"
[delegated_auth]
enable = true
issuer = "http://localhost:$MAS_PORT/"
introspection_endpoint = "http://127.0.0.1:$MAS_PORT/oauth2/introspect"
TOML
chmod -R a+rX "$WORK/palpo"

# Secrets des conteneurs par --env-file en mode 600 (jamais par -e : visible dans /proc/<pid>/cmdline).
printf 'POSTGRES_USER=miryad\nPOSTGRES_PASSWORD=%s\nPOSTGRES_DB=miryad\n' "$PG_PASSWORD" > "$WORK/pg.env"
printf 'PALPO_DB__URL=postgres://miryad:%s@127.0.0.1:%s/palpo\nPALPO_ADMIN__MAS_SECRET=%s\n' "$PG_PASSWORD" "$PG_PORT" "$MATRIX_SECRET" > "$WORK/palpo.env"
chmod 600 "$WORK/pg.env" "$WORK/palpo.env"
$ENGINE run -d --name miryad-e2e-pg --network host --env-file "$WORK/pg.env" \
  $PG_IMAGE -c "port=$PG_PORT" -c listen_addresses=127.0.0.1 >/dev/null
for i in $(seq 90); do $ENGINE exec miryad-e2e-pg pg_isready -h 127.0.0.1 -p $PG_PORT -U miryad -d miryad >/dev/null 2>&1 && break; sleep 1; done
$ENGINE exec miryad-e2e-pg pg_isready -h 127.0.0.1 -p $PG_PORT -U miryad -d miryad >/dev/null
sleep 2
$ENGINE exec miryad-e2e-pg psql -h 127.0.0.1 -p $PG_PORT -U miryad -d miryad -qc "CREATE EXTENSION IF NOT EXISTS vector"
for db in palpo mas; do $ENGINE exec miryad-e2e-pg psql -h 127.0.0.1 -p $PG_PORT -U miryad -d miryad -qc "CREATE DATABASE $db"; done
# Base sans `vector`, rôle ordinaire : bancs du rattrapage (`embedding` FR-10), comme le job `banc-pg` de la CI.
$ENGINE exec miryad-e2e-pg psql -h 127.0.0.1 -p $PG_PORT -U miryad -d miryad -qc "CREATE ROLE novector LOGIN PASSWORD '$NOVECTOR_PASSWORD'"
$ENGINE exec miryad-e2e-pg psql -h 127.0.0.1 -p $PG_PORT -U miryad -d miryad -qc "CREATE DATABASE miryad_novector OWNER novector TEMPLATE template0"

$ENGINE run -d --name miryad-e2e-mas --network host -v "$WORK/mas:/etc/mas/encryption_dir:ro" -e MAS_CONFIG=/etc/mas/encryption_dir/config.yaml $MAS_IMAGE server >/dev/null
for i in $(seq 60); do curl -fs "http://127.0.0.1:$MAS_HEALTH_PORT/health" >/dev/null && break; sleep 1; done
curl -fs "http://127.0.0.1:$MAS_HEALTH_PORT/health" >/dev/null
$ENGINE run -d --name miryad-e2e-palpo --network host -v "$WORK/palpo/palpo.toml:/var/palpo/palpo.toml:ro" \
  --env-file "$WORK/palpo.env" $PALPO_IMAGE >/dev/null
for i in $(seq 60); do curl -fs "http://127.0.0.1:$PALPO_PORT/_matrix/client/versions" >/dev/null && break; sleep 1; done
curl -fs "http://127.0.0.1:$PALPO_PORT/_matrix/client/versions" >/dev/null

mas() { $ENGINE exec -e MAS_CONFIG=/etc/mas/encryption_dir/config.yaml miryad-e2e-mas mas-cli "$@" 2>&1; }
DEVICE=E2EBOT$(openssl rand -hex 4 | tr a-f A-F)
mas manage register-user --yes e2ebot >/dev/null
sleep 3
TOKEN=$(mas manage issue-compatibility-token e2ebot "$DEVICE" | grep -oE 'mct_[A-Za-z0-9_]+' | head -1)
[ -n "$TOKEN" ] || { echo "pas de jeton émis" >&2; exit 1; }
for i in $(seq 30); do curl -fs -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:$PALPO_PORT/_matrix/client/v3/account/whoami" >/dev/null && break; sleep 1; done
curl -fsS -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:$PALPO_PORT/_matrix/client/v3/account/whoami"; echo
ROOM=$(curl -fsS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"preset":"private_chat","name":"e2e","initial_state":[{"type":"m.room.encryption","state_key":"","content":{"algorithm":"m.megolm.v1.aes-sha2"}}]}' \
  "http://127.0.0.1:$PALPO_PORT/_matrix/client/v3/createRoom" | jq -er .room_id)

# Second compte, à mot de passe (issue #133) : le banc de renouvellement de session
# (`imported_session_is_refreshed`) s'en sert auprès de MAS.
PWD_USER=e2epwd$(openssl rand -hex 4)
PWD_PASSWORD=$(rand)
mas manage register-user --yes --password "$PWD_PASSWORD" --ignore-password-complexity "$PWD_USER" >/dev/null
{
  echo "export MIRYAD_MATRIX_HOMESERVER=http://127.0.0.1:$PALPO_PORT"
  echo "export MIRYAD_MATRIX_PASSPHRASE=$(rand)"
  echo "export MIRYAD_MATRIX_ROOM='$ROOM'"
  echo "export MIRYAD_MATRIX_SESSION='{\"user_id\":\"@e2ebot:localhost\",\"device_id\":\"$DEVICE\",\"access_token\":\"$TOKEN\"}'"
  echo "export MIRYAD_MATRIX_MAS_URL=http://127.0.0.1:$MAS_PORT"
  echo "export MIRYAD_MATRIX_PASSWORD_USER='$PWD_USER'"
  echo "export MIRYAD_MATRIX_PASSWORD='$PWD_PASSWORD'"
  echo "export MIRYAD_TEST_PG_URL=postgres://miryad:$PG_PASSWORD@127.0.0.1:$PG_PORT/miryad"
  echo "export MIRYAD_TEST_PG_NOVECTOR_URL=postgres://novector:$NOVECTOR_PASSWORD@127.0.0.1:$PG_PORT/miryad_novector"
} > "$WORK/env"
chmod 600 "$WORK/env"
echo "banc prêt : salon $ROOM"
