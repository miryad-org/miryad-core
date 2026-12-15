#!/usr/bin/env bash
# Tests qui n'exigent que PostgreSQL (MIRYAD_TEST_PG_URL posée, extension vector dans public).
# Liste unique, appelée par le job banc-pg de ci.yml et par e2e.yml (workflows.sdd, amendement 2026-12-14).
# Usage : pg-tests.sh <arguments de features cargo>, p. ex. pg-tests.sh --all-features
set -euo pipefail
: "${MIRYAD_TEST_PG_URL:?MIRYAD_TEST_PG_URL absente}"
features=("$@")
total=0
# Tous les tests #[ignore] de la bibliothèque n'exigent que PostgreSQL : on les joue tous, sans liste
# de modules à tenir (workflows.sdd, amendement 2026-12-14). Seul écarté : un échec amont connu.
echo "=== tests --ignored de la bibliothèque ==="
if out=$(cargo test "${features[@]}" --lib -- --ignored --skip test_save_inbound_group_session_from_old_backup 2>&1); then status=0; else status=1; fi
echo "$out"
n=$(printf '%s\n' "$out" | awk '/test result:/ { for (i = 1; i <= NF; i++) if ($i == "passed;") s += $(i - 1) } END { print s + 0 }')
echo "=== tests --ignored : $n test(s) passé(s) ==="
total=$((total + n))
if [ "$status" -ne 0 ]; then echo "course des tests --ignored en échec" ; exit 1 ; fi
# Lot 7, case Q3 (amendement 2026-12-04), étendu par la case W7 de la vague 1 de DEC-4
# (2026-12-05) : ces tests choisissent PostgreSQL quand MIRYAD_TEST_PG_URL est posée
# (crate::test_pg::test_db, et sa copie locale dans les tests d'intégration) ; courses
# sans --ignored, une par ligne, additives.
for course in \
  "--lib lymaille::" \
  "--lib feeds::" \
  "--lib notifications::" \
  "--lib embedding::" \
  "--lib matrix::" \
  "--lib triggers::" \
  "--no-fail-fast --test notifications_rest --test notifications_mcp --test feeds_mcp --test events_dispatch" \
  "--test events_dispatch -- --ignored"
do
  echo "=== course : $course (sans --ignored) ==="
  # shellcheck disable=SC2086 # découpage voulu des arguments de la course
  if out=$(cargo test "${features[@]}" $course 2>&1); then status=0; else status=1; fi
  echo "$out"
  n=$(printf '%s\n' "$out" | awk '/test result:/ { for (i = 1; i <= NF; i++) if ($i == "passed;") s += $(i - 1) } END { print s + 0 }')
  echo "=== $course : $n test(s) passé(s) ==="
  total=$((total + n))
  if [ "$status" -ne 0 ]; then echo "course $course en échec" ; exit 1 ; fi
done
echo "total des tests passés sur le banc : $total"
if [ "$total" -eq 0 ]; then
  echo "aucun test exécuté sur le banc PostgreSQL : le job échoue"
  exit 1
fi
