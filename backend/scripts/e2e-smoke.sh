#!/usr/bin/env bash
# Drive the running compose stack through register → create-match → submit → confirm.
# Requires hoopctl on PATH (or use `go run ./cmd/hoopctl`).
set -euo pipefail

HOOPCTL=${HOOPCTL:-"go run ./cmd/hoopctl"}
TS=$(date +%s)
A_EMAIL="alice-${TS}@hoopmatch.test"
B_EMAIL="bob-${TS}@hoopmatch.test"
PASSWORD="longpassword"

A_TOKENFILE=$(mktemp)
B_TOKENFILE=$(mktemp)
trap 'rm -f "$A_TOKENFILE" "$B_TOKENFILE"' EXIT

echo "==> register Alice"
$HOOPCTL --token-file "$A_TOKENFILE" register --email "$A_EMAIL" --password "$PASSWORD" --name Alice

echo "==> register Bob"
$HOOPCTL --token-file "$B_TOKENFILE" register --email "$B_EMAIL" --password "$PASSWORD" --name Bob

echo "==> Alice creates a 1v1 match"
CREATE_OUT=$($HOOPCTL --token-file "$A_TOKENFILE" match create --format 1v1)
MATCH_ID=$(echo "$CREATE_OUT" | grep -oE '"match_id":"[^"]+"' | sed -E 's/.*"([^"]+)"/\1/')
echo "match_id=$MATCH_ID"

echo "==> Bob joins"
$HOOPCTL --token-file "$B_TOKENFILE" match join --match-id "$MATCH_ID"

echo "==> Alice submits 21-15"
$HOOPCTL --token-file "$A_TOKENFILE" match submit --match-id "$MATCH_ID" --a 21 --b 15

echo "==> Bob confirms"
$HOOPCTL --token-file "$B_TOKENFILE" match confirm --match-id "$MATCH_ID"

echo "==> done"
