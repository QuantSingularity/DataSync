#!/usr/bin/env sh
# Creates .env if it is missing and gives it an API_KEY if it has none.
set -eu
cd "$(dirname "$0")/.."

if [ ! -f .env ]; then
  cp .env.example .env
  echo "Created .env from .env.example (USE_MOCK_FEEDS=true - no provider keys needed)"
fi

if ! grep -q '^API_KEY=.' .env; then
  key=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
  if grep -q '^API_KEY=' .env; then
    sed "s/^API_KEY=.*/API_KEY=${key}/" .env >.env.tmp
    cat .env.tmp >.env
    rm .env.tmp
  else
    printf 'API_KEY=%s\n' "$key" >>.env
  fi
  echo "Generated API_KEY in .env. Send it in the X-API-Key header."
fi
