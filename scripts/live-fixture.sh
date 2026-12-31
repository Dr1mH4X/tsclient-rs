#!/usr/bin/env bash
# Relax the virtual-server antiflood of a throwaway TeamSpeak container so the
# live suite's rapid connections from one IP are not banned (error 3329).
# Mirrors the antiflood step of teamspeak-js scripts/ts3-fixture.sh.
#
#   scripts/live-fixture.sh ts3 <container>   # raw ServerQuery on 127.0.0.1:10011
#   scripts/live-fixture.sh ts6 <container>   # WebQuery on 127.0.0.1:10080
#
# TS3 logs in as serveradmin with $TS3_SERVERADMIN_PASSWORD; TS6 uses the api
# key it prints in its log on first start. Every reply is checked, so a run
# that could not relax the limit fails here instead of as a ban mid-suite.
set -euo pipefail

usage="usage: live-fixture.sh ts3|ts6 <container>"
family=${1:?$usage}
container=${2:?$usage}
antiflood="virtualserver_antiflood_points_needed_command_block=65000 virtualserver_antiflood_points_needed_ip_block=65000 virtualserver_antiflood_points_tick_reduce=65000"

case "$family" in
  ts3)
    password=${TS3_SERVERADMIN_PASSWORD:?TS3_SERVERADMIN_PASSWORD is required for ts3}
    exec 3<>/dev/tcp/127.0.0.1/10011
    printf 'login serveradmin %s\nuse 1\nserveredit %s\nquit\n' "$password" "$antiflood" >&3
    # The server closes the connection after `quit`.
    reply=$(timeout 10 cat <&3 || true)
    exec 3<&-
    ok=$(printf '%s\n' "$reply" | grep -c 'error id=0 msg=ok' || true)
    if printf '%s\n' "$reply" | grep -q 'error id=[1-9]' || [ "$ok" -lt 3 ]; then
      printf '%s\n' "$reply" >&2
      echo "antiflood not relaxed on ts3" >&2
      exit 1
    fi
    ;;
  ts6)
    key=$(docker logs "$container" 2>&1 | grep -o 'apikey= "[^"]*"' | head -1 | cut -d'"' -f2 || true)
    [ -n "$key" ] || { echo "no api key in the log of $container" >&2; exit 1; }
    query=$(printf '%s' "$antiflood" | tr ' ' '&')
    reply=$(curl -sS --max-time 10 -H "x-api-key: $key" "http://127.0.0.1:10080/1/serveredit?$query")
    # WebQuery answers HTTP 200 either way; only the status code in the body
    # says whether the command worked.
    if ! printf '%s' "$reply" | python3 -c 'import json, sys; sys.exit(json.load(sys.stdin)["status"]["code"] != 0)'; then
      printf '%s\n' "$reply" >&2
      echo "antiflood not relaxed on ts6" >&2
      exit 1
    fi
    ;;
  *)
    echo "$usage" >&2
    exit 2
    ;;
esac
echo "antiflood relaxed on $family"
