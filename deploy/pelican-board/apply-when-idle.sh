#!/usr/bin/env bash
set -euo pipefail

stage=/tmp/pelican-board-stage-tiles-30m
deadline=$(( $(date +%s) + 7200 ))

while (( $(date +%s) < deadline )); do
    now=$(date +%s)
    if curl -fsS --max-time 5 http://127.0.0.1:18743/pelican-test/api/public \
        | jq -e --argjson now "$now" '
            all(.targets[];
                (.running | not)
                and (((.next_run_at // "9999-01-01T00:00:00Z")
                      | sub("\\.[0-9]+Z$"; "Z")
                      | fromdateiso8601) > ($now + 120)))
        ' >/dev/null; then
        echo "safe window detected at $(date -u +%FT%TZ)"
        old=$(sha256sum /var/www/sub2api-pelican/index.html | cut -d ' ' -f 1)
        python3 "$stage/update-service.py"
        python3 "$stage/publish.py" publish "$stage" "$old"
        echo "tile benchmark and 30-minute schedule are live"
        exit 0
    fi
    sleep 15
done

echo "no safe idle window found in two hours; production was left unchanged" >&2
exit 1
