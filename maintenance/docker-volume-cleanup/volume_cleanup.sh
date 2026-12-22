#!/usr/bin/env bash
# Remove dangling anonymous Docker volumes in batches, with progress.
# Safe to stop (Ctrl+C); Docker refuses to remove any volume that is in use.
BATCH=${1:-20000}
ERR="$HOME/volume_cleanup_errors.log"
prev=-1
while true; do
  ids=$(docker volume ls -qf dangling=true | grep -E '^[0-9a-f]{64}$')
  n=$(printf '%s\n' "$ids" | grep -c .)
  echo "$(date '+%F %T') dangling anonymous volumes: $n"
  [ "$n" -eq 0 ] && break
  # stop if the last pass removed nothing, so volumes that can't be removed don't loop forever
  if [ "$n" -eq "$prev" ]; then
    echo "$(date '+%F %T') no progress; $n volume(s) could not be removed, see $ERR"
    break
  fi
  prev=$n
  printf '%s\n' "$ids" | head -n "$BATCH" | xargs -r -n 200 docker volume rm > /dev/null 2>> "$ERR"
done
echo "$(date '+%F %T') done"
