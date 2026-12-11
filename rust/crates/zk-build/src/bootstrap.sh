set -eu
ordinal="${HOSTNAME##*-}"
case "$ordinal" in
  ''|*[!0-9]*) echo "invalid pod ordinal: $HOSTNAME" >&2; exit 1 ;;
esac
MYID=$((ordinal + 1))
if [ -f /data/myid ]; then
  existing="$(cat /data/myid)"
  if [ "$existing" != "$MYID" ]; then
    echo "data volume myid $existing does not match pod ordinal $MYID; refusing to overwrite" >&2
    exit 1
  fi
fi
printf '%s\n' "$MYID" > /data/myid

# ZooKeeper writes the next/versioned dynamic config next to the *static* config
# file and rewrites the static file's dynamicConfigFile pointer. Keep that directory
# on the data PVC so it survives pod restarts.
#
# A PVC can be reused after a scale-down removed this member. The authoritative
# local config is the file referenced by dynamicConfigFile=, which may be a
# versioned file. If it does not contain our own server id, reset both files from
# the operator-rendered seed (which reflects the current ensemble membership).
mkdir -p /data/conf
RESET=0
ACTIVE_DYN=""
if [ -f /data/conf/zoo.cfg ]; then
  ACTIVE_DYN="$(sed -n 's/^dynamicConfigFile=//p' /data/conf/zoo.cfg | tail -n 1)"
fi
if [ -z "$ACTIVE_DYN" ] || [ ! -f "$ACTIVE_DYN" ]; then
  RESET=1
elif ! grep -q "^server\.${MYID}=" "$ACTIVE_DYN"; then
  RESET=1
fi

SEED=/config/zoo.cfg.dynamic.seed
if [ -f /config/join-id ] && [ "$(cat /config/join-id)" = "$MYID" ]; then
  base="$(cat /config/join-version)"
  local_version="${ACTIVE_DYN##*.}"
  case "$local_version" in
    ''|*[!0123456789abcdefABCDEF]*) local_version=0 ;;
  esac
  if [ "$((0x$local_version))" -le "$((0x$base))" ]; then
    SEED=/config/zoo.cfg.dynamic.join
    RESET=1
  fi
fi
if [ -f /config/recovery-required ] && [ "$(cat /config/recovery-required)" = "true" ] && [ "$RESET" = "1" ]; then
  echo "recovery requires an existing dynamic configuration on the data volume; refusing to bootstrap a new ensemble" >&2
  exit 1
fi
if [ "$RESET" = "1" ]; then
  cp /static-config/zoo.cfg /data/conf/zoo.cfg
  cp "$SEED" /data/zoo.cfg.dynamic
  rm -f /data/conf/zoo.cfg.dynamic.*
elif [ ! -f /data/conf/zoo.cfg ]; then
  cp /static-config/zoo.cfg /data/conf/zoo.cfg
else
  dyn_line="$(grep '^dynamicConfigFile=' /data/conf/zoo.cfg || true)"
  grep -v '^dynamicConfigFile=' /static-config/zoo.cfg > /data/conf/zoo.cfg.new
  if [ -n "$dyn_line" ]; then
    printf '%s\n' "$dyn_line" >> /data/conf/zoo.cfg.new
  fi
  mv /data/conf/zoo.cfg.new /data/conf/zoo.cfg
fi
cp /static-config/logback.xml /data/conf/logback.xml