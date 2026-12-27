#!/usr/bin/env bash
# The GlideFS metadata database (Firestore MetaStore backend), as production runs it. Idempotent: a second run changes nothing it does not have to.
# Usage: up.sh <project> <database> <location>     (the location of the pool's bucket: us-west1)
# Native mode, deletion protection ON (the startup check refuses a database without it), point-in-time recovery ON, no TTL policy. The nodes' service
# account needs roles/datastore.user. Then, once per pool: `glidefs metastore pair -c <config>`.
set -euo pipefail
P=${1:?usage: up.sh <project> <database> <location>}; D=${2:?database}; L=${3:?location}
if ! gcloud firestore databases describe --project="$P" --database="$D" >/dev/null 2>&1; then
  gcloud firestore databases create --project="$P" --database="$D" --location="$L" --type=firestore-native --delete-protection --enable-pitr >/dev/null
fi
# converge the settings of a database that already existed
gcloud firestore databases update --project="$P" --database="$D" --delete-protection --enable-pitr >/dev/null
gcloud firestore databases describe --project="$P" --database="$D" --format='yaml(name,uid,type,locationId,deleteProtectionState,pointInTimeRecoveryEnablement)'
