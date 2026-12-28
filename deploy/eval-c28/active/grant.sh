#!/usr/bin/env bash
# The operator may scale the one Deployment of permission.yaml until END, and no longer:
#     grant.sh KUBECONFIG CONTEXT END              END is a time in UTC, e.g. 2027-01-09T00:25:00Z
# Every step is made only when the one before it has succeeded, and the permission comes last: not while a RoleBinding names its Role
# already (its subject would get the right with the Role), and not before the time of the Job runs and ends at END.
# It says nothing about what else the operator may write: permissions.py does, before this and after it.
set -euo pipefail
H="$(cd "$(dirname "$0")" && pwd)" FILE="${1:?KUBECONFIG}" CONTEXT="${2:?CONTEXT}"; END="$(date -u -d "${3:?END}" +%s)"; UNTIL="$(date -u -d "@$END" +%FT%TZ)"
k() { kubectl --kubeconfig "$FILE" --context "$CONTEXT" --request-timeout=20s -n demo "$@"; }
no() { echo "$*" >&2; exit 1; }
trap '[ $? = 0 ] || echo "NOT FINISHED, and the permission may be there. To take it away: kubectl --kubeconfig $FILE --context $CONTEXT -n demo delete rolebinding,job pa-demo-active" >&2' EXIT

others="$(k get rolebinding -o jsonpath='{range .items[?(@.roleRef.name=="pa-demo-active")]}{.metadata.name}{" "}{end}')"
[ -z "$others" ] || no "a RoleBinding names the Role pa-demo-active already: $others"
uid="$(sed "s/@@SECONDS@@/$((END - $(date +%s)))/; s/@@UNTIL@@/$UNTIL/" "$H/job.yaml" | k create -f - -o jsonpath='{.metadata.uid}')"
for i in $(seq 30); do
  now="$(k get job pa-demo-active -o jsonpath='{.metadata.uid} {.status.startTime} {.spec.activeDeadlineSeconds}')"
  [[ "$now" =~ ^"$uid"\ ([0-9TZ:-]{20})\ ([0-9]{1,9})$ ]] && break
  [ "$i" -lt 30 ] || no "the time of the Job does not run, or it is another Job: '$now'"
  sleep 1
done
late=$(($(date -u -d "${BASH_REMATCH[1]}" +%s) + BASH_REMATCH[2] - END))
[ "${late#-}" -le 120 ] || no "the Job ends $late s after $UNTIL"
sed "s/@@UID@@/$uid/g" "$H/permission.yaml" | k create -f -
echo "the permission is there. It ends at $UNTIL. Keep this time: the Job in the cluster can be changed"
