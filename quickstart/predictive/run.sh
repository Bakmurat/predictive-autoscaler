# The predictive part of quickstart/kind.sh (sourced by it, never run alone): two copies of one application get the same
# requests; one may scale on the forecast. Uses the caller's k, h, log, wait_for, guard, ROOT, STATE and NS.
P="$ROOT/quickstart/predictive"
APPS="web-forecast web-reactive"

p_render() { python3 - "$P/$1" "$FORECASTER_IMAGE" "$(cat "$STATE/phase")" <<'PY'
import pathlib, re, sys
assert re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._:/-]*:[a-zA-Z0-9_][a-zA-Z0-9_.-]*", sys.argv[2]), "invalid image"
print(pathlib.Path(sys.argv[1]).read_text().replace("pa-quickstart/forecaster:dev", sys.argv[2]).replace("@@PHASE@@", sys.argv[3]))
PY
}
p_check() { k -n demo get pa,deploy -o json | python3 "$P/check.py" "$@"; }

p_install() {
  # The first wave starts 14 minutes from now: time to install, to look at the recommendations and to switch to Active.
  echo $(( ($(date +%s) + 840) % 1800 )) > "$STATE/phase"
  k create namespace monitoring; k create namespace demo
  k -n demo create configmap demo-scripts --from-file="$P/app.py"
  k -n monitoring create configmap demo-scripts --from-file="$P/demand.py" --from-file="$P/traffic.py" --from-file="$P/report.py"
  p_render backend.yaml | k apply -f -
  p_render workload.yaml | k apply -f -
  wait_for 300 "metrics store ready" k -n monitoring rollout status deploy/vm --timeout=5s
  for a in $APPS; do wait_for 240 "$a ready" k -n demo rollout status "deploy/$a" --timeout=5s; done
  p_live() { k -n monitoring logs deploy/traffic | grep -q 'live traffic starts'; }
  wait_for 300 "nine generated days of history imported, live traffic started" p_live
  api_ep="$(k get endpointslices -n default kubernetes -o jsonpath='{.endpoints[0].addresses[0]}')"
  api_port="$(k get endpointslices -n default kubernetes -o jsonpath='{.ports[0].port}')"
  python3 - "$OPERATOR_IMAGE" "$FORECASTER_IMAGE" "$api_ep" "$api_port" > "$STATE/values.json" <<'PY'
import json, sys
def image(value):
    repository, tag = value.rsplit(":", 1)
    return {"repository": repository, "tag": tag}
print(json.dumps({
    "images": {"operator": image(sys.argv[1]), "statisticalForecaster": image(sys.argv[2]), "pullPolicy": "Never"},
    "prometheus": {"url": "http://vm.monitoring.svc:8428"},
    "operator": {"watchNamespaces": ["demo"], "useCentralForecast": True},
    "forecaster": {"engine": "statistical"},
    "networkPolicy": {"kubeAPI": {"cidrs": [sys.argv[3] + "/32"], "ports": [int(sys.argv[4])]},
                      "prometheus": {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "monitoring"}},
                                     "podSelector": {"matchLabels": {"app": "vm"}}, "ports": [8428]}}}, indent=1))
PY
  h install pa "$ROOT/charts/predictive-autoscaler" -n "$NS" --create-namespace -f "$STATE/values.json" --wait --timeout 6m
  k apply -f "$P/autoscalers.yaml"
  wait_for 300 "both autoscalers measure the demand and recommend; no replica was changed" p_check recommend
  wait_for 300 "the history's evidence is in and the forecast may be used" p_check released
  p_status
  log "Ready. Switch both to Active with: quickstart/kind.sh active   then watch a wave with: quickstart/kind.sh compare"
}

p_status() {
  k -n demo get pa,deploy
  k -n demo get pa web-forecast -o jsonpath='{"Forecast: "}{.status.centralForecast.reason}{", in use: "}{.status.centralForecast.inUse}{"\n  "}{.status.centralForecast.message}{"\nReplay of the history: "}{.status.centralForecast.history.summary}{"\n"}'
  log "Private kubeconfig: $KCFG; context: kind-$CLUSTER"
}

p_active() {
  for a in $APPS; do k -n demo patch pa "$a" --type merge -p '{"spec":{"mode":"Active"}}'; done
  wait_for 300 "both autoscalers scale their application" p_check active
  date +%s > "$STATE/active-since"
  p_status; p_compare
}

p_stop() {
  for a in $APPS; do k -n demo patch pa "$a" --type merge -p '{"spec":{"mode":"Recommend"}}'; done
  wait_for 180 "both autoscalers have stopped writing replicas" p_check stopped
  p_status
}

p_compare() {
  [ -f "$STATE/active-since" ] || { log "Nothing to compare yet: run quickstart/kind.sh active first."; return "$CHECK"; }
  p_report() { k -n monitoring exec deploy/traffic -- python3 /demo/report.py "$(cat "$STATE/active-since")" "$@"; }
  [ "$CHECK" = 0 ] || wait_for 2100 "with the forecast enough pods by the end of the ramp, more at its beginning, and fewer requests suffered" p_report --check
  p_report
}
