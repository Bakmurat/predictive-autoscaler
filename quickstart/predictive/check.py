"""Whether the predictive quickstart is where its script says: kubectl get pa,deploy -o json | check.py PHASE

recommend  both autoscalers measure the demand and calculate; nothing was scaled
released   as above, and web-forecast may use the forecast; web-reactive never does
active     both write replicas, no conflict
stopped    both are back in Recommend
Every condition must be about the autoscaler's current generation: an old status proves nothing."""
import json
import sys


def check(data, phase):
    pas = {x["metadata"]["name"]: x for x in data["items"] if x["kind"] == "PredictiveAutoscaler"}
    deploys = {x["metadata"]["name"]: x for x in data["items"] if x["kind"] == "Deployment"}
    assert sorted(pas) == sorted(deploys) == ["web-forecast", "web-reactive"], f"found {sorted(pas)}, {sorted(deploys)}"
    for name, pa in pas.items():
        st, gen = pa.get("status", {}), pa["metadata"]["generation"]
        cond = {c["type"]: c for c in st.get("conditions", [])}

        def holds(kind, value):
            c = cond.get(kind, {})
            assert c.get("observedGeneration") == gen and c.get("status") == value, \
                f"{name}: {kind} is {c.get('status')} ({c.get('reason')}: {c.get('message')}), wanted {value}"
        holds("Ready", "True")
        holds("TelemetryAvailable", "True")
        holds("ConflictDetected", "False")
        assert isinstance(st.get("calculatedReplicas"), int), f"{name}: nothing calculated yet"
        active = phase == "active"
        assert st.get("mode") == ("Active" if active else "Recommend"), f"{name}: mode {st.get('mode')}"
        holds("ScalingActive", "True" if active else "False")
        if phase in ("recommend", "released"):
            assert deploys[name]["spec"]["replicas"] == 1, f"{name}: Recommend changed the replica count"
        central = st.get("centralForecast")
        if name == "web-reactive":
            assert central is None, "web-reactive must not use a forecast"
        elif phase in ("released", "active"):
            assert central and central["inUse"], f"{name}: the forecast is not in use: {central and central['reason']}: {central and central.get('message')}"


if __name__ == "__main__":
    try:
        check(json.load(sys.stdin), sys.argv[1])
    except (AssertionError, KeyError, ValueError) as exc:
        print(f"waiting for {sys.argv[1]}: {exc}", file=sys.stderr)
        sys.exit(1)
