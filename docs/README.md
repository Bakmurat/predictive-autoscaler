# Documentation

| Page | For |
|---|---|
| [user-guide.md](user-guide.md) | **Start here.** The end-to-end User Guide: every feature, from a local try to Active scaling, monitoring, alerts, troubleshooting and uninstalling. |
| [getting-started.md](getting-started.md) | **The shortest way:** two images, one values file and one autoscaler, from Recommend to Active and back. |
| [predictive-scaling.md](predictive-scaling.md) | **Predictive scaling, step by step:** the same way with every choice explained: choosing the numbers, reading the status, the days after, failures, an HPA or KEDA that gets the forecast or goes, going back. |
| [gateways.md](gateways.md) | **No counter of your own?** The request rate from ingress-nginx, Traefik, Envoy Gateway or Linkerd: what to switch on, the query, and what it counts. |
| [workers.md](workers.md) | **No requests at all?** Applications that take their work from Kafka or RabbitMQ: what to switch on, the query, the numbers to choose, and what to expect. |
| [cpu.md](cpu.md) | **No counter at all, but an HPA on CPU?** The CPU that the pods use as the demand: when to take it, the autoscaler to copy, and what the forecast gives your HPA. |
| [concepts.md](concepts.md) | Components, how one scaling decision is made, units, the evidence ledger. |
| [configuration.md](configuration.md) | Every `PredictiveAutoscaler` field (and which ones are ignored), effective defaults, operator settings. |
| [coexistence.md](coexistence.md) | Running next to HPA/KEDA/VPA, the paused-KEDA fallback pattern, GitOps. |
| [helm.md](helm.md) | Installing with the Helm chart: required values, permissions, the CRD under Helm and Argo CD, network policies. |
| [legacy-engine.md](legacy-engine.md) | The older forecasting engine, `legacyLstm`, which trains a neural network for every autoscaler: its image, values, autoscaler, training and failures. Not needed for the default engine. |
| [upgrading.md](upgrading.md) | The steps of every upgrade, what changed in each version, and moving autoscalers from the legacy API group `autoscaler.example.com`. |
| [releasing.md](releasing.md) | Publishing a release (signed multi-arch images and the OCI Helm chart on GHCR), installing and verifying one. |
| [limitations.md](limitations.md) | What the current version does not do, most important first. |
| [RESEARCH-2026-09-22.md](RESEARCH-2026-09-22.md) | Literature review behind the design. |

Status: research prototype, tested only in test environments with generated load; no published performance figures.
