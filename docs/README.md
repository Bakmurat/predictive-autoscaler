# Documentation

| Page | For |
|---|---|
| [user-guide.md](user-guide.md) | **Start here.** The end-to-end User Guide: every feature, from a local try to Active scaling, monitoring, alerts, troubleshooting and uninstalling. |
| [predictive-scaling.md](predictive-scaling.md) | **Predictive scaling, step by step:** from nothing to pods that are there before the daily rise, with the statistical engine (no training): choosing the numbers, a complete values file and autoscaler, reading the status, going back. |
| [getting-started.md](getting-started.md) | Build, install and uninstall the current version from source. |
| [concepts.md](concepts.md) | Components, how one scaling decision is made, units, the evidence ledger. |
| [configuration.md](configuration.md) | Every `PredictiveAutoscaler` field (and which ones are ignored), effective defaults, operator settings. |
| [coexistence.md](coexistence.md) | Running next to HPA/KEDA/VPA, the paused-KEDA fallback pattern, GitOps. |
| [helm.md](helm.md) | Installing with the Helm chart: required values, permissions, the CRD under Helm and Argo CD, network policies. |
| [upgrading.md](upgrading.md) | The steps of every upgrade, what changed in each version, and moving autoscalers from the legacy API group `autoscaler.example.com`. |
| [releasing.md](releasing.md) | Publishing a release (signed multi-arch images and the OCI Helm chart on GHCR), installing and verifying one. |
| [limitations.md](limitations.md) | What the current version does not do, most important first. |
| [RESEARCH-2026-09-22.md](RESEARCH-2026-09-22.md) | Literature review behind the design. |

Status: research prototype, tested only in test environments with generated load; no published performance figures.
