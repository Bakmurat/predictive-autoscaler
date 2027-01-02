# Releasing

A release is a version tag `vX.Y.Z` on `main`. The `release` workflow (`.github/workflows/release.yml`) then publishes:

| Artifact | Where | Platforms |
|---|---|---|
| operator image | `ghcr.io/bakmurat/predictive-autoscaler-operator:X.Y.Z` | linux/amd64, linux/arm64 |
| forecaster image, engine `legacyLstm` (and its trainer) | `ghcr.io/bakmurat/predictive-autoscaler-ml-api:X.Y.Z` | linux/amd64, linux/arm64 |
| forecaster image, engine `statistical` | `ghcr.io/bakmurat/predictive-autoscaler-forecaster-statistical:X.Y.Z` | linux/amd64, linux/arm64 |
| Helm chart | `oci://ghcr.io/bakmurat/charts/predictive-autoscaler`, version `X.Y.Z` | — |

Each image carries an SBOM and SLSA provenance. The images and the chart are signed keyless with cosign; the signing
identity is this repository's `release` workflow at that exact tag. Before anything is pushed, the workflow requires:
- the tag equals the chart's version and appVersion;
- the tagged commit is on `main`, and every required CI check passed on it;
- the packaged chart's default images are this release's images, rendered once for each `forecaster.engine`;
- none of the artifacts exists yet (versions are immutable).
Each run uploads a `release-inventory-X.Y.Z` artifact (version, source commit, image and chart digests).

## Before the first release (once)
- Add repository rulesets for tags `v*`: only the maintainer may create one, and nobody may change or delete one. They
  must be in place **before the first tag is pushed**, because a workflow cannot protect its own tags.
- The four packages on GHCR need nothing: made by the workflow of a public repository, they were public at once. Look all the
  same whether they can be pulled without a login.

## Steps
1. Set `version` and `appVersion` in `charts/predictive-autoscaler/Chart.yaml` to `X.Y.Z` (the workflow refuses a tag
   that differs from either), update `docs/upgrading.md`, and merge to `main` with every CI check green (the workflow
   checks them on the tagged commit itself).

   The commands in `docs/getting-started.md`, `docs/helm.md`, `docs/hpa-on-cpu.md`, `docs/legacy-engine.md`,
   `docs/predictive-scaling.md`, `docs/upgrading.md` and `docs/user-guide.md` name the version: change it there, too. A test compares it with the chart's.
   So does another one with `VERSION` in `ml-engine/api/statistical.py`, which the forecasting service answers in `/health`.
   What an upgrade needs from the reader stands in `docs/upgrading.md`.
2. Optional dry run: run the `release` workflow by hand with `version: X.Y.Z`. It runs the gate, builds the three images
   and checks the packaged chart, and pushes nothing.
3. Look for known vulnerabilities in what the images contain. The Go of `k8s-operator/Dockerfile` has to be a version that still
   gets security fixes (the two newest minor versions do), and the same one as in `.github/workflows/ci.yml`:

   ```bash
   (cd k8s-operator && go run golang.org/x/vuln/cmd/govulncheck@latest .)
   pipx run pip-audit --no-deps -r ml-engine/requirements-statistical.txt
   ```
4. Tag and push: `git tag -a vX.Y.Z -m "vX.Y.Z" && git push origin vX.Y.Z` (with `-s` in place of `-a` if you have a key to sign it).
5. When the packages can be pulled, install the release on a cluster of its own as `docs/getting-started.md` says. Then publish it in the list
   of releases, to which the guides lead, with the inventory of the run. Name a folder for it: without one some versions of `gh`
   refuse to write the file.

   ```bash
   gh run download <run> -n release-inventory-X.Y.Z -D inventory
   gh release create vX.Y.Z --verify-tag --title vX.Y.Z --notes-file <notes> inventory/release-inventory-X.Y.Z.json
   ```
6. If a release fails half-way (for example one image pushed), that version is **abandoned**: never delete its packages
   to reuse the number, and never rerun it (the preflight refuses). Fix the cause and release the next patch version.

## Installing a release
```bash
helm upgrade --install pa oci://ghcr.io/bakmurat/charts/predictive-autoscaler --version X.Y.Z \
  -n predictive-autoscaler --create-namespace -f my-values.yaml
```

## Verifying a release
```bash
cosign verify ghcr.io/bakmurat/predictive-autoscaler-operator@sha256:<digest from the inventory> \
  --certificate-identity 'https://github.com/Bakmurat/predictive-autoscaler/.github/workflows/release.yml@refs/tags/vX.Y.Z' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```
The same command verifies both forecaster images and the chart (`ghcr.io/bakmurat/charts/predictive-autoscaler@sha256:…`).
To pin an installation to the verified chart, install by digest:
`helm upgrade --install pa oci://ghcr.io/bakmurat/charts/predictive-autoscaler@sha256:<chart digest> -n predictive-autoscaler -f my-values.yaml`.
