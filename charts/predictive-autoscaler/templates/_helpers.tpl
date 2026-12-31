{{/* Names are capped at 40 characters, so "<fullname>-train-<target>" stays within a CronJob's 52. */}}
{{- define "pa.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 40 | trimSuffix "-" -}}
{{- end -}}

{{- define "pa.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 40 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 40 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 40 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "pa.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
app.kubernetes.io/name: {{ include "pa.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/* Selector labels for one component: include "pa.selector" (list . "operator") */}}
{{- define "pa.selector" -}}
{{- $ := index . 0 -}}
app.kubernetes.io/name: {{ include "pa.name" $ }}
app.kubernetes.io/instance: {{ $.Release.Name }}
app.kubernetes.io/component: {{ index . 1 }}
{{- end -}}

{{/* An image reference, the digest preferred: include "pa.image" (list . .Values.images.operator) */}}
{{- define "pa.image" -}}
{{- $ := index . 0 -}}
{{- $img := index . 1 -}}
{{- if $img.digest -}}
{{- printf "%s@%s" $img.repository $img.digest -}}
{{- else -}}
{{- printf "%s:%s" $img.repository (default $.Chart.AppVersion $img.tag) -}}
{{- end -}}
{{- end -}}

{{- define "pa.forecasterPort" -}}
{{- ternary 8443 8000 .Values.forecaster.auth.enabled -}}
{{- end -}}

{{- define "pa.forecasterURL" -}}
{{- $scheme := ternary "https" "http" .Values.forecaster.auth.enabled -}}
{{- with .Values.operator.forecasterAddress -}}
{{- $host := index (splitList ":" .) 0 -}}
{{- if and $.Values.forecaster.auth.enabled (not (has $host $.Values.forecaster.tls.extraDNSNames)) -}}
{{- fail (printf "operator.forecasterAddress host %q must be in forecaster.tls.extraDNSNames (certificate verification stays on)" $host) -}}
{{- end -}}
{{- printf "%s://%s" $scheme . -}}
{{- else -}}
{{- printf "%s://%s-forecaster.%s.svc:%s" $scheme (include "pa.fullname" .) .Release.Namespace (include "pa.forecasterPort" .) -}}
{{- end -}}
{{- end -}}

{{- define "pa.forecasterTLSSecret" -}}
{{- if eq .Values.forecaster.tls.source "existingSecret" -}}
{{- required "forecaster.tls.existingSecret is required with tls.source existingSecret" .Values.forecaster.tls.existingSecret -}}
{{- else -}}
{{- printf "%s-forecaster-tls" (include "pa.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "pa.operatorSubject" -}}
{{- printf "system:serviceaccount:%s:%s-operator" .Release.Namespace (include "pa.fullname" .) -}}
{{- end -}}

{{- define "pa.stateClaim" -}}
{{- default (printf "%s-forecast-state" (include "pa.fullname" .)) .Values.forecaster.statistical.persistence.existingClaim -}}
{{- end -}}

{{/* The engine of the forecasting service, for every template. Helm takes a key without a value away (engine: null, or engine:
     with nothing behind it), so a template does not see it. It means the default of values.yaml. (The schema sees it, and
     refuses it, only among the values that --reuse-values keeps.) */}}
{{- define "pa.engine" -}}
{{- .Values.forecaster.engine | default "statistical" -}}
{{- end -}}

{{- define "pa.statistical" -}}
{{- if eq (include "pa.engine" .) "statistical" }}true{{ end -}}
{{- end -}}

{{/* "true" when a lab qualification is mounted (C2.8 lab evaluation only); it exists only for the statistical engine. */}}
{{- define "pa.labQualification" -}}
{{- if .Values.forecaster.statistical.labQualification.configMap -}}
{{- if not (include "pa.statistical" .) }}{{ fail "forecaster.statistical.labQualification needs forecaster.engine: statistical" }}{{ end -}}
{{- if not .Values.images.statisticalForecaster.digest }}{{ fail "forecaster.statistical.labQualification needs images.statisticalForecaster.digest (the evaluation image the qualification names)" }}{{ end -}}
true
{{- end -}}
{{- end -}}

{{/*
"true" when a demonstration qualification and its contract are mounted (a scoped live demonstration only: not a
release and not an evaluation qualification); it exists only for the statistical engine, only with the image pinned by
digest, and never beside a lab qualification.
*/}}
{{- define "pa.demonstrationQualification" -}}
{{- if .Values.forecaster.statistical.demonstrationQualification.configMap -}}
{{- if .Values.forecaster.statistical.labQualification.configMap }}{{ fail "forecaster.statistical.demonstrationQualification and forecaster.statistical.labQualification are both set: at most one of the two documents" }}{{ end -}}
{{- if not (include "pa.statistical" .) }}{{ fail "forecaster.statistical.demonstrationQualification needs forecaster.engine: statistical" }}{{ end -}}
{{- if not .Values.images.statisticalForecaster.digest }}{{ fail "forecaster.statistical.demonstrationQualification needs images.statisticalForecaster.digest (the evaluation image the qualification names)" }}{{ end -}}
{{- if eq .Values.forecaster.statistical.demonstrationQualification.key .Values.forecaster.statistical.demonstrationQualification.contractKey }}{{ fail "forecaster.statistical.demonstrationQualification.key and contractKey must be two different keys (the qualification and the contract it names)" }}{{ end -}}
true
{{- end -}}
{{- end -}}

{{/* A binary quantity (Ki, Mi, Gi or Ti; decimals allowed) in bytes. */}}
{{- define "pa.quantityBytes" -}}
{{- $unit := substr (sub (len .) 2 | int) (len .) . -}}
{{- mulf (trimSuffix $unit . | float64) (get (dict "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 "Ti" 1099511627776) $unit) | floor | int64 -}}
{{- end -}}

{{/* The statistical journal's byte budget from forecaster.statistical.stateQuota (Mi or Gi). It must leave a fifth of
     the chart's own volume for the fit artifacts and the filesystem; an existingClaim's capacity is not known here. */}}
{{- define "pa.stateQuotaBytes" -}}
{{- $q := .Values.forecaster.statistical.stateQuota -}}
{{- $bytes := include "pa.quantityBytes" $q | int64 -}}
{{- $p := .Values.forecaster.statistical.persistence -}}
{{- if and (not $p.existingClaim) (gt (mul $bytes 5) (mul (include "pa.quantityBytes" $p.size | int64) 4)) -}}
{{- fail (printf "forecaster.statistical.stateQuota (%s) must be at most 80%% of forecaster.statistical.persistence.size (%s): the volume also holds the fit artifacts, and a journal that fills it stops the forecaster" $q $p.size) -}}
{{- end -}}
{{- $bytes -}}
{{- end -}}

{{- define "pa.modelsClaim" -}}
{{- default (printf "%s-models" (include "pa.fullname" .)) .Values.forecaster.persistence.existingClaim -}}
{{- end -}}

{{/* The pod and container security context of every component (uid: 65532 operator, 10001 Python). */}}
{{- define "pa.podSecurity" -}}
runAsNonRoot: true
runAsUser: {{ . }}
runAsGroup: {{ . }}
fsGroup: {{ . }}
fsGroupChangePolicy: OnRootMismatch
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "pa.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: ["ALL"]
{{- end -}}

{{/* Writable home, temporary and cache directories for the Python components, all on the /tmp emptyDir, set before
     any import (TensorFlow/Keras write under HOME and the XDG directories). */}}
{{- define "pa.pythonEnv" -}}
- name: HOME
  value: /tmp/home
- name: TMPDIR
  value: /tmp
- name: XDG_CACHE_HOME
  value: /tmp/.cache
- name: XDG_CONFIG_HOME
  value: /tmp/.config
- name: KERAS_HOME
  value: /tmp/.keras
- name: PYTHONDONTWRITEBYTECODE
  value: "1"
- name: PYTHONUNBUFFERED
  value: "1"
{{- if not (include "pa.statistical" .) }}
- name: MODEL_DIR
  value: /models
{{- end }}
{{- end -}}

{{/* What every component that reads the metrics store needs for prometheus.auth, prometheus.caSecret and
prometheus.headers: environment, volume mounts, volumes; empty when nothing is set. The files are read for every request,
so a changed Secret needs no restart. (.Values.prometheus.auth) may be absent: an upgrade with --reuse-values. */}}
{{- define "pa.prometheusEnv" -}}
{{- if (.Values.prometheus.auth).existingSecret }}
- name: PROMETHEUS_AUTH_DIR
  value: /var/run/secrets/predictive-autoscaler/prometheus-auth
{{- end }}
{{- if .Values.prometheus.caSecret }}
- name: PROMETHEUS_CA_FILE
  value: /etc/predictive-autoscaler/prometheus-ca/ca.crt
{{- end }}
{{- with .Values.prometheus.headers }}
{{- $seen := dict }}
{{- range $name, $_ := . }}
{{- if hasKey $seen (lower $name) }}{{ fail "prometheus.headers names a header twice (header names ignore case)" }}{{ end }}
{{- $_ := set $seen (lower $name) true }}
{{- end }}
- name: PROMETHEUS_HEADERS
  value: {{ toJson . | quote }}
{{- end }}
{{- end -}}

{{- define "pa.prometheusMounts" -}}
{{- if (.Values.prometheus.auth).existingSecret }}
- {name: prometheus-auth, mountPath: /var/run/secrets/predictive-autoscaler/prometheus-auth, readOnly: true}
{{- end }}
{{- if .Values.prometheus.caSecret }}
- {name: prometheus-ca, mountPath: /etc/predictive-autoscaler/prometheus-ca, readOnly: true}
{{- end }}
{{- end -}}

{{- define "pa.prometheusVolumes" -}}
{{- with (.Values.prometheus.auth).existingSecret }}
- name: prometheus-auth      # optional: one kind of the keys is there; the component reports a missing Secret or key
  secret:
    secretName: {{ . | quote }}
    optional: true
    items: [{key: token, path: token}, {key: username, path: username}, {key: password, path: password}]
{{- end }}
{{- with .Values.prometheus.caSecret }}
- name: prometheus-ca        # only the CA
  secret:
    secretName: {{ . | quote }}
    items: [{key: ca.crt, path: ca.crt}]
{{- end }}
{{- end -}}

{{/* NetworkPolicy egress rules every component needs: DNS, the Kubernetes API, Prometheus (built as data, then YAML).
With kubeAPI.cilium the API rule is left out: the CiliumNetworkPolicy in networkpolicies.yaml allows it instead. */}}
{{- define "pa.commonEgress" -}}
{{- $np := .Values.networkPolicy -}}
{{- $dns := dict "to" (list (dict "namespaceSelector" $np.dns.namespaceSelector "podSelector" $np.dns.podSelector)) "ports" (list (dict "protocol" "UDP" "port" 53) (dict "protocol" "TCP" "port" 53)) -}}
{{- $apiPorts := list -}}
{{- range $np.kubeAPI.ports }}{{ $apiPorts = append $apiPorts (dict "protocol" "TCP" "port" .) }}{{ end -}}
{{- $api := dict "ports" $apiPorts -}}
{{- if $np.kubeAPI.cidrs -}}
{{- $to := list -}}
{{- range $np.kubeAPI.cidrs }}{{ $to = append $to (dict "ipBlock" (dict "cidr" .)) }}{{ end -}}
{{- $_ := set $api "to" $to -}}
{{- end -}}
{{- if $np.kubeAPI.cilium -}}
{{- if $np.kubeAPI.cidrs }}{{ fail "networkPolicy.kubeAPI.cidrs must be empty when networkPolicy.kubeAPI.cilium is true (the CiliumNetworkPolicy names the kube-apiserver entity)" }}{{ end -}}
{{- toYaml (list $dns (include "pa.prometheusRule" . | fromYaml)) -}}
{{- else -}}
{{- toYaml (list $dns $api (include "pa.prometheusRule" . | fromYaml)) -}}
{{- end -}}
{{- end -}}

{{- define "pa.prometheusRule" -}}
{{- $p := .Values.networkPolicy.prometheus -}}
{{- if not (or $p.namespaceSelector $p.podSelector $p.ipBlocks) -}}
{{- fail "networkPolicy.prometheus needs a namespaceSelector, podSelector or ipBlocks when networkPolicy.enabled (or set networkPolicy.enabled=false)" -}}
{{- end -}}
{{- $to := list -}}
{{- if or $p.namespaceSelector $p.podSelector -}}
{{- $peer := dict -}}
{{- with $p.namespaceSelector }}{{ $_ := set $peer "namespaceSelector" . }}{{ end -}}
{{- with $p.podSelector }}{{ $_ := set $peer "podSelector" . }}{{ end -}}
{{- $to = append $to $peer -}}
{{- end -}}
{{- range $p.ipBlocks }}{{ $to = append $to (dict "ipBlock" (dict "cidr" .)) }}{{ end -}}
{{- $ports := list -}}
{{- range $p.ports }}{{ $ports = append $ports (dict "protocol" "TCP" "port" .) }}{{ end -}}
{{- toYaml (dict "to" $to "ports" $ports) -}}
{{- end -}}

{{/* The alert rules (one group), shared by the PrometheusRule and the VMRule. Every selector is scoped to this
installation (its scrape job and pa_install_namespace, set by the scrape objects in metrics.yaml), and every alert
carries the release and its namespace. */}}
{{- define "pa.alertGroups" -}}
{{- $a := .Values.metrics.alerts -}}
{{- $ns := .Release.Namespace -}}
{{- $op := printf "job=%q, pa_install_namespace=%q" (printf "%s-operator-metrics" (include "pa.fullname" .)) $ns -}}
{{- $fc := printf "job=%q, pa_install_namespace=%q" (printf "%s-forecaster" (include "pa.fullname" .)) $ns -}}
{{- $journal := printf "max(predictive_autoscaler_forecaster_journal_unhealthy_since_seconds{%s})" $fc -}}
{{- $cond := printf "max by (namespace, autoscaler) (predictive_autoscaler_condition{%s, type=%%q, status=%%q})" $op -}}
{{- $reason := printf "max by (namespace, autoscaler) (predictive_autoscaler_condition_reason{%s, type=%%q, reason=~%%q})" $op -}}
{{- $active := printf "max by (namespace, autoscaler) (predictive_autoscaler_mode{%s, mode=\"Active\"})" $op -}}
{{- $cutoff := printf "predictive_autoscaler_model_training_cutoff_timestamp_seconds{%s}" $op -}}
{{- $issued := printf "predictive_autoscaler_forecast_issued_timestamp_seconds{%s}" $op -}}
{{- $base := dict "pa_release" .Release.Name "pa_release_namespace" $ns -}}
{{- /* A target at 0 replicas is somebody's choice and serves nothing: no rate and no forecast are normal then. */ -}}
{{- $notPaused := printf "unless on (namespace, autoscaler) (%s == 1)" (printf $reason "ScalingActive" "TargetPaused") -}}
{{- /* No forecast used (forecasting enabled), split by why: a reactive fallback, or a hold for a missing capacity. */ -}}
{{- $noForecast := printf "((%s == 0) unless on (namespace, autoscaler) (max by (namespace, autoscaler) (predictive_autoscaler_forecasting_enabled{%s}) == 0) %s)" (printf $cond "ForecastAvailable" "True") $op $notPaused -}}
{{- $noCapacity := printf $cond "CapacityConfigured" "False" -}}
{{- /* Normal states of a forecast that is not used. They excuse the reactive fallback only: without a capacity nothing is
       scaled, whatever the forecast's reason. NotTrusted (the statistical engine) is about the upper bound, and that is what
       an autoscaler has that asks for no central forecast. */ -}}
{{- $normal := "EvidenceCollecting|NoNetBenefit|NotReleased|NotEvaluated|Disabled" -}}
{{- $why := "Engine legacyLstm: expected until the first training has enough history. Engine statistical (no training): the forecasting service or its history is missing, or the forecast is not trusted; PredictionReady says which. A central forecast that is collecting evidence, does not pay or is not released never alerts, nor does an autoscaler with spec.prediction.enabled=false." -}}
{{- if include "pa.statistical" . -}}
{{- $normal = printf "%s|NotTrusted" $normal -}}
{{- $why = "Expected on a workload's first day: the forecast is the demand of the day before. Later something is missing: the forecasting service, its history, the startup time (spec.behavior.startup.fallbackDelaySeconds) or the engine (this release does not run legacyLstm). A forecast that is collecting evidence, does not pay, is not trusted or is not released never alerts, nor does an autoscaler with spec.prediction.enabled=false." -}}
{{- end -}}
{{- $expected := printf $reason "ForecastAvailable" $normal -}}
{{- /* Active, and not scaling for a reason no other alert covers: a paused target is somebody's choice, a conflict and
       an unmeasured rate (a hold, or the bounds enforced meanwhile) have their own. */ -}}
{{- $notScaling := printf "(%s == 1) and on (namespace, autoscaler) (%s == 1) unless on (namespace, autoscaler) (%s == 1) unless on (namespace, autoscaler) ((%s == 1) and on (namespace, autoscaler) (%s == 0))" (printf $cond "ScalingActive" "False") $active (printf $reason "ScalingActive" "TargetPaused|Conflict") (printf $reason "ScalingActive" "TelemetryHold|BoundsEnforced") (printf $cond "TelemetryAvailable" "True") -}}
{{- /* Demand around the maximum turns the condition on and off with every decision, so the share of the last ten minutes
       counts: half (0.45 allows for one sample more or less at the edges). */ -}}
{{- $atMaximum := printf "avg_over_time((%s)[10m:30s]) > 0.45" (printf $cond "ScalingLimited" "True") -}}
{{- /* Not while Ready is False, which has its own alert. abs: an operator whose clock was set back waits until the time of
       its last decision comes again. */ -}}
{{- $staleMinutes := int ($a.decisionStaleMinutes | default 10) -}}
{{- $notDeciding := printf "(abs(time() - max by (namespace, autoscaler) (predictive_autoscaler_last_decision_timestamp_seconds{%s})) > %d) unless on (namespace, autoscaler) (%s == 0)" $op (mul $staleMinutes 60) (printf $cond "Ready" "True") -}}
{{- /* Of all requests of one kind in ten minutes, and at least three: one alone, or a start with many autoscalers, is no reason.
       The recorded demand is asked for once a day, and after a failure 10, 20, 40, 80 and then every 120 minutes later: there it is
       that none is answered in three hours. */ -}}
{{- $asked := printf "sum by (request) (increase(predictive_autoscaler_decision_requests_total{%s, %%s}[%%s]))" $op -}}
{{- $lost := "outcome=~\"not_sent|timeout\"" -}}
{{- $minutes := printf "((%s / %s > 0.05) and (%s > 2.5))" (printf $asked (printf "request!=\"recorded_demand\", %s" $lost) "10m") (printf $asked "request!=\"recorded_demand\"" "10m") (printf $asked $lost "10m") -}}
{{- $hours := printf "((%s > 0) unless on (request) (%s > 0))" (printf $asked (printf "request=\"recorded_demand\", %s" $lost) "3h") (printf $asked "request=\"recorded_demand\", outcome=\"answered\"" "3h") -}}
{{- $unanswered := printf "%s or %s" $minutes $hours -}}
{{- $rules := list
  (dict "alert" "PredictiveAutoscalerNotReady" "for" $a.notReadyFor "severity" "warning"
        "expr" (printf "%s == 0" (printf $cond "Ready" "True"))
        "summary" "{{ $labels.namespace }}/{{ $labels.autoscaler }}: reconcile failing"
        "description" "Ready has not been True for the alert's duration; see the autoscaler's conditions and events.")
  (dict "alert" "PredictiveAutoscalerTelemetryUnavailable" "for" $a.telemetryFor "severity" "warning"
        "expr" (printf "(%s == 0) %s" (printf $cond "TelemetryAvailable" "True") $notPaused)
        "summary" "{{ $labels.namespace }}/{{ $labels.autoscaler }}: request rate unavailable, replica count held"
        "description" "The operator cannot measure the target's request rate and holds the current replica count.")
  (dict "alert" "PredictiveAutoscalerForecastUnavailable" "for" $a.forecastFor "severity" "info"
        "expr" (printf "label_replace(%s unless on (namespace, autoscaler) (%s == 1) unless on (namespace, autoscaler) (%s == 1), \"fallback\", \"reactive\", \"\", \"\") or label_replace(%s and on (namespace, autoscaler) (%s == 1), \"fallback\", \"capacity_hold\", \"\", \"\")" $noForecast $noCapacity $expected $noForecast $noCapacity)
        "summary" "{{ $labels.namespace }}/{{ $labels.autoscaler }}: no forecast used"
        "description" (printf "{{ if eq $labels.fallback \"capacity_hold\" }}It is not known what one replica can take (CapacityConfigured=False, its message says why): no forecast is requested and the replica count is held, not scaled on the measured rate. Set spec.metrics.requests.capacityPerReplica; or with spec.metrics.cpu, give each container a CPU request.{{ else }}Decisions use the measured rate only; the condition's reason says why (kubectl describe pa). %s{{ end }}" $why))
  (dict "alert" "PredictiveAutoscalerConflict" "for" $a.conflictFor "severity" "warning"
        "expr" (printf "(%s == 1) and on (namespace, autoscaler) (%s == 1)" (printf $cond "ConflictDetected" "True") $active)
        "summary" "{{ $labels.namespace }}/{{ $labels.autoscaler }}: another replica writer has the same target"
        "description" "The operator writes nothing while another writer (an HPA, KEDA, another autoscaler) exists.")
  (dict "alert" "PredictiveAutoscalerNotScaling" "for" $a.notScalingFor "severity" "warning"
        "expr" $notScaling
        "summary" "{{ $labels.namespace }}/{{ $labels.autoscaler }}: Active, but the target is not scaled"
        "description" "The autoscaler is in mode Active and ScalingActive is False, so the replica count does not follow the demand. The condition's reason says why (kubectl describe pa): CheckFailed (the operator cannot tell whether another autoscaler owns the target: permissions, API discovery), TargetNotAllowed (operator.writeAllowlist does not name the target at its current UID), CapacityMissing, ReleaseHold (the canary of an Argo Rollout is halted, or a version that was given up still gets requests), or a failing reconcile. A target paused at 0 replicas never alerts; a conflict and a missing request rate have their own alerts.")
  (dict "alert" "PredictiveAutoscalerScaleOutBlocked" "for" $a.scaleOutBlockedFor "severity" "warning"
        "expr" (printf "%s == 1" (printf $cond "ScaleOutBlocked" "True"))
        "summary" "{{ $labels.namespace }}/{{ $labels.autoscaler }}: a scale-out cannot complete"
        "description" "Pods of the target cannot be scheduled or created (ScaleOutBlocked=True: Unschedulable, QuotaExceeded or FailedCreate), or the controller of an Argo Rollout does not act on a new replica count (InvalidSpec, CanaryHalted, ActiveVersionNotScaled or ControllerBehind), so the capacity does not follow the replica count. The condition's message names the pod or the error: free or add node capacity, raise the quota, correct the Rollout's spec, or resume or end its release.")
  (dict "alert" "PredictiveAutoscalerAtMaximum" "for" $a.atMaximumFor "severity" "warning"
        "expr" $atMaximum
        "summary" "{{ $labels.namespace }}/{{ $labels.autoscaler }}: needs more than maxReplicas"
        "description" "At least half of the time, the demand needs more replicas than spec.maxReplicas allows (ScalingLimited=True), so this autoscaler stays short of it. Raise maxReplicas if the cluster and what the workload depends on can take it, or check capacityPerReplica.")
  (dict "alert" "PredictiveAutoscalerModelStale" "for" "15m" "severity" "warning"
        "expr" (printf "max by (namespace, application) ((time() - %s > %d) and (%s > 0) and (time() - %s < 3600))" $cutoff (mul (int $a.modelStaleHours) 3600) $cutoff $issued)
        "summary" "{{ $labels.namespace }}/{{ $labels.application }}: served model is stale"
        "description" (printf "Forecasts in the last hour came from a model whose training cutoff is older than %d h; check the training CronJob." (int $a.modelStaleHours)))
  (dict "alert" "PredictiveAutoscalerNotDeciding" "for" "2m" "severity" "critical"
        "expr" $notDeciding
        "summary" "{{ $labels.namespace }}/{{ $labels.autoscaler }}: the operator runs, but has stopped deciding"
        "description" (printf "The operator answers its scrape, but its last decision for this autoscaler is more than %d minutes old, or in the future because its clock was changed. Nothing is scaled or recommended meanwhile, and the autoscaler's other metrics and conditions are those of that decision. Read the operator's log, check the clock of its node and restart the operator pod. An autoscaler whose spec.prediction.updateIntervalSeconds is longer than that needs a higher metrics.alerts.decisionStaleMinutes." $staleMinutes))
  (dict "alert" "PredictiveAutoscalerOperatorDown" "for" $a.absentFor "severity" "critical"
        "expr" (printf "absent(up{%s} == 1)" $op)
        "summary" "predictive-autoscaler operator not scraped"
        "description" "No operator scrape target is up. A healthy scrape proves only that the endpoint answers, not that reconciles succeed (see PredictiveAutoscalerNotReady).")
  (dict "alert" "PredictiveAutoscalerRequestsUnanswered" "for" ($a.unansweredFor | default "15m") "severity" "warning"
        "expr" $unanswered
        "summary" "predictive-autoscaler operator: some decisions do without: {{ $labels.request }}"
        "description" "{{ if eq $labels.request \"recorded_demand\" }}In three hours no such request got an answer in time. Without the recorded demand no forecast is used.{{ else }}More than one of twenty such requests got no answer in time, or was not sent because the time set aside for answers was used up.{{ end }} {{ if eq $labels.request \"rate\" }}The metrics store is slow or silent, and these autoscalers hold their count. If it is only slow, more workers of the operator help (operator.workers, up to 16).{{ else }}{{ if eq $labels.request \"forecast\" }}Those decisions use the measured rate only. {{ end }}The forecasting service did not answer in time. If it uses all of its CPU limit, it needs more, and more workers of the operator do not help. If it does not, it waits: for the metrics store, which it asks before each forecast (then more workers help), or after a crash for its disk (then it passes).{{ end }} See docs/helm.md, How many autoscalers.")
  (dict "alert" "PredictiveAutoscalerForecasterDown" "for" $a.absentFor "severity" "warning"
        "expr" (printf "absent(up{%s} == 1)" $fc)
        "summary" "predictive-autoscaler forecaster not scraped"
        "description" "No forecaster scrape target is up; the operator falls back to the measured rate.")
  (dict "alert" "PredictiveAutoscalerForecastJournalUnhealthy" "for" $a.journalFor "severity" "warning"
        "expr" (printf "%s > 0" $journal)
        "summary" "predictive-autoscaler statistical forecaster: journal unhealthy"
        "description" "The statistical forecaster's journal cannot be written or trusted, so it answers 503 and is not ready: autoscalers with engine statistical are reactive only. It retries by itself: 5 s after the failure, then 15 s, 1 min, 5 min and 15 min after each failed attempt (about 5 s, 20 s, 80 s, 6 min and 21 min after the failure), then every 30 min. Still firing: its /ready names the reason; a full state volume or a corrupt journal needs an operator (docs/helm.md).")
-}}
- name: predictive-autoscaler
  rules:
{{- range $rules }}
    - alert: {{ .alert }}
      expr: {{ .expr | quote }}
      {{- /* The default: after helm upgrade --reuse-values, a duration that is new in this chart has no value. */}}
      for: {{ .for | default "10m" }}
      labels: {{- merge (dict "severity" .severity) $base ($a.labels | default dict) | toYaml | nindent 8 }}
      annotations:
        summary: {{ .summary | quote }}
        description: {{ .description | quote }}
{{- end }}
{{- end -}}
