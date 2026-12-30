package controllers

import (
	"context"
	"fmt"
	"log"
	"net/http/httptest"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
)

// What a real API server notes of who set a count, and what it says the operator may do. The check says only what holds here: after each command the count, and what
// the item spec.replicas says then.
func TestEnvtestTheCheckOnARealAPIServer(t *testing.T) {
	startEnv(t)
	user, f := newReader(t, env), envHarness(t, autoscalerv1alpha1.ModeRecommend)
	const (
		pod = "  selector: {matchLabels: {app: web}}\n  template: {metadata: {labels: {app: web}}, spec: {containers: [{name: web, image: nginx}]}}\n"

		nobody   = "no manifest claims it, as far as the cluster can tell."
		scaled   = " has written to this Deployment. Whether a chart or manifest behind that has `replicas` does not show here."
		without  = "the manifest of the last client-side apply gives no number for `replicas`"
		with3    = "the manifest of the last client-side apply has replicas: 3 (annotation last-applied-configuration). When it is applied again, the count goes back to 3, unless"
		held     = `"kubectl" (Apply, its last change 20`
		wroteIt  = " wrote it. If the chart or the manifest behind that has `replicas`, its next run sets the count back to that number, unless the tool ignores the field."
		noNumber = "the manifest of the last client-side apply has `replicas` without a number (annotation last-applied-configuration). Each time that it is applied, the count goes to 1"
	)
	type step struct {
		command    string // of kubectl; NAME.yaml has no count, NAME-3.yaml has 3, NAME-null.yaml has the field and no number
		count      int32
		word, says string // or what to do about it
	}
	follow := func(t *testing.T, apiVersion, kind, name string, steps []step) {
		t.Helper()
		file := "apiVersion: " + apiVersion + "\nkind: " + kind + "\nmetadata: {name: " + name + "}\nspec:\n" + pod
		user.write(t, name+".yaml", file)
		user.write(t, name+"-3.yaml", file+"  replicas: 3\n")
		user.write(t, name+"-null.yaml", file+"  replicas:\n")
		for i, s := range steps {
			command, refused := strings.CutPrefix(s.command, "refused: ")
			if !strings.HasPrefix(command, "helm ") {
				command = "kubectl --kubeconfig <file> --context <context> -n " + f.req.Namespace + " " + strings.ReplaceAll(command, "NAME", name)
			}
			if out, err := user.try(command); (err != nil) != refused || refused && !strings.Contains(out, "conflict") {
				t.Fatalf("%s %d: %s\n%v: %s", name, i, command, err, out)
			}
			w, err := readWorkload(context.Background(), f.c, kind, types.NamespacedName{Namespace: f.req.Namespace, Name: name})
			if err != nil {
				t.Fatal(err)
			}
			if got := manifestCount(w); w.Replicas != s.count || got.word != s.word || !strings.Contains(got.says+"\n"+got.do, s.says) {
				t.Errorf("%s %d: %s\n%d pods, %s %s\n%s\nwant %d, %s with %q", name, i, command, w.Replicas, got.word, got.says, got.do, s.count, s.word, s.says)
			}
		}
	}

	t.Run("who set the count", func(t *testing.T) {
		for name, steps := range map[string][]step{
			"client-side": {
				{"apply -f NAME-3.yaml", 3, checkLook, with3},
				{"scale deployment NAME --replicas=3", 3, checkLook, with3}, // the same count
				{"scale deployment NAME --replicas=5", 5, checkLook, with3}, // the API server has forgotten the manifest, its annotation has not
				{"apply -f NAME-3.yaml", 3, checkLook, with3},
				{"scale deployment NAME --current-replicas=3 --replicas=5", 5, checkLook, with3}, // an update of the scale, as the operator's, not a patch
				{"apply -f NAME.yaml", 1, checkOK, without},                                      // the apply that takes the count out sets the default
				{"scale deployment NAME --replicas=5", 5, checkOK, without},
				{"apply -f NAME.yaml", 5, checkOK, without},
				{`patch deployment NAME -p '{"spec":{"replicas":4}}'`, 4, checkLook, `"kubectl-patch" (Update, its last change 20`},
			},
			"client-side-without": {
				{"apply -f NAME.yaml", 1, checkOK, without}, // although its manager is noted for the count
				{"scale deployment NAME --replicas=1", 1, checkOK, without},
				{"scale deployment NAME --replicas=5", 5, checkOK, without},
				{"apply -f NAME.yaml", 5, checkOK, without},
			},
			"server-side": {
				{"apply --server-side -f NAME-3.yaml", 3, checkLook, held},
				{"scale deployment NAME --replicas=3", 3, checkLook, held},
				{"scale deployment NAME --replicas=5", 5, checkUnknown, held}, // and nothing shows that the manifest has it
				{"refused: apply --server-side -f NAME-3.yaml", 5, checkUnknown, scaled},
				{"apply --server-side --force-conflicts -f NAME-3.yaml", 3, checkLook, held}, // as a pipeline does
				{"apply --server-side -f NAME.yaml", 1, checkOK, nobody},                     // it was this manifest's alone
				{"apply --server-side -f NAME-3.yaml", 3, checkLook, held},                   // the order that keeps the count (coexistence.md):
				{"scale deployment NAME --replicas=4", 4, checkUnknown, scaled},
				{"apply --server-side -f NAME.yaml", 4, checkUnknown, scaled}, // it is no longer the manifest's, and that does not show either
			},
			"client-side-out": { // the order for a client-side apply (coexistence.md), once after somebody has scaled and once before that
				{"apply -f NAME-3.yaml", 3, checkLook, with3},
				{"scale deployment NAME --replicas=5", 5, checkLook, with3},
				{"apply set-last-applied -f NAME.yaml", 5, checkOK, without},
				{"apply -f NAME.yaml", 5, checkOK, without},
				{"apply -f NAME-3.yaml", 3, checkLook, with3},
				{"apply set-last-applied -f NAME.yaml", 3, checkLook, wroteIt},
				{"apply -f NAME.yaml", 3, checkOK, without},
			},
			"both-sides": { // kubectl keeps the annotation of an object that was applied on the client's side before
				{"apply -f NAME-3.yaml", 3, checkLook, with3},
				{"apply --server-side -f NAME-3.yaml", 3, checkLook, held},
				{"scale deployment NAME --replicas=5", 5, checkLook, with3},
				{"apply --server-side -f NAME.yaml", 5, checkUnknown, held}, // the annotation has this manifest, but not every server-side apply keeps it
			},
			"server-side-without": {
				{"apply --server-side -f NAME.yaml", 1, checkOK, nobody},
				{"scale deployment NAME --replicas=5", 5, checkOK, nobody}, // nobody had it, so this is not noted
				{"apply --server-side -f NAME.yaml", 5, checkOK, nobody},
			},
			"create": {
				{"create -f NAME-3.yaml", 3, checkLook, wroteIt},
				{"scale deployment NAME --replicas=5", 5, checkUnknown, `"kubectl-create" (Update, its last change 20`},
				{"rollout restart deployment NAME", 5, checkUnknown, scaled}, // who changes a part of the pod template has written no manifest
				{"replace -f NAME-3.yaml", 3, checkLook, `"kubectl-replace" (Update, its last change 20`},
			},
			"create-without": {
				{"create -f NAME.yaml", 1, checkLook, wroteIt},
				{"scale deployment NAME --replicas=5", 5, checkUnknown, scaled},
				{"replace -f NAME.yaml", 1, checkLook, `"kubectl-replace" (Update, its last change 20`}, // one pod, at each run
				{"scale deployment NAME --replicas=5", 5, checkUnknown, scaled},
				{"replace -f NAME.yaml", 1, checkLook, wroteIt},
			},
			"client-side-no-number": { // a chart whose value is empty: the count is gone at each apply, and the default comes back
				{"apply -f NAME-null.yaml", 1, checkLook, noNumber},
				{"scale deployment NAME --replicas=5", 5, checkLook, noNumber},
				{"apply -f NAME-null.yaml", 1, checkLook, noNumber},
			},
		} {
			follow(t, "apps/v1", "Deployment", name, steps)
		}
	})
	t.Run("a Rollout has no default count", func(t *testing.T) {
		serveRollouts(t, envCfg, true)
		follow(t, "argoproj.io/v1alpha1", "Rollout", "canary", []step{
			{"create -f NAME.yaml", 1, checkUnknown, `"kubectl-create" (Update, its last change 20`},
			{"replace -f NAME-3.yaml", 3, checkLook, `"kubectl-replace" (Update, its last change 20`},
			{"scale rollout NAME --replicas=5", 5, checkUnknown, strings.ReplaceAll(scaled, "Deployment", "Rollout")},
			{"replace -f NAME-3.yaml", 3, checkLook, `"kubectl-replace" (Update, its last change 20`},
			{"apply --server-side --force-conflicts -f NAME-3.yaml", 3, checkLook, `"kubectl" (Apply) has it in a manifest.`}, // it changes nothing: no time is noted
		})
		follow(t, "argoproj.io/v1alpha1", "Rollout", "empty", []step{ // kubectl compares two manifests for this kind, and in both the field is empty
			{"apply -f NAME-null.yaml", 1, checkOK, without},
			{"scale rollout NAME --replicas=5", 5, checkOK, without},
			{"apply -f NAME-null.yaml", 5, checkOK, without},
			{"apply -f NAME-3.yaml", 3, checkLook, with3},
		})
	})
	t.Run("a chart", func(t *testing.T) {
		needTool(t, "helm")
		user.run(t, "mkdir -p mine/templates")
		user.write(t, "mine/Chart.yaml", "apiVersion: v2\nname: mine\nversion: 0.1.0\n")
		user.write(t, "mine/templates/web.yaml", "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: chart}\nspec:\n"+pod+
			"  {{- with .Values.count }}\n  replicas: {{ . }}\n  {{- end }}\n")
		upgrade := "helm --kubeconfig <file> --kube-context <context> -n " + f.req.Namespace + " upgrade --install mine ./mine --reset-values"
		// A Rollout: Helm compares its two manifests and not what is there. So a number that has not changed sets nothing back, and one that is taken out leaves one pod.
		user.run(t, "mkdir -p other/templates")
		user.write(t, "other/Chart.yaml", "apiVersion: v2\nname: other\nversion: 0.1.0\n")
		user.write(t, "other/templates/web.yaml", "apiVersion: argoproj.io/v1alpha1\nkind: Rollout\nmetadata: {name: charted}\nspec:\n"+strings.Replace(pod, "image: nginx", "image: '{{ .Values.image }}'", 1)+
			"  {{- with .Values.count }}\n  replicas: {{ . }}\n  {{- end }}\n")
		other := strings.ReplaceAll(upgrade, "mine", "other") + " --set image=web:"
		const itCan = "`, its next run can set the count back to that number"
		follow(t, "argoproj.io/v1alpha1", "Rollout", "charted", []step{
			{other + "1,count=3", 3, checkLook, itCan},
			{"scale rollout NAME --replicas=5", 5, checkUnknown, strings.ReplaceAll(scaled, "Deployment", "Rollout")},
			{other + "2,count=3", 5, checkUnknown, itCan[2:]},
			{other + "2,count=4", 4, checkLook, itCan},
			{"scale rollout NAME --replicas=5", 5, checkUnknown, itCan[2:]},
			{other + "2", 1, checkUnknown, "does not show here"},
		})
		// A chart that takes over what kubectl once applied: the manifest of that time says nothing about the chart.
		user.run(t, "mkdir -p later/templates")
		user.write(t, "later/Chart.yaml", "apiVersion: v2\nname: later\nversion: 0.1.0\n")
		user.write(t, "later/templates/web.yaml", "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: adopted}\nspec:\n"+strings.Replace(pod, "image: nginx", "image: '{{ .Values.image }}'", 1)+"  replicas: 3\n")
		later := strings.ReplaceAll(upgrade, "mine", "later") + " --take-ownership --set image=web:"
		follow(t, "apps/v1", "Deployment", "adopted", []step{
			{"apply -f NAME.yaml", 1, checkOK, without},
			{later + "1", 3, checkLook, `"helm" (`},
			{"scale deployment NAME --replicas=5", 5, checkUnknown, `"helm" (Update, its last change 20`},
			{later + "2", 3, checkLook, `"helm" (`},
		})
		follow(t, "apps/v1", "Deployment", "chart", []step{
			{upgrade, 1, checkLook, wroteIt},
			{upgrade + " --set count=3", 3, checkLook, `"helm" (`},
			{"scale deployment NAME --replicas=5", 5, checkUnknown, scaled},
			{upgrade + " --set count=3", 3, checkLook, wroteIt},
			{"scale deployment NAME --replicas=5", 5, checkUnknown, `"helm" (Update, its last change 20`},
			{upgrade, 1, checkLook, wroteIt}, // taken out of the chart: Helm compares with its last manifest, so nothing keeps the count
			{"scale deployment NAME --replicas=5", 5, checkUnknown, scaled},
			{upgrade, 5, checkUnknown, scaled},
			{upgrade + " --set count=3", 3, checkLook, wroteIt},
		})
	})

	served := httptest.NewServer(promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{})) // of the operator in this test process
	defer served.Close()
	defer func(before string) { ownMetrics = before }(ownMetrics)
	ownMetrics = served.URL
	shop := newCheckShop(t) // for its metrics store, which has a week of the rate that the fixture's operator measures
	shop.rate, shop.peak = "50", "50"
	store := httptest.NewServer(shop.store)
	defer store.Close()
	t.Setenv("PROMETHEUS_URL", store.URL)
	check := func(t *testing.T, kubeconfig, key string) (out, problems string, code int) {
		t.Helper()
		defer debug.SetMemoryLimit(debug.SetMemoryLimit(-1)) // Check sets these for its process
		defer log.SetOutput(log.Writer())
		t.Setenv("KUBECONFIG", kubeconfig)
		var o, p strings.Builder
		code = Check([]string{key}, envScheme(), "a-lease", &o, &p)
		return o.String(), p.String(), code
	}

	// The whole command as the operator's service account, with what the chart grants. Of the fixture's Deployment only the pod template and the count that it was
	// created with are something to look at: nothing that the check reads is forbidden, and nothing is changed.
	t.Run("what the operator may do", func(t *testing.T) {
		needTool(t, "helm")
		type items map[string]string
		usual := items{"Decisions": "ok", "Other scalers": "ok", "spec.replicas": "LOOK", "Pods that come": "LOOK", "Pods that go": "LOOK", "Requests": "LOOK", "Permission": "ok",
			"Bounds": "ok", "One pod": "ok"}
		const allowed, not = "the operator may set the count of this ", "in mode Active nothing could be written: the operator's service account may not "
		for i, c := range []struct {
			values  string
			rollout bool
			unlike  items
			says    string // the item Permission, or the one that it points to
		}{
			{"", false, nil, allowed + "Deployment."},
			{"operator: {rbac: {scaleTargets: [web]}}", false, nil, allowed + "Deployment."},
			{"operator: {rbac: {scaleTargets: [api]}}", false, items{"Permission": "LOOK"}, not + "update deployments/scale of NS/web."},
			{"operator: {rbac: {scaleWrite: false}}", false, items{"Permission": "LOOK"}, not + "update deployments/scale of NS/web."},
			{"operator: {rbac: {argoRollouts: true}}", true, nil, allowed + "Rollout."},
			{"operator: {rbac: {argoRollouts: true, scaleWrite: false}}", true, items{"Permission": "LOOK"}, not + "get and update rollouts/scale of NS/web."},
			{"operator: {rbac: {argoRollouts: false}}", true,
				items{"Other scalers": "?", "spec.replicas": "?", "Pods that come": "?", "Pods that go": "?", "Requests": "?", "Permission": "?"},
				"the operator is not allowed to read Rollouts here; the chart grants it with operator.rbac.argoRollouts: true"},
		} {
			f := envHarness(t, autoscalerv1alpha1.ModeRecommend)
			if c.rollout {
				serveRollouts(t, envCfg, true)
				f.createRollout(t)
				f.aim(t)
				template := map[string]interface{}{"apiVersion": "apps/v1", "kind": "Deployment", "name": "web"} // the recorded Rollout has none
				if err := f.c.Update(context.Background(), with(f.rollout(t), template, "spec", "workloadRef")); err != nil {
					t.Fatal(err)
				}
			}
			defer forgetStageMetrics(f.req.Namespace, f.req.Name)
			reconcileOnce(t, f.r, f.req)
			cfg, _ := f.asTheOperator(t, fmt.Sprintf("check%d", i), c.values)
			account := kubeconfigFor(t, cfg)
			user.run(t, "kubectl --kubeconfig "+account+" config use-context envtest")
			state := func() string { return f.deployment(t).ResourceVersion + " " + getPA(t, f.r, f.req).ResourceVersion }
			before := state()
			out, problems, code := check(t, account, f.req.String())
			if after := state(); after != before || problems != "" {
				t.Errorf("%q: %s before the check, %s after it, %s", c.values, before, after, problems)
			}
			words, texts := itemsOf(t, out, code)
			for title, word := range words {
				want, other := c.unlike[title]
				if !other {
					want = usual[title]
				}
				if word != want {
					t.Errorf("%q: %s %s: %s\nwant %s", c.values, word, title, texts[title], want)
				}
			}
			if says := strings.ReplaceAll(c.says, "NS", f.req.Namespace); !strings.Contains(texts["Permission"]+texts["Other scalers"], says) {
				t.Errorf("%q: %s\nwithout %q", c.values, texts["Permission"], says)
			}
		}
	})

	// The operator's own write is no manifest.
	t.Run("before and after the operator has scaled", func(t *testing.T) {
		f := envHarness(t, autoscalerv1alpha1.ModeActive)
		defer forgetStageMetrics(f.req.Namespace, f.req.Name)
		for _, want := range []string{"LOOK  spec.replicas: \"", "?     spec.replicas: \""} {
			out, problems, code := check(t, user.kubeconfig, f.req.String())
			if problems != "" || !strings.HasPrefix(out, f.req.String()+" is for Deployment "+f.req.String()+", mode Active, ") || !strings.Contains(out, "\n"+want) {
				t.Errorf("%s\n%s\nwithout %q", problems, out, want)
			}
			itemsOf(t, out, code)
			reconcileOnce(t, f.r, f.req)
		}
		if n := *f.deployment(t).Spec.Replicas; n != 5 {
			t.Errorf("%d replicas: the operator has not scaled", n)
		}
		out, problems, code := check(t, user.kubeconfig, f.req.Namespace+"/webb")
		want := fmt.Sprintf("check: there is no autoscaler %s/webb. Type the name of an autoscaler, not of a Deployment. This shows those of the cluster: kubectl --kubeconfig <file> "+
			"--context <context> get pa -A\n", f.req.Namespace)
		if code != 2 || out != "" || problems != want {
			t.Errorf("exit code %d, %q, %q, want %q", code, out, problems, want)
		}
	})
}
