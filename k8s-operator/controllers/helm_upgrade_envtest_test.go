package controllers

import (
	"context"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The values of an installation from before the statistical engine was the default. With the older engine named, this chart renders
// what the previous one rendered for them.
const (
	installationValues = "prometheus: {url: 'http://prometheus-server.monitoring.svc:80'}\n" +
		"networkPolicy: {prometheus: {namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: monitoring}}}}\n"
	olderEngine = "forecaster: {engine: legacyLstm}\n"
	itsTraining = "training: {targets: [{namespace: shop, name: web-pa, schedule: '0 */6 * * *'}]}\n"
)

// The change of the engine with the real helm, by the commands of docs/upgrading.md, and the ways back from one that failed. No pod
// becomes Ready on a server without nodes, so an upgrade that waits for them fails here, as with an image that cannot be pulled.
// Helm 3 compares with the last upgrade that worked: what the failed one wrote stays, and Helm reports success.
func TestEnvtestAnUpgradeThatChangesTheEngine(t *testing.T) {
	startEnv(t)
	needTool(t, "helm")
	user, every := newReader(t, env), upgradeSection(t, "Every upgrade")
	section := upgradeSection(t, "The statistical engine is the default (CRD revision 11)")
	ctx, c := context.Background(), envHarness(t, "Recommend").c
	const ns, full = "predictive-autoscaler", "pa-predictive-autoscaler"
	upgrade := command(t, every, "--wait")
	at := func(name string) types.NamespacedName {
		return types.NamespacedName{Namespace: ns, Name: full + "-" + name}
	}
	forecaster := func() corev1.PodSpec {
		t.Helper()
		var d appsv1.Deployment
		if err := c.Get(ctx, at("forecaster"), &d); err != nil {
			t.Fatal(err)
		}
		return d.Spec.Template.Spec
	}
	models := func() *corev1.PersistentVolumeClaim { // a deleted one is held by its finalizer, which nothing takes away here
		t.Helper()
		var claim corev1.PersistentVolumeClaim
		if err := c.Get(ctx, at("models"), &claim); err != nil {
			t.Fatal(err)
		}
		return &claim
	}
	edit := func(claim *corev1.PersistentVolumeClaim, patch string) {
		t.Helper()
		if err := c.Patch(ctx, claim, client.RawPatch(types.MergePatchType, []byte(patch))); err != nil {
			t.Fatal(err)
		}
	}
	now := func(values string) { // an upgrade, or the installation, that does not wait
		t.Helper()
		user.write(t, "my-values.yaml", values)
		user.run(t, strings.NewReplacer("upgrade pa", "upgrade --install --create-namespace pa", "--wait --timeout 6m", "").Replace(upgrade))
	}
	fails := func(command, values string) {
		t.Helper()
		user.write(t, "my-values.yaml", values)
		if out, err := user.try(strings.Replace(command, "--timeout 6m", "--timeout 3s", 1)); err == nil || !strings.Contains(out, "deadline exceeded") {
			t.Fatalf("%s\nwant that it runs out of time, got %v, %s", command, err, out)
		}
	}
	revisions := func() int {
		return strings.Count(user.run(t, "helm --kubeconfig <file> --kube-context <context> history pa -n "+ns), "\n")
	}

	now(installationValues + olderEngine + itsTraining)
	fresh := forecaster()

	// What somebody has changed by hand shows, and otherwise only the certificate, which this rendering cannot know.
	needTool(t, "diff")
	byHand := func() (lines []string) {
		t.Helper()
		out, _ := user.try(command(t, every, "helm template pa")) // it ends with 1 when there is a difference
		for _, line := range regexp.MustCompile(`(?m)^[-+] .*$`).FindAllString(out, -1) {
			if !strings.Contains(line, "'*** (") && !strings.Contains(line, "  generation: ") {
				lines = append(lines, strings.Join(strings.Fields(line), " "))
			}
		}
		if !strings.Contains(out, "*** (after)") {
			t.Fatalf("not a comparison: %s", out)
		}
		return lines
	}
	if got := byHand(); got != nil {
		t.Errorf("nobody has changed anything, and the command shows %q", got)
	}
	user.run(t, "kubectl --kubeconfig <file> --context <context> -n "+ns+" scale deployment "+full+"-operator --replicas=2")
	if got := byHand(); !slices.Equal(got, []string{"- replicas: 2", "+ replicas: 1"}) {
		t.Errorf("a second operator by hand, and the command shows %q", got)
	}
	user.run(t, "kubectl --kubeconfig <file> --context <context> -n "+ns+" scale deployment "+full+"-operator --replicas=1")

	// Tried out first: the refusal says what to change, and nothing has changed. Values that fit print nothing, above all not the
	// key of the certificate, which is a part of what Helm renders.
	try := command(t, every, "--dry-run=server")
	before := revisions()
	user.write(t, "my-values.yaml", installationValues+itsTraining)
	if out, err := user.try(try); err == nil || !strings.Contains(out, "name images.statisticalForecaster") || revisions() != before {
		t.Errorf("tried out with a training and no engine: %v, %d revisions after %d, %s", err, revisions(), before, out)
	}
	user.write(t, "my-values.yaml", installationValues)
	if out := user.run(t, try); out != "" || revisions() != before {
		t.Errorf("tried out with values that fit: %d revisions after %d, %s", revisions(), before, out)
	}

	// Back to the older engine without another word: its image starts its own service.
	fails(upgrade, installationValues)
	now(installationValues + olderEngine + itsTraining)
	if got := forecaster().Containers[0]; got.Image != fresh.Containers[0].Image || got.Command != nil || got.Args != nil {
		t.Errorf("the older engine after an upgrade that failed: image %s, command %q %q", got.Image, got.Command, got.Args)
	}
	// As the page says it, nothing of the failed upgrade is left: not the other volume, which may be what failed, nor its limits.
	fails(upgrade, installationValues)
	user.run(t, command(t, section, "delete deployment"))
	now(installationValues + olderEngine + itsTraining)
	if got := forecaster(); !reflect.DeepEqual(got, fresh) {
		t.Errorf("the older engine as the page brings it back:\n%+v\nwant what it was\n%+v", got, fresh)
	}

	// The model volume stays.
	now(installationValues)
	if models().DeletionTimestamp != nil {
		t.Error("the upgrade deletes the model volume that the chart keeps by default")
	}

	// One that is not to be kept stays when the page's command says so before the upgrade, and only then.
	edit(models(), `{"metadata":{"finalizers":null}}`)
	if err := c.Delete(ctx, models()); err != nil {
		t.Fatal(err)
	}
	const older, statistical = "forecaster:\n  engine: legacyLstm\n  persistence: {retain: false}\n", "forecaster:\n  persistence: {retain: false}\n"
	now(installationValues + older)
	user.run(t, command(t, section, "helm.sh/resource-policy=keep"))
	now(installationValues + statistical)
	if models().DeletionTimestamp != nil {
		t.Error("the page's command does not keep the model volume")
	}
	edit(models(), `{"metadata":{"annotations":{"helm.sh/resource-policy":null}}}`)
	now(installationValues + older)
	now(installationValues + statistical)
	if models().DeletionTimestamp == nil {
		t.Error("the page says that the upgrade deletes a model volume with forecaster.persistence.retain: false")
	}

	// A first installation that failed is repeated with the same command.
	first := guide(t, "getting-started.md")
	user.run(t, command(t, first, "uninstall pa"))
	for range 2 {
		fails(command(t, first, "--create-namespace"), installationValues)
	}
}
