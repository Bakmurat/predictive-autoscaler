package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/discovery"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	autoscalerv1alpha1 "predictive-autoscaler/api/v1alpha1"
	"predictive-autoscaler/controllers"
)

const Version = "v4.2.0"

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(autoscalerv1alpha1.AddToScheme(scheme))
}

// leaderElectionID is the Lease the operator elects on. It is not the legacy operator's "predictive-autoscaler-leader",
// so both can run side by side during the API-group migration without one blocking the other (docs/upgrading.md).
const leaderElectionID = "predictive-autoscaler.autoscaling.devkuban.com"

// An operator that cannot renew its Lease within the renew deadline ends itself, and the next process starts with an empty
// memory: it holds every scale-down until it has seen enough again. The usual 10 s are less than an API server is away
// during an upgrade or a slow moment of etcd. The price: after a crash (a normal stop releases the Lease) the next process
// waits up to a minute, about one decision.
var (
	leaderLeaseDuration = 60 * time.Second
	leaderRenewDeadline = 40 * time.Second
	leaderRetryPeriod   = 5 * time.Second
)

func main() {
	// Not the operator but a second, short process in its pod, which only reads: /manager check <namespace>/<autoscaler>.
	if len(os.Args) > 1 && os.Args[1] == "check" {
		os.Exit(controllers.Check(os.Args[2:], scheme, leaderElectionID, os.Stdout, os.Stderr))
	}

	var metricsAddr string
	var enableLeaderElection bool
	var leaderElectionNamespace string
	var probeAddr string

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true,
		"Leader election: only the instance holding the Lease reconciles, so the pods of one installation (a rolling "+
			"update, two replicas) never both write. Installations whose watched namespaces overlap must share the same "+
			"Lease namespace. Set false only for a single local run.")
	flag.StringVar(&leaderElectionNamespace, "leader-election-namespace", "",
		"Namespace of the leader-election Lease (default: the pod's own namespace; required outside a cluster).")

	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	if flag.NArg() > 0 { // a slip in "check" would start a second operator here, and no flag behind such a word is read
		fmt.Fprintf(os.Stderr, "manager: %q is no command. There is one: /manager check <namespace>/<name>\n", flag.Arg(0))
		os.Exit(2)
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	setupLog.Info("Starting predictive-operator", "version", Version)

	// WATCH_NAMESPACES (comma-separated) restricts the manager's cache, and therefore the
	// reconciler, to those namespaces. Empty means cluster-wide (the historical behaviour).
	// Used by the benchmark so that a second operator instance can be exercised in an
	// isolated namespace without both instances reconciling the same objects.
	mgrOpts := ctrl.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: metricsAddr}, // plain HTTP, as before
		HealthProbeBindAddress:  probeAddr,
		LeaderElection:          enableLeaderElection,
		LeaderElectionID:        leaderElectionID,
		LeaderElectionNamespace: leaderElectionNamespace,
		LeaseDuration:           &leaderLeaseDuration,
		RenewDeadline:           &leaderRenewDeadline,
		RetryPeriod:             &leaderRetryPeriod,
		// The manager exits right after it stops, so releasing the Lease on shutdown is safe and hands over at once.
		LeaderElectionReleaseOnCancel: true,
		MapperProvider:                controllers.NewRESTMapper,
	}
	if namespaces := controllers.WatchNamespacesFromEnv(); namespaces != nil {
		watched := map[string]cache.Config{}
		for _, ns := range namespaces {
			watched[ns] = cache.Config{}
		}
		mgrOpts.Cache = cache.Options{DefaultNamespaces: watched}
		setupLog.Info("Restricting watches to namespaces", "namespaces", namespaces)
	}
	// A write allowlist that cannot be read exactly stops the operator here, before anything can be scaled.
	writeAllowlist, err := controllers.WriteAllowlistFromEnv()
	if err != nil {
		setupLog.Error(err, "unable to read the write allowlist")
		os.Exit(1)
	}
	if writeAllowlist != nil {
		setupLog.Info("Replica writes are limited to the write allowlist", "targets", writeAllowlist.Len())
	}
	centralUse, err := controllers.CentralForecastUseFromEnv()
	if err != nil {
		setupLog.Error(err, "unable to read the central forecast release")
		os.Exit(1)
	}
	setupLog.Info("Central forecasts", "usedInDecisions", centralUse)
	workers, err := controllers.WorkersFromEnv()
	if err != nil {
		setupLog.Error(err, "unable to read how many autoscalers are decided at the same time")
		os.Exit(1)
	}
	setupLog.Info("Autoscalers decided at the same time", "workers", workers)
	restConfig := ctrl.GetConfigOrDie()

	// The CRD revision gate runs BEFORE the manager exists: ctrl.NewManager already binds the probe and metrics ports
	// (so the gate's own probe server could not), and nothing may campaign for leadership or start a controller until
	// the installed CRD is one this operator works with. Meanwhile the probes report alive and not ready. A direct,
	// uncached client reads the CRD's metadata (found by the kind smoke test, 2026-10-10).
	ctx := ctrl.SetupSignalHandler()
	gateClient, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		setupLog.Error(err, "unable to create the client for the CRD gate")
		os.Exit(1)
	}
	if err := controllers.WaitForCRDRevision(ctx, gateClient, controllers.RequiredCRDRevision, probeAddr, setupLog); err != nil {
		setupLog.Error(err, "stopped while waiting for a compatible CRD")
		os.Exit(1)
	}

	mgr, err := ctrl.NewManager(restConfig, mgrOpts)
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}

	// Uncached discovery for the coexistence check (optional KEDA/VPA APIs); the check's context bounds each request,
	// and the request timeout is a backstop.
	discoveryConfig := rest.CopyConfig(restConfig)
	discoveryConfig.Timeout = 10 * time.Second
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(discoveryConfig)
	if err != nil {
		setupLog.Error(err, "unable to create the discovery client")
		os.Exit(1)
	}

	reconciler := &controllers.PredictiveAutoscalerReconciler{
		Client:    mgr.GetClient(),
		Scheme:    mgr.GetScheme(),
		Log:       ctrl.Log.WithName("controllers").WithName("PredictiveAutoscaler"),
		Recorder:  mgr.GetEventRecorder("predictive-autoscaler"),
		APIReader: mgr.GetAPIReader(),
		Discovery: controllers.RESTDiscovery{Client: discoveryClient.RESTClient()},

		CentralForecastUse: centralUse,
		WriteAllowlist:     writeAllowlist,
		Workers:            workers,
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "PredictiveAutoscaler")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", reconciler.Alive); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
