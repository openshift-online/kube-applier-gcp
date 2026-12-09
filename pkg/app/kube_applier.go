package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	_ "k8s.io/component-base/metrics/prometheus/clientgo"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	kuberuntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/component-base/metrics/legacyregistry"
	"k8s.io/klog/v2"
	utilsclock "k8s.io/utils/clock"

	"github.com/openshift-online/kube-applier-gcp/internal/statuscache"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/apply_desire"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/delete_desire"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/read_desire_manager"
)

const (
	healthCheckTimeout  = 20 * time.Second
	httpShutdownTimeout = 31 * time.Second
)

// Run serves /healthz and /metrics, then runs the controllers under a
// leader-election lease. Run returns when ctx is cancelled or leader election
// exits.
func (o *Options) Run(ctx context.Context) error {
	logger := klog.FromContext(ctx)
	logger.Info(fmt.Sprintf("%s starting on management cluster %q", AppShortDescriptionName, o.ManagementCluster))

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(fmt.Errorf("Run returned"))

	kuberuntime.ReallyCrash = o.ExitOnPanic

	electionChecker := leaderelection.NewLeaderHealthzAdaptor(healthCheckTimeout)

	var healthzServer, metricsServer *http.Server

	errCh := make(chan error, 3)
	wg := sync.WaitGroup{}

	if o.HealthzServerListenAddress != "" {
		healthzServer = &http.Server{Addr: o.HealthzServerListenAddress, Handler: o.newHealthzMux(logger, electionChecker)}
		wg.Add(1)
		go func() {
			defer kuberuntime.HandleCrash()
			defer wg.Done()
			logger.Info(fmt.Sprintf("healthz server listening on %s", o.HealthzServerListenAddress))
			errCh <- healthzServer.ListenAndServe()
		}()
	}

	if o.MetricsServerListenAddress != "" {
		metricsServer = &http.Server{Addr: o.MetricsServerListenAddress, Handler: o.newMetricsMux()}
		wg.Add(1)
		go func() {
			defer kuberuntime.HandleCrash()
			defer wg.Done()
			logger.Info(fmt.Sprintf("metrics server listening on %s", o.MetricsServerListenAddress))
			errCh <- metricsServer.ListenAndServe()
		}()
	}

	wg.Add(1)
	go func() {
		defer kuberuntime.HandleCrash()
		defer wg.Done()
		err := o.runControllersUnderLeaderElection(ctx, electionChecker)
		cancel(fmt.Errorf("leader election exited"))
		errCh <- err
	}()

	<-ctx.Done()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), httpShutdownTimeout)
	defer shutdownCancel()
	_ = shutdownHTTPServer(shutdownCtx, metricsServer, "metrics server")
	_ = shutdownHTTPServer(shutdownCtx, healthzServer, "healthz server")

	wg.Wait()
	close(errCh)

	errs := []error{}
	for err := range errCh {
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errs = append(errs, err)
		}
	}
	logger.Info(fmt.Sprintf("%s stopped", AppShortDescriptionName))
	return errors.Join(errs...)
}

// wiredControllers is everything runControllersUnderLeaderElection runs once
// elected.
type wiredControllers struct {
	// db is the status-observing client every controller and cleaner received.
	db          *statuscache.Client
	apply       *apply_desire.ApplyDesireController
	delete      *delete_desire.DeleteDesireController
	readManager *read_desire_manager.ReadDesireInformerManagingController
	// synced are the informer sync predicates to wait for before starting the
	// controllers.
	synced []cache.InformerSynced
}

// wireControllers builds the three controllers over a status-observing database
// client and registers the desire collector. It starts nothing and reads
// nothing from Firestore, so a standby replica can call it. It is a seam so a
// test can check the production wiring: a controller handed the undecorated
// status CRUD, or a missing collector registration, would leave the desire
// families absent on the leader forever.
func (o *Options) wireControllers() (*wiredControllers, error) {
	// db observes every status read and write the controllers make, so the
	// desire gauges need no Firestore access of their own.
	db := statuscache.NewClient(o.KubeApplierDBClient)

	applyInformer, _ := o.Informers.ApplyDesires()
	deleteInformer, _ := o.Informers.DeleteDesires()
	readInformer, _ := o.Informers.ReadDesires()

	applyCtl, err := apply_desire.NewApplyDesireController(
		applyInformer, o.DynamicClient,
		db.ApplyDesireSpecs(), db.ApplyDesireStatus(),
		apply_desire.Config{})
	if err != nil {
		return nil, fmt.Errorf("apply controller: %w", err)
	}
	deleteCtl, err := delete_desire.NewDeleteDesireController(
		deleteInformer, o.DynamicClient,
		db.DeleteDesireSpecs(), db.DeleteDesireStatus(),
		delete_desire.Config{})
	if err != nil {
		return nil, fmt.Errorf("delete controller: %w", err)
	}
	readMgr, err := read_desire_manager.NewReadDesireInformerManagingController(
		readInformer, o.DynamicClient,
		db.ReadDesireSpecs(), db.ReadDesireStatus(),
		read_desire_manager.Config{})
	if err != nil {
		return nil, fmt.Errorf("read manager: %w", err)
	}

	// Registered before the elector runs so a standby serves the desire
	// families as absent rather than zero. Register, not MustRegister, so a
	// repeated registration is an error and not a panic.
	if err := o.metricsRegisterer().Register(newDesireCollector(utilsclock.RealClock{}, o.Informers, db)); err != nil {
		return nil, fmt.Errorf("register desire collector: %w", err)
	}

	return &wiredControllers{
		db:          db,
		apply:       applyCtl,
		delete:      deleteCtl,
		readManager: readMgr,
		synced:      []cache.InformerSynced{applyInformer.HasSynced, deleteInformer.HasSynced, readInformer.HasSynced},
	}, nil
}

// runControllersUnderLeaderElection wires the three controllers and runs them
// inside the leader-election callback. Informers are started inside the
// callback: a non-leader replica should not be reading Firestore.
func (o *Options) runControllersUnderLeaderElection(
	ctx context.Context, electionChecker *leaderelection.HealthzAdaptor,
) error {
	logger := klog.FromContext(ctx)

	wired, err := o.wireControllers()
	if err != nil {
		return err
	}

	le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:          o.LeaderElectionLock,
		LeaseDuration: leaderElectionLeaseDuration,
		RenewDeadline: leaderElectionRenewDeadline,
		RetryPeriod:   leaderElectionRetryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(ctx context.Context) {
				logger.Info("acquired leader election lease; starting informers and controllers")
				go o.Informers.RunWithContext(ctx)

				if !cache.WaitForCacheSync(ctx.Done(), wired.synced...) {
					logger.Info("informer caches did not sync; aborting controller startup")
					return
				}

				go wired.apply.Run(ctx, threadsApply)
				go wired.delete.Run(ctx, threadsDelete)
				go wired.readManager.Run(ctx, threadsReadManager)
			},
			OnStoppedLeading: func() {
				logger.Info("lost leader election lease")
			},
		},
		ReleaseOnCancel: true,
		WatchDog:        electionChecker,
		Name:            "kube-applier",
	})
	if err != nil {
		return err
	}
	le.Run(ctx)
	return nil
}

// healthChecker is the part of the leader-election health adaptor that the
// /healthz handler needs.
type healthChecker interface {
	Check(req *http.Request) error
}

// newHealthzMux builds the /healthz handler, including the kube_applier_health
// gauge it drives. Run serves it, and the exposition test serves the same mux,
// so a change to how the gauge is registered or set shows up in both.
func (o *Options) newHealthzMux(logger klog.Logger, checker healthChecker) *http.ServeMux {
	healthGauge := newHealthGauge(o.metricsRegisterer())
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := checker.Check(r); err != nil {
			logger.Error(err, "readiness probe failed")
			http.Error(w, "lease not renewed", http.StatusServiceUnavailable)
			healthGauge.Set(0)
			return
		}
		w.WriteHeader(http.StatusOK)
		healthGauge.Set(1)
	})
	return mux
}

// newMetricsMux builds the /metrics handler. Run serves it, and the exposition
// test scrapes the same mux, so the test sees what Prometheus would see.
func (o *Options) newMetricsMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.InstrumentMetricHandler(
		o.metricsRegisterer(),
		promhttp.HandlerFor(prometheus.Gatherers{o.metricsGatherer()}, promhttp.HandlerOpts{}),
	))
	return mux
}

// newHealthGauge builds the kube_applier_health gauge on reg.
func newHealthGauge(reg prometheus.Registerer) prometheus.Gauge {
	return promauto.With(reg).NewGauge(prometheus.GaugeOpts{
		Name: "kube_applier_health", Help: "kube_applier_health is 1 when healthy",
	})
}

func (o *Options) metricsRegisterer() prometheus.Registerer {
	if o.MetricsRegisterer != nil {
		return o.MetricsRegisterer
	}
	return legacyregistry.Registerer()
}

func (o *Options) metricsGatherer() prometheus.Gatherer {
	if o.MetricsGatherer != nil {
		return o.MetricsGatherer
	}
	return legacyregistry.DefaultGatherer
}

func shutdownHTTPServer(ctx context.Context, server *http.Server, name string) error {
	if server == nil {
		return nil
	}
	logger := klog.FromContext(ctx)
	logger.Info(fmt.Sprintf("shutting down %s", name))
	if err := server.Shutdown(ctx); err != nil {
		logger.Error(err, fmt.Sprintf("failed to shut down %s", name))
		return err
	}
	logger.Info(fmt.Sprintf("%s shut down completed", name))
	return nil
}
