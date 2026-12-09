package metrics

import (
	"sync"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// InformerKind is the fixed set of informer identities this binary publishes
// under the client-go informer_* metric families. The four kinds below are the
// complete identity set: every ReadDesire child informer shares
// InformerReadDesireKubeTargets, so informer_* cardinality never tracks the
// number or kind of ReadDesire targets.
//
// Group and version are deliberately empty in every identity. These are
// Firestore collections and a bucket of kube targets, not API resources, so no
// API group is invented. Exported series therefore carry group="" and
// version="".
type InformerKind string

const (
	// InformerApplyDesires is the informer over the applydesires collection.
	InformerApplyDesires InformerKind = "applydesires"
	// InformerDeleteDesires is the informer over the deletedesires collection.
	InformerDeleteDesires InformerKind = "deletedesires"
	// InformerReadDesires is the informer over the readdesires collection.
	InformerReadDesires InformerKind = "readdesires"
	// InformerReadDesireKubeTargets is the identity shared by every per-document
	// ReadDesire child informer, whatever kube object it watches.
	InformerReadDesireKubeTargets InformerKind = "readdesire-kube-targets"
)

// InformerIdentityName is the process-wide informer name label value.
const InformerIdentityName = "kube-applier-gcp"

// validInformerKinds is the closed set InformerIdentity accepts.
var validInformerKinds = map[InformerKind]struct{}{
	InformerApplyDesires:          {},
	InformerDeleteDesires:         {},
	InformerReadDesires:           {},
	InformerReadDesireKubeTargets: {},
}

var (
	informerMu         sync.Mutex
	informerName       *cache.InformerName
	informerNameTried  bool
	informerIdentities = map[InformerKind]cache.InformerNameAndResource{}
)

// InformerIdentity returns the memoized client-go informer identity for kind k.
// The process informer name is created once and each kind's resource is
// registered once; every later call returns the identical reserved value.
//
// Memoization is load-bearing: client-go returns an unreserved value for a
// second registration of the same GVR and logs an error, which silently
// disables that informer's metrics. For the same reason the name is never
// released or reset, at runtime or in tests.
//
// An unknown kind returns the zero, unreserved identity (metrics off) and
// registers nothing, so the identity set stays the four enumerated kinds.
func InformerIdentity(k InformerKind) cache.InformerNameAndResource {
	informerMu.Lock()
	defer informerMu.Unlock()

	if _, ok := validInformerKinds[k]; !ok {
		return cache.InformerNameAndResource{}
	}
	if id, ok := informerIdentities[k]; ok {
		return id
	}
	if !informerNameTried {
		informerNameTried = true
		name, err := cache.NewInformerName(InformerIdentityName)
		if err != nil {
			klog.Background().Error(err, "register informer name; informer metrics disabled")
		} else {
			informerName = name
		}
	}
	// A nil name yields an unreserved value from WithResource (metrics off).
	id := informerName.WithResource(schema.GroupVersionResource{Resource: string(k)})
	informerIdentities[k] = id
	return id
}
