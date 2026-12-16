/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package dqo

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingalpha "sigs.k8s.io/kueue/pkg/util/testing/v1alpha1"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

func TestDynamicQuotaOrchestratorRedistributionOrdering(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.DynamicQuotaOrchestration, true)

	now := time.Now().Truncate(time.Second)
	const ttl = 10 * time.Minute

	makeProvider := func(flavors ...kueuealpha.CapacityProviderNormalizedCapacityFlavor) *kueuealpha.CapacityProvider {
		names := make([]string, 0, len(flavors))
		for _, f := range flavors {
			names = append(names, string(f.Name))
		}
		return utiltestingalpha.MakeCapacityProvider("cp").
			ControllerName("example.com/test-provider").
			OrchestratedFlavors(names...).
			Generation(1).
			Condition(metav1.Condition{
				Type:               kueuealpha.CapacityProviderCapacitySynchronized,
				Status:             metav1.ConditionTrue,
				Reason:             "Synchronized",
				ObservedGeneration: 1,
			}).
			Capacity(utiltestingalpha.MakeNormalizedCapacity().Flavors(flavors...).Obj()).
			Obj()
	}

	makeEffective := func(rgs ...kueue.FlavorQuotas) *utiltestingapi.EffectiveQuotaStatusWrapper {
		return utiltestingapi.MakeEffectiveQuotaStatus().ResourceGroups(utiltestingapi.ResourceGroup(rgs...))
	}

	rootCohort := utiltestingapi.MakeCohort("root").
		EffectiveQuotaStatus(utiltestingapi.MakeEffectiveQuotaStatus().Obj())

	type writeSnapshot struct {
		target        string
		lendingLimits map[quotaKey]string
	}

	cases := map[string]struct {
		provider             *kueuealpha.CapacityProvider
		dqo                  *kueuealpha.DynamicQuotaOrchestrator
		cohorts              []*kueue.Cohort
		clusterQueues        []*kueue.ClusterQueue
		failTargets          map[string]error
		statusUpdateDuration time.Duration
		wantErr              error
		wantDistributed      metav1.ConditionStatus
		wantRequeueAfter     time.Duration
		wantWrites           []string
		wantMinTotals        map[quotaKey]resource.Quantity
		wantLendingSnapshots []writeSnapshot
		wantFinalQuotas      map[string]map[quotaKey]resource.Quantity
		wantFinalExp         map[string]time.Time
		retryAfterFailure    bool
		wantRetryQuotas      map[string]map[quotaKey]resource.Quantity
	}{
		"donor listed before receiver writes increase first without dipping": {
			provider: makeProvider(
				utiltestingalpha.MakeNormalizedCapacityFlavor("default").
					Resource(corev1.ResourceCPU, "1536").Obj(),
			),
			dqo: utiltestingalpha.MakeDynamicQuotaOrchestrator("dqo").
				DiscoveryProvider("cp", nil).
				SubtreeRoot(kueuealpha.CohortSubtreeRootRefKind, "root").Obj(),
			cohorts: []*kueue.Cohort{rootCohort.Clone().Obj()},
			clusterQueues: []*kueue.ClusterQueue{
				utiltestingapi.MakeClusterQueue("cq-a").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "1").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "1024").Obj()).Obj()).
					Obj(),
				utiltestingapi.MakeClusterQueue("cq-b").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "2").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "512").Obj()).Obj()).
					Obj(),
			},
			wantDistributed: metav1.ConditionTrue,
			wantWrites:      []string{"ClusterQueue/cq-b", "ClusterQueue/cq-a"},
			wantMinTotals: map[quotaKey]resource.Quantity{
				{flavor: "default", resource: corev1.ResourceCPU}: resource.MustParse("1536"),
			},
			wantFinalQuotas: map[string]map[quotaKey]resource.Quantity{
				"ClusterQueue/cq-a": {{flavor: "default", resource: corev1.ResourceCPU}: resource.MustParse("512")},
				"ClusterQueue/cq-b": {{flavor: "default", resource: corev1.ResourceCPU}: resource.MustParse("1024")},
			},
		},
		"increasing cohort is written before decreasing clusterqueue": {
			provider: makeProvider(
				utiltestingalpha.MakeNormalizedCapacityFlavor("default").
					Resource(corev1.ResourceCPU, "100").Obj(),
			),
			dqo: utiltestingalpha.MakeDynamicQuotaOrchestrator("dqo").
				DiscoveryProvider("cp", nil).
				SubtreeRoot(kueuealpha.CohortSubtreeRootRefKind, "cohort-a").Obj(),
			cohorts: []*kueue.Cohort{
				utiltestingapi.MakeCohort("cohort-a").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "3").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "50").Obj()).Obj()).
					Obj(),
			},
			clusterQueues: []*kueue.ClusterQueue{
				utiltestingapi.MakeClusterQueue("cq-a").Cohort("cohort-a").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "1").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "50").Obj()).Obj()).
					Obj(),
			},
			wantDistributed: metav1.ConditionTrue,
			wantWrites:      []string{"Cohort/cohort-a", "ClusterQueue/cq-a"},
			wantMinTotals: map[quotaKey]resource.Quantity{
				{flavor: "default", resource: corev1.ResourceCPU}: resource.MustParse("100"),
			},
			wantFinalQuotas: map[string]map[quotaKey]resource.Quantity{
				"Cohort/cohort-a":   {{flavor: "default", resource: corev1.ResourceCPU}: resource.MustParse("75")},
				"ClusterQueue/cq-a": {{flavor: "default", resource: corev1.ResourceCPU}: resource.MustParse("25")},
			},
		},
		"mixed targets raise in pass 1 and lower in pass 2 with capped lendingLimit": {
			provider: makeProvider(
				utiltestingalpha.MakeNormalizedCapacityFlavor("default").
					Resource(corev1.ResourceCPU, "30").
					Resource(corev1.ResourceMemory, "30").Obj(),
			),
			dqo: utiltestingalpha.MakeDynamicQuotaOrchestrator("dqo").
				DiscoveryProvider("cp", nil).
				SubtreeRoot(kueuealpha.CohortSubtreeRootRefKind, "root").Obj(),
			cohorts: []*kueue.Cohort{rootCohort.Clone().Obj()},
			clusterQueues: []*kueue.ClusterQueue{
				utiltestingapi.MakeClusterQueue("cq-a").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "20", "", "15").
						Resource(corev1.ResourceMemory, "30", "", "25").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "10", "", "10").
						Resource(corev1.ResourceMemory, "20", "", "20").Obj()).Obj()).
					Obj(),
				utiltestingapi.MakeClusterQueue("cq-b").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "10").
						Resource(corev1.ResourceMemory, "60").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "20").
						Resource(corev1.ResourceMemory, "10").Obj()).Obj()).
					Obj(),
			},
			wantDistributed: metav1.ConditionTrue,
			wantWrites:      []string{"ClusterQueue/cq-a", "ClusterQueue/cq-b", "ClusterQueue/cq-a", "ClusterQueue/cq-b"},
			wantMinTotals: map[quotaKey]resource.Quantity{
				{flavor: "default", resource: corev1.ResourceCPU}:    resource.MustParse("30"),
				{flavor: "default", resource: corev1.ResourceMemory}: resource.MustParse("30"),
			},
			wantLendingSnapshots: []writeSnapshot{
				{
					target: "ClusterQueue/cq-a",
					lendingLimits: map[quotaKey]string{
						{flavor: "default", resource: corev1.ResourceCPU}:    "15",
						{flavor: "default", resource: corev1.ResourceMemory}: "20",
					},
				},
				{target: "ClusterQueue/cq-b"},
				{
					target: "ClusterQueue/cq-a",
					lendingLimits: map[quotaKey]string{
						{flavor: "default", resource: corev1.ResourceCPU}:    "15",
						{flavor: "default", resource: corev1.ResourceMemory}: "10",
					},
				},
				{target: "ClusterQueue/cq-b"},
			},
			wantFinalQuotas: map[string]map[quotaKey]resource.Quantity{
				"ClusterQueue/cq-a": {
					{flavor: "default", resource: corev1.ResourceCPU}:    resource.MustParse("20"),
					{flavor: "default", resource: corev1.ResourceMemory}: resource.MustParse("10"),
				},
				"ClusterQueue/cq-b": {
					{flavor: "default", resource: corev1.ResourceCPU}:    resource.MustParse("10"),
					{flavor: "default", resource: corev1.ResourceMemory}: resource.MustParse("20"),
				},
			},
		},
		"failed increase defers decrease on same resource only": {
			provider: makeProvider(
				utiltestingalpha.MakeNormalizedCapacityFlavor("flavor-a").Resource(corev1.ResourceCPU, "100").Obj(),
				utiltestingalpha.MakeNormalizedCapacityFlavor("flavor-b").Resource(corev1.ResourceCPU, "50").Obj(),
				utiltestingalpha.MakeNormalizedCapacityFlavor("flavor-c").Resource(corev1.ResourceCPU, "10").Obj(),
			),
			dqo: utiltestingalpha.MakeDynamicQuotaOrchestrator("dqo").
				DiscoveryProvider("cp", nil).
				SubtreeRoot(kueuealpha.CohortSubtreeRootRefKind, "root").
				EffectiveQuotasTTL(ttl).Obj(),
			cohorts: []*kueue.Cohort{
				utiltestingapi.MakeCohort("root").
					EffectiveQuotaStatus(utiltestingapi.MakeEffectiveQuotaStatus().ExpirationTime(now.Add(ttl)).Obj()).Obj(),
			},
			clusterQueues: []*kueue.ClusterQueue{
				utiltestingapi.MakeClusterQueue("cq-a").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("flavor-a").Resource(corev1.ResourceCPU, "3").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("flavor-a").Resource(corev1.ResourceCPU, "50").Obj()).ExpirationTime(now.Add(ttl)).Obj()).
					Obj(),
				utiltestingapi.MakeClusterQueue("cq-b").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("flavor-a").Resource(corev1.ResourceCPU, "1").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("flavor-a").Resource(corev1.ResourceCPU, "50").Obj()).ExpirationTime(now.Add(ttl)).Obj()).
					Obj(),
				utiltestingapi.MakeClusterQueue("cq-c").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("flavor-b").Resource(corev1.ResourceCPU, "100").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("flavor-b").Resource(corev1.ResourceCPU, "100").Obj()).ExpirationTime(now.Add(ttl)).Obj()).
					Obj(),
				utiltestingapi.MakeClusterQueue("cq-d").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("flavor-c").Resource(corev1.ResourceCPU, "10").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("flavor-c").Resource(corev1.ResourceCPU, "10").Obj()).ExpirationTime(now.Add(2 * time.Minute)).Obj()).
					Obj(),
			},
			failTargets:     map[string]error{"ClusterQueue/cq-a": errInjectedStatusUpdate},
			wantErr:         errInjectedStatusUpdate,
			wantDistributed: metav1.ConditionUnknown,
			wantWrites:      []string{"ClusterQueue/cq-a", "ClusterQueue/cq-c", "ClusterQueue/cq-d"},
			wantFinalQuotas: map[string]map[quotaKey]resource.Quantity{
				"ClusterQueue/cq-a": {{flavor: "flavor-a", resource: corev1.ResourceCPU}: resource.MustParse("50")},
				"ClusterQueue/cq-b": {{flavor: "flavor-a", resource: corev1.ResourceCPU}: resource.MustParse("50")},
				"ClusterQueue/cq-c": {{flavor: "flavor-b", resource: corev1.ResourceCPU}: resource.MustParse("50")},
				"ClusterQueue/cq-d": {{flavor: "flavor-c", resource: corev1.ResourceCPU}: resource.MustParse("10")},
			},
			wantFinalExp: map[string]time.Time{
				"ClusterQueue/cq-d": now.Add(ttl),
			},
			retryAfterFailure: true,
			wantRetryQuotas: map[string]map[quotaKey]resource.Quantity{
				"ClusterQueue/cq-a": {{flavor: "flavor-a", resource: corev1.ResourceCPU}: resource.MustParse("75")},
				"ClusterQueue/cq-b": {{flavor: "flavor-a", resource: corev1.ResourceCPU}: resource.MustParse("25")},
			},
		},
		"failed pass 1 on mixed target skips its pass 2 and defers peer decrease": {
			provider: makeProvider(
				utiltestingalpha.MakeNormalizedCapacityFlavor("default").
					Resource(corev1.ResourceCPU, "30").
					Resource(corev1.ResourceMemory, "30").Obj(),
			),
			dqo: utiltestingalpha.MakeDynamicQuotaOrchestrator("dqo").
				DiscoveryProvider("cp", nil).
				SubtreeRoot(kueuealpha.CohortSubtreeRootRefKind, "root").Obj(),
			cohorts: []*kueue.Cohort{rootCohort.Clone().Obj()},
			clusterQueues: []*kueue.ClusterQueue{
				utiltestingapi.MakeClusterQueue("cq-a").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "20").
						Resource(corev1.ResourceMemory, "10").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "10").
						Resource(corev1.ResourceMemory, "20").Obj()).Obj()).
					Obj(),
				utiltestingapi.MakeClusterQueue("cq-b").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "10").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "20").Obj()).Obj()).
					Obj(),
				utiltestingapi.MakeClusterQueue("cq-c").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceMemory, "20").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceMemory, "10").Obj()).Obj()).
					Obj(),
			},
			failTargets:     map[string]error{"ClusterQueue/cq-a": errInjectedStatusUpdate},
			wantErr:         errInjectedStatusUpdate,
			wantDistributed: metav1.ConditionUnknown,
			wantWrites:      []string{"ClusterQueue/cq-a", "ClusterQueue/cq-c"},
			wantFinalQuotas: map[string]map[quotaKey]resource.Quantity{
				"ClusterQueue/cq-a": {
					{flavor: "default", resource: corev1.ResourceCPU}:    resource.MustParse("10"),
					{flavor: "default", resource: corev1.ResourceMemory}: resource.MustParse("20"),
				},
				"ClusterQueue/cq-b": {{flavor: "default", resource: corev1.ResourceCPU}: resource.MustParse("20")},
				"ClusterQueue/cq-c": {{flavor: "default", resource: corev1.ResourceMemory}: resource.MustParse("20")},
			},
		},
		"initial distribution compares against spec nominal quota": {
			provider: makeProvider(
				utiltestingalpha.MakeNormalizedCapacityFlavor("flavor-a").Resource(corev1.ResourceCPU, "50").Obj(),
				utiltestingalpha.MakeNormalizedCapacityFlavor("flavor-b").Resource(corev1.ResourceCPU, "50").Obj(),
			),
			dqo: utiltestingalpha.MakeDynamicQuotaOrchestrator("dqo").
				DiscoveryProvider("cp", nil).
				SubtreeRoot(kueuealpha.CohortSubtreeRootRefKind, "root").Obj(),
			cohorts: []*kueue.Cohort{rootCohort.Clone().Obj()},
			clusterQueues: []*kueue.ClusterQueue{
				utiltestingapi.MakeClusterQueue("cq-a").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("flavor-a").Resource(corev1.ResourceCPU, "100").Obj()).
					Obj(),
				utiltestingapi.MakeClusterQueue("cq-b").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("flavor-b").Resource(corev1.ResourceCPU, "10").Obj()).
					Obj(),
			},
			wantDistributed: metav1.ConditionTrue,
			wantWrites:      []string{"ClusterQueue/cq-b", "ClusterQueue/cq-a"},
		},
		"expired effective quotas compare against spec nominal quota": {
			provider: makeProvider(
				utiltestingalpha.MakeNormalizedCapacityFlavor("flavor-a").Resource(corev1.ResourceCPU, "50").Obj(),
				utiltestingalpha.MakeNormalizedCapacityFlavor("flavor-b").Resource(corev1.ResourceCPU, "50").Obj(),
			),
			dqo: utiltestingalpha.MakeDynamicQuotaOrchestrator("dqo").
				DiscoveryProvider("cp", nil).
				SubtreeRoot(kueuealpha.CohortSubtreeRootRefKind, "root").Obj(),
			cohorts: []*kueue.Cohort{rootCohort.Clone().Obj()},
			clusterQueues: []*kueue.ClusterQueue{
				utiltestingapi.MakeClusterQueue("cq-a").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("flavor-a").Resource(corev1.ResourceCPU, "100").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("flavor-a").Resource(corev1.ResourceCPU, "10").Obj()).Obj()).
					Condition(kueue.EffectiveQuotaActive, metav1.ConditionFalse, kueue.EffectiveQuotaActiveReasonExpired, "expired").Obj(),
				utiltestingapi.MakeClusterQueue("cq-b").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("flavor-b").Resource(corev1.ResourceCPU, "10").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("flavor-b").Resource(corev1.ResourceCPU, "100").Obj()).Obj()).
					Condition(kueue.EffectiveQuotaActive, metav1.ConditionFalse, kueue.EffectiveQuotaActiveReasonExpired, "expired").Obj(),
			},
			wantDistributed: metav1.ConditionTrue,
			wantWrites:      []string{"ClusterQueue/cq-b", "ClusterQueue/cq-a"},
		},
		"mixed target with TTL uses pass 2 expiration for earliest requeue": {
			provider: makeProvider(
				utiltestingalpha.MakeNormalizedCapacityFlavor("default").
					Resource(corev1.ResourceCPU, "30").
					Resource(corev1.ResourceMemory, "30").Obj(),
			),
			dqo: utiltestingalpha.MakeDynamicQuotaOrchestrator("dqo").
				DiscoveryProvider("cp", nil).
				SubtreeRoot(kueuealpha.CohortSubtreeRootRefKind, "root").
				EffectiveQuotasTTL(ttl).Obj(),
			cohorts: []*kueue.Cohort{
				utiltestingapi.MakeCohort("root").
					EffectiveQuotaStatus(utiltestingapi.MakeEffectiveQuotaStatus().ExpirationTime(now.Add(2 * time.Minute)).Obj()).Obj(),
			},
			clusterQueues: []*kueue.ClusterQueue{
				utiltestingapi.MakeClusterQueue("cq-a").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "20").
						Resource(corev1.ResourceMemory, "10").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "10").
						Resource(corev1.ResourceMemory, "20").Obj()).ExpirationTime(now.Add(ttl)).Obj()).
					Obj(),
				utiltestingapi.MakeClusterQueue("cq-b").Cohort("root").
					ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "10").
						Resource(corev1.ResourceMemory, "20").Obj()).
					EffectiveQuotaStatus(makeEffective(*utiltestingapi.MakeFlavorQuotas("default").
						Resource(corev1.ResourceCPU, "20").
						Resource(corev1.ResourceMemory, "10").Obj()).ExpirationTime(now.Add(ttl)).Obj()).
					Obj(),
			},
			statusUpdateDuration: 10 * time.Second,
			wantDistributed:      metav1.ConditionTrue,
			wantWrites:           []string{"ClusterQueue/cq-a", "ClusterQueue/cq-b", "ClusterQueue/cq-a", "ClusterQueue/cq-b", "Cohort/root"},
			// Pass 1 writes cq-a at t=0 and cq-b at t=10s. Pass 2 writes cq-a at t=20s
			// (exp=10m20s), cq-b at t=30s (exp=10m30s), and renews root at t=40s
			// (exp=10m40s). The DQO status write runs at t=50s, leaving clock at t=60s.
			// Earliest final expiration is cq-a's pass-2 write at 10m20s.
			wantRequeueAfter: ttl/2 + 20*time.Second - 60*time.Second,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, _ := utiltesting.ContextWithLog(t)
			fakeClock := testingclock.NewFakeClock(now)

			objects := []client.Object{tc.provider, tc.dqo}
			for _, c := range tc.cohorts {
				objects = append(objects, c)
			}
			for _, cq := range tc.clusterQueues {
				objects = append(objects, cq)
			}

			injectFailures := true
			var writes []string
			var snapshots []writeSnapshot
			cl := utiltesting.NewClientBuilder().
				WithObjects(objects...).
				WithStatusSubresource(objects...).
				WithInterceptorFuncs(interceptor.Funcs{
					SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
						if sub != "status" {
							return c.SubResource(sub).Update(ctx, obj, opts...)
						}
						if tc.statusUpdateDuration > 0 {
							defer fakeClock.Step(tc.statusUpdateDuration)
						}
						var target string
						var eq *kueue.EffectiveQuotaStatus
						switch o := obj.(type) {
						case *kueue.ClusterQueue:
							target = "ClusterQueue/" + o.Name
							eq = o.Status.EffectiveQuotas
						case *kueue.Cohort:
							target = "Cohort/" + o.Name
							eq = o.Status.EffectiveQuotas
						default:
							return c.SubResource(sub).Update(ctx, obj, opts...)
						}
						writes = append(writes, target)
						if injectFailures {
							if err, ok := tc.failTargets[target]; ok {
								return err
							}
						}
						if err := c.SubResource(sub).Update(ctx, obj, opts...); err != nil {
							return err
						}
						if len(tc.wantLendingSnapshots) > 0 && eq != nil {
							snap := writeSnapshot{target: target}
							for _, rg := range eq.ResourceGroups {
								for _, f := range rg.Flavors {
									for _, r := range f.Resources {
										if r.LendingLimit != nil {
											if snap.lendingLimits == nil {
												snap.lendingLimits = make(map[quotaKey]string)
											}
											snap.lendingLimits[quotaKey{flavor: kueuealpha.ResourceFlavorReference(f.Name), resource: r.Name}] = r.LendingLimit.String()
										}
									}
								}
							}
							snapshots = append(snapshots, snap)
						}
						for key, minTotal := range tc.wantMinTotals {
							total := sumPersistedNominal(ctx, t, c, key)
							if total.Cmp(minTotal) < 0 {
								t.Errorf("after write %d (%s), total %v = %s, want >= %s", len(writes), target, key, total.String(), minTotal.String())
							}
						}
						return nil
					},
				}).Build()

			r := NewReconciler(cl, WithClock(fakeClock))
			req := reconcile.Request{Name: tc.dqo.Name}
			res, err := r.Reconcile(ctx, req)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Reconcile() error = %v, want %v", err, tc.wantErr)
			}
			if diff := cmp.Diff(tc.wantWrites, writes); diff != "" {
				t.Errorf("status write order mismatch (-want +got):\n%s", diff)
			}
			if len(tc.wantLendingSnapshots) > 0 {
				if diff := cmp.Diff(tc.wantLendingSnapshots, snapshots, cmp.AllowUnexported(writeSnapshot{}, quotaKey{})); diff != "" {
					t.Errorf("lendingLimit snapshots mismatch (-want +got):\n%s", diff)
				}
			}
			if tc.wantRequeueAfter > 0 && res.RequeueAfter != tc.wantRequeueAfter {
				t.Errorf("RequeueAfter = %v, want %v", res.RequeueAfter, tc.wantRequeueAfter)
			}

			var actualDQO kueuealpha.DynamicQuotaOrchestrator
			if err := cl.Get(ctx, client.ObjectKeyFromObject(tc.dqo), &actualDQO); err != nil {
				t.Fatal(err)
			}
			cond := apimeta.FindStatusCondition(actualDQO.Status.Conditions, kueuealpha.DynamicQuotaOrchestratorDistributed)
			if cond == nil || cond.Status != tc.wantDistributed {
				t.Errorf("Distributed condition = %+v, want status %s", cond, tc.wantDistributed)
			}

			assertPersistedQuotas(ctx, t, cl, tc.wantFinalQuotas, tc.wantFinalExp)

			if tc.wantErr == nil {
				writes = nil
				if _, err := r.Reconcile(ctx, req); err != nil {
					t.Fatalf("second no-op Reconcile() error = %v", err)
				}
				if len(writes) != 0 {
					t.Errorf("second no-op Reconcile() performed unexpected writes: %v", writes)
				}
			}

			if tc.retryAfterFailure {
				injectFailures = false
				if _, err := r.Reconcile(ctx, req); err != nil {
					t.Fatalf("retry Reconcile() error = %v", err)
				}
				assertPersistedQuotas(ctx, t, cl, tc.wantRetryQuotas, nil)
				if err := cl.Get(ctx, client.ObjectKeyFromObject(tc.dqo), &actualDQO); err != nil {
					t.Fatal(err)
				}
				cond = apimeta.FindStatusCondition(actualDQO.Status.Conditions, kueuealpha.DynamicQuotaOrchestratorDistributed)
				if cond == nil || cond.Status != metav1.ConditionTrue {
					t.Errorf("Distributed condition after retry = %+v, want True", cond)
				}
			}
		})
	}
}

func sumPersistedNominal(ctx context.Context, t *testing.T, c client.Client, key quotaKey) resource.Quantity {
	t.Helper()
	var total resource.Quantity
	var cqs kueue.ClusterQueueList
	if err := c.List(ctx, &cqs); err != nil {
		t.Fatal(err)
	}
	for _, cq := range cqs.Items {
		if cq.Status.EffectiveQuotas != nil {
			total.Add(indexNominalQuotas(cq.Status.EffectiveQuotas.ResourceGroups)[key])
		}
	}
	var cohorts kueue.CohortList
	if err := c.List(ctx, &cohorts); err != nil {
		t.Fatal(err)
	}
	for _, cohort := range cohorts.Items {
		if cohort.Status.EffectiveQuotas != nil {
			total.Add(indexNominalQuotas(cohort.Status.EffectiveQuotas.ResourceGroups)[key])
		}
	}
	return total
}

func assertPersistedQuotas(ctx context.Context, t *testing.T, c client.Client, wantQuotas map[string]map[quotaKey]resource.Quantity, wantExp map[string]time.Time) {
	t.Helper()
	getEQ := func(target string) *kueue.EffectiveQuotaStatus {
		if name, ok := strings.CutPrefix(target, "ClusterQueue/"); ok {
			var cq kueue.ClusterQueue
			if err := c.Get(ctx, client.ObjectKey{Name: name}, &cq); err != nil {
				t.Fatal(err)
			}
			return cq.Status.EffectiveQuotas
		}
		var cohort kueue.Cohort
		if err := c.Get(ctx, client.ObjectKey{Name: strings.TrimPrefix(target, "Cohort/")}, &cohort); err != nil {
			t.Fatal(err)
		}
		return cohort.Status.EffectiveQuotas
	}
	for target, wantMap := range wantQuotas {
		eq := getEQ(target)
		if eq == nil {
			t.Fatalf("%s effectiveQuotas is nil", target)
		}
		gotMap := indexNominalQuotas(eq.ResourceGroups)
		for key, want := range wantMap {
			if got := gotMap[key]; !got.Equal(want) {
				t.Errorf("%s %v = %s, want %s", target, key, got.String(), want.String())
			}
		}
	}
	for target, want := range wantExp {
		eq := getEQ(target)
		if eq == nil || eq.ExpirationTime == nil {
			t.Fatalf("%s expirationTime is nil", target)
		}
		if !eq.ExpirationTime.Time.Equal(want) {
			t.Errorf("%s expirationTime = %v, want %v", target, eq.ExpirationTime.Time, want)
		}
	}
}
