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

package fairsharing

import (
	"fmt"
	"slices"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"

	config "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/features"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	"sigs.k8s.io/kueue/pkg/workload"
	"sigs.k8s.io/kueue/test/util/behavioral"
)

// These specs show two setups in which Fair Sharing preemption never settles.
// Both use the default preemptionStrategies, one resource and one ResourceFlavor,
// and no workload arrives or finishes.
//
// The "loops" specs pass while the problem is present: they finish each eviction,
// wait for the next preemption, and check that all 15 preemptions are steps of the
// expected cycle. The "does not preempt" specs use only LessThanOrEqualToFinalShare.
var _ = ginkgo.Describe("Fair Sharing preemption loop", ginkgo.Label("feature:fairsharing"), func() {
	const rounds = 15

	var (
		ns             *corev1.Namespace
		defaultFlavor  *kueue.ResourceFlavor
		cqsToClean     []*kueue.ClusterQueue
		cohortsToClean []*kueue.Cohort
	)

	startManager := func(strategies ...config.PreemptionStrategy) {
		ginkgo.GinkgoHelper()
		fwk.StartManagerForSpec(ctx, cfg, managerAndSchedulerSetupWithFairSharing(&config.FairSharing{
			PreemptionStrategies: strategies,
		}, nil))
		defaultFlavor = utiltestingapi.MakeResourceFlavor("default").Obj()
		behavioral.MustCreate(ctx, k8sClient, defaultFlavor)
		ns = behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "fs-loop-")
	}

	ginkgo.AfterEach(func() {
		if ns != nil {
			gomega.Expect(behavioral.DeleteWorkloadsInNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
			gomega.Expect(behavioral.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
			ns = nil
		}
		for _, cq := range cqsToClean {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
		}
		cqsToClean = nil
		for _, ch := range slices.Backward(cohortsToClean) {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, ch, true)
		}
		cohortsToClean = nil
		if defaultFlavor != nil {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, defaultFlavor, true)
			defaultFlavor = nil
		}
	})

	createCohort := func(name string, parent *kueue.Cohort, weight string) *kueue.Cohort {
		ginkgo.GinkgoHelper()
		w := utiltestingapi.MakeCohort(kueue.CohortReference(name + "-" + ns.Name))
		if parent != nil {
			w = w.Parent(kueue.CohortReference(parent.Name))
		}
		if weight != "" {
			w = w.FairWeight(resource.MustParse(weight))
		}
		ch := w.Obj()
		behavioral.MustCreate(ctx, k8sClient, ch)
		cohortsToClean = append(cohortsToClean, ch)
		return ch
	}

	createRoot := func() *kueue.Cohort {
		ginkgo.GinkgoHelper()
		root := utiltestingapi.MakeCohort(kueue.CohortReference("root-" + ns.Name)).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, root)
		cohortsToClean = append(cohortsToClean, root)
		return root
	}

	queue := func(name string, cohort *kueue.Cohort) *utiltestingapi.ClusterQueueWrapper {
		return utiltestingapi.MakeClusterQueue(name + "-" + ns.Name).
			Cohort(kueue.CohortReference(cohort.Name)).
			QueueingStrategy(kueue.BestEffortFIFO).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "0").Obj()).
			Preemption(kueue.ClusterQueuePreemption{
				ReclaimWithinCohort: kueue.PreemptionPolicyAny,
				WithinClusterQueue:  kueue.PreemptionPolicyNever,
			})
	}

	createQueue := func(cq *kueue.ClusterQueue, localName string) *kueue.LocalQueue {
		ginkgo.GinkgoHelper()
		behavioral.MustCreate(ctx, k8sClient, cq)
		cqsToClean = append(cqsToClean, cq)
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cq)
		lq := utiltestingapi.MakeLocalQueue(localName, ns.Name).ClusterQueue(cq.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, lq)
		return lq
	}

	createWorkload := func(name string, lq *kueue.LocalQueue, priority int32, cpu string) *kueue.Workload {
		ginkgo.GinkgoHelper()
		wl := utiltestingapi.MakeWorkload(name, ns.Name).
			Queue(kueue.LocalQueueName(lq.Name)).
			Priority(priority).
			Request(corev1.ResourceCPU, cpu).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, wl)
		return wl
	}

	// createHierarchicalCohorts sets up:
	//   root (10 CPU)
	//   +-- cohort x (weight 1)
	//   |   +-- cq x1 (weight 1): w1 (6 CPU, priority 0, admitted first)
	//   |   +-- cq x2 (weight 2): w2 (8 CPU, priority 0)
	//   +-- cq y (weight 1): wy (7 CPU, priority 0)
	//
	// Only one workload fits at a time. A share is 1000 * borrowed / 10 CPU / weight:
	//   - w2 preempts w1: x2 with w2 is 400, x1 is 600 (compared inside x)
	//   - wy preempts w2: y with wy is 700, x is 800 (compared under root)
	//   - w1 preempts wy: x with w1 is 600, y is 700 (compared under root)
	createHierarchicalCohorts := func() ([]*kueue.Workload, []string) {
		ginkgo.GinkgoHelper()
		root := createRoot()
		x := createCohort("x", root, "1")
		lqX1 := createQueue(queue("x1", x).FairWeight(resource.MustParse("1")).Obj(), "x1")
		lqX2 := createQueue(queue("x2", x).FairWeight(resource.MustParse("2")).Obj(), "x2")
		lqY := createQueue(queue("y", root).FairWeight(resource.MustParse("1")).Obj(), "y")

		w1 := createWorkload("w1", lqX1, 0, "6")
		behavioral.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, w1)
		w2 := createWorkload("w2", lqX2, 0, "8")
		wy := createWorkload("wy", lqY, 0, "7")

		return []*kueue.Workload{w1, w2, wy}, []string{
			"w2 preempted w1 (InCohortFairSharing)",
			"wy preempted w2 (InCohortFairSharing)",
			"w1 preempted wy (InCohortFairSharing)",
		}
	}

	// createOneCohort sets up:
	//   root (10 CPU)
	//   +-- cq a (weight 1, withinClusterQueue: LowerPriority, BestEffortFIFO):
	//   |   a-high (8 CPU, priority 1), a-low (6 CPU, priority 0)
	//   +-- cq b (weight 1, withinClusterQueue: Never):
	//       b1 (7 CPU, priority 0, admitted first)
	//
	// Cycle:
	//   - a-high vs b1 fails (800 >= 700), so BestEffortFIFO tries a-low:
	//     600 < 700 -> a-low preempts b1 (InCohortFairSharing)
	//   - a-high preempts a-low (InClusterQueue, no DRS check)
	//   - b1 vs a-high: 700 < 800 -> b1 preempts a-high (InCohortFairSharing)
	createOneCohort := func() ([]*kueue.Workload, []string) {
		ginkgo.GinkgoHelper()
		root := createRoot()
		cqA := queue("a", root).
			FairWeight(resource.MustParse("1")).
			Preemption(kueue.ClusterQueuePreemption{
				ReclaimWithinCohort: kueue.PreemptionPolicyAny,
				WithinClusterQueue:  kueue.PreemptionPolicyLowerPriority,
			}).
			Obj()
		lqA := createQueue(cqA, "a")
		lqB := createQueue(queue("b", root).FairWeight(resource.MustParse("1")).Obj(), "b")

		b1 := createWorkload("b1", lqB, 0, "7")
		behavioral.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, b1)
		aHigh := createWorkload("a-high", lqA, 1, "8")
		aLow := createWorkload("a-low", lqA, 0, "6")

		return []*kueue.Workload{b1, aHigh, aLow}, []string{
			"a-low preempted b1 (InCohortFairSharing)",
			"a-high preempted a-low (InClusterQueue)",
			"b1 preempted a-high (InCohortFairSharing)",
		}
	}

	expectPreemptionLoop := func(wls []*kueue.Workload, possible []string) {
		ginkgo.GinkgoHelper()
		seen := make([]string, 0, rounds)
		for len(seen) < rounds {
			var (
				evicted *kueue.Workload
				entry   string
			)
			gomega.Eventually(func(g gomega.Gomega) {
				for _, ref := range wls {
					var got kueue.Workload
					if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(ref), &got); err != nil {
						continue
					}
					if !workload.IsEvicted(&got) || !workload.HasQuotaReservation(&got) {
						continue
					}
					cond := apimeta.FindStatusCondition(got.Status.Conditions, kueue.WorkloadPreempted)
					if cond == nil {
						continue
					}
					preemptor := "unknown"
					for _, candidate := range wls {
						if strings.Contains(cond.Message, string(candidate.UID)) {
							preemptor = candidate.Name
							break
						}
					}
					evicted = ref
					entry = fmt.Sprintf("%s preempted %s (%s)", preemptor, ref.Name, cond.Reason)
					break
				}
				g.Expect(entry).NotTo(gomega.BeEmpty())
			}, behavioral.Timeout, behavioral.ShortInterval).Should(gomega.Succeed())

			seen = append(seen, entry)
			ginkgo.By(fmt.Sprintf("Round %d: %s", len(seen), entry))
			behavioral.FinishEvictionForWorkloads(ctx, k8sClient, evicted)
		}
		gomega.Expect(seen).To(gomega.HaveLen(rounds))
		gomega.Expect(seen).To(gomega.HaveEach(gomega.BeElementOf(possible)))
	}

	expectNoPreemption := func(wls []*kueue.Workload) {
		ginkgo.GinkgoHelper()
		behavioral.ExpectWorkloadsToBePending(ctx, k8sClient, wls[1:]...)
		gomega.Consistently(func(g gomega.Gomega) {
			for i, ref := range wls {
				var got kueue.Workload
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ref), &got)).To(gomega.Succeed())
				g.Expect(workload.HasQuotaReservation(&got)).To(gomega.Equal(i == 0), "workload %s reservation state", ref.Name)
				g.Expect(workload.IsEvicted(&got)).To(gomega.BeFalse(), "workload %s evicted", ref.Name)
			}
		}, behavioral.LongConsistentDuration, behavioral.Interval).Should(gomega.Succeed())
	}

	ginkgo.When("the default preemptionStrategies are used", func() {
		ginkgo.It("loops in hierarchical Cohorts", func() {
			startManager()
			wls, possible := createHierarchicalCohorts()
			expectPreemptionLoop(wls, possible)
		})

		ginkgo.It("loops in hierarchical Cohorts with PrioritizePreemptorWorkloads", func() {
			features.SetFeatureGateDuringTest(ginkgo.GinkgoTB(), features.PrioritizePreemptorWorkloads, true)
			startManager()
			wls, possible := createHierarchicalCohorts()
			expectPreemptionLoop(wls, possible)
		})

		ginkgo.It("loops in one Cohort", func() {
			startManager()
			wls, possible := createOneCohort()
			expectPreemptionLoop(wls, possible)
		})

		ginkgo.It("loops in one Cohort with PrioritizePreemptorWorkloads", func() {
			features.SetFeatureGateDuringTest(ginkgo.GinkgoTB(), features.PrioritizePreemptorWorkloads, true)
			startManager()
			wls, possible := createOneCohort()
			expectPreemptionLoop(wls, possible)
		})
	})

	ginkgo.When("only LessThanOrEqualToFinalShare is used", func() {
		ginkgo.It("does not preempt in hierarchical Cohorts", func() {
			startManager(config.LessThanOrEqualToFinalShare)
			wls, _ := createHierarchicalCohorts()
			expectNoPreemption(wls)
		})

		ginkgo.It("does not preempt in one Cohort", func() {
			startManager(config.LessThanOrEqualToFinalShare)
			wls, _ := createOneCohort()
			expectNoPreemption(wls)
		})
	})
})
