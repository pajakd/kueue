//go:build !exclude_scheduler_library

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

package deepintegration

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	testingnode "sigs.k8s.io/kueue/pkg/util/testingjobs/node"
	"sigs.k8s.io/kueue/test/util/behavioral"
	"sigs.k8s.io/kueue/test/util/behavioral/integration"
)

var _ = ginkgo.Describe("Placement on nodes excluded from TAS flavor cache", func() {
	const tasRackLabel = "cloud.provider.com/rack"

	var (
		ns              *corev1.Namespace
		topologies      []*kueue.Topology
		nodes           []*corev1.Node
		resourceFlavors []*kueue.ResourceFlavor
		clusterQueues   []*kueue.ClusterQueue
	)

	ginkgo.BeforeEach(func() {
		topologies = nil
		nodes = nil
		resourceFlavors = nil
		clusterQueues = nil
		ns = behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "was-excluded-node-")
	})

	ginkgo.AfterEach(func() {
		gomega.Expect(behavioral.DeleteWorkloadsInNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		gomega.Expect(behavioral.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		for _, cq := range clusterQueues {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
		}
		for _, rf := range resourceFlavors {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
		}
		for _, n := range nodes {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, n, true)
		}
		for _, topo := range topologies {
			behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, topo, true)
		}
	})

	createTopology := func(name string, levels ...string) *kueue.Topology {
		topo := utiltestingapi.MakeTopology(name).Levels(levels...).Obj()
		behavioral.MustCreate(ctx, k8sClient, topo)
		topologies = append(topologies, topo)
		return topo
	}

	createNode := func(n *corev1.Node) *corev1.Node {
		integration.CreateNodesWithStatus(ctx, k8sClient, []corev1.Node{*n})
		nodes = append(nodes, n)
		return n
	}

	createFlavor := func(name, pool, topoName string) *kueue.ResourceFlavor {
		rf := utiltestingapi.MakeResourceFlavor(name).
			NodeLabel(poolLabelKey, pool).
			TopologyName(topoName).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, rf)
		resourceFlavors = append(resourceFlavors, rf)
		return rf
	}

	createDeepsCQAndLQ := func(name, flavor, quota string) (*kueue.ClusterQueue, *kueue.LocalQueue) {
		cq := utiltestingapi.MakeClusterQueue(name).
			Annotation(kueue.PreferredAssignmentPlannerAnnotation, string(kueue.KubeSchedulerDeepIntegration)).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(flavor).Resource(corev1.ResourceCPU, quota).Obj()).
			Obj()
		behavioral.CreateClusterQueuesAndWaitForActive(ctx, k8sClient, cq)
		clusterQueues = append(clusterQueues, cq)

		lq := utiltestingapi.MakeLocalQueue(name, ns.Name).ClusterQueue(cq.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, lq)
		return cq, lq
	}

	// waitForNodesSynced submits a 1-CPU probe constrained to goodNode. Because badNode
	// is created before goodNode on the same Node watch stream, admitting the probe
	// guarantees nodeReconciler has synced badNode into nodesCache before the target
	// workload is scheduled.
	waitForNodesSynced := func(lq *kueue.LocalQueue, requiredLevel string, goodNodeSelector map[string]string) {
		ginkgo.GinkgoHelper()
		probe := utiltestingapi.MakeWorkload("probe", ns.Name).
			Queue(kueue.LocalQueueName(lq.Name)).
			PodSets(*utiltestingapi.MakePodSet("main", 1).
				NodeSelector(goodNodeSelector).
				RequiredTopologyRequest(requiredLevel).
				Request(corev1.ResourceCPU, "1").
				Obj()).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, probe)
		behavioral.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, probe)
		gomega.Expect(k8sClient.Delete(ctx, probe)).To(gomega.Succeed())
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, probe, true)
	}

	expectSimulationFailed := func(wl *kueue.Workload) {
		ginkgo.GinkgoHelper()
		created := &kueue.Workload{}
		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), created)).To(gomega.Succeed())
			cond := apimeta.FindStatusCondition(created.Status.Conditions, kueue.WorkloadQuotaReserved)
			g.Expect(cond).NotTo(gomega.BeNil())
			g.Expect(cond.Status).To(gomega.Equal(metav1.ConditionFalse))
			g.Expect(cond.Reason).To(gomega.Equal(kueue.WorkloadQuotaReservedReasonSimulationFailed))
			g.Expect(apimeta.IsStatusConditionTrue(created.Status.Conditions, kueue.WorkloadAdmitted)).To(gomega.BeFalse())
		}, behavioral.Timeout, behavioral.Interval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), created)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(created.Status.Conditions, kueue.WorkloadAdmitted)).To(gomega.BeFalse())
		}, behavioral.ConsistentDuration, behavioral.ShortInterval).Should(gomega.Succeed())
	}

	ginkgo.It("Should not admit a workload onto a node missing a topology level label", func() {
		const pool = "missing-label-pool"
		topo := createTopology("tas-two-levels", utiltesting.DefaultBlockTopologyLevel, corev1.LabelHostname)

		createNode(testingnode.MakeNode("bad-missing-label").
			Label(poolLabelKey, pool).
			Label(corev1.LabelHostname, "bad-missing-label").
			StatusAllocatable(corev1.ResourceList{
				corev1.ResourceCPU:  resource.MustParse("8"),
				corev1.ResourcePods: resource.MustParse("10"),
			}).
			Ready().
			Obj())
		createNode(testingnode.MakeNode("good-node").
			Label(poolLabelKey, pool).
			Label(utiltesting.DefaultBlockTopologyLevel, "b1").
			Label(corev1.LabelHostname, "good-node").
			StatusAllocatable(corev1.ResourceList{
				corev1.ResourceCPU:  resource.MustParse("2"),
				corev1.ResourcePods: resource.MustParse("10"),
			}).
			Ready().
			Obj())

		rf := createFlavor("tas-missing-label", pool, topo.Name)
		_, lq := createDeepsCQAndLQ("cq-missing-label", rf.Name, "50")
		waitForNodesSynced(lq, corev1.LabelHostname, map[string]string{corev1.LabelHostname: "good-node"})

		wl := utiltestingapi.MakeWorkload("wl-missing-label", ns.Name).
			Queue(kueue.LocalQueueName(lq.Name)).
			PodSets(*utiltestingapi.MakePodSet("main", 1).
				RequiredTopologyRequest(corev1.LabelHostname).
				Request(corev1.ResourceCPU, "4").
				Obj()).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, wl)
		expectSimulationFailed(wl)
	})

	ginkgo.It("Should not admit a workload onto a NotReady node despite toleration when lowest topology level is not hostname", func() {
		const pool = "rack-notready-pool"
		topo := createTopology("tas-rack-notready", tasRackLabel)

		createNode(testingnode.MakeNode("bad-notready").
			Label(poolLabelKey, pool).
			Label(tasRackLabel, "r2").
			StatusAllocatable(corev1.ResourceList{
				corev1.ResourceCPU:  resource.MustParse("8"),
				corev1.ResourcePods: resource.MustParse("10"),
			}).
			NotReady().
			Obj())
		createNode(testingnode.MakeNode("good-ready").
			Label(poolLabelKey, pool).
			Label(tasRackLabel, "r1").
			StatusAllocatable(corev1.ResourceList{
				corev1.ResourceCPU:  resource.MustParse("2"),
				corev1.ResourcePods: resource.MustParse("10"),
			}).
			Ready().
			Obj())

		rf := createFlavor("tas-rack-notready", pool, topo.Name)
		_, lq := createDeepsCQAndLQ("cq-rack-notready", rf.Name, "50")
		waitForNodesSynced(lq, tasRackLabel, map[string]string{tasRackLabel: "r1"})

		wl := utiltestingapi.MakeWorkload("wl-rack-notready", ns.Name).
			Queue(kueue.LocalQueueName(lq.Name)).
			PodSets(*utiltestingapi.MakePodSet("main", 1).
				RequiredTopologyRequest(tasRackLabel).
				Request(corev1.ResourceCPU, "4").
				Toleration(corev1.Toleration{
					Key:      corev1.TaintNodeNotReady,
					Operator: corev1.TolerationOpExists,
					Effect:   corev1.TaintEffectNoSchedule,
				}).
				Obj()).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, wl)
		expectSimulationFailed(wl)
	})

	ginkgo.It("Should not admit a workload onto an unschedulable node despite toleration when lowest topology level is not hostname", func() {
		const pool = "rack-unschedulable-pool"
		topo := createTopology("tas-rack-unschedulable", tasRackLabel)

		createNode(testingnode.MakeNode("bad-unschedulable").
			Label(poolLabelKey, pool).
			Label(tasRackLabel, "r2").
			StatusAllocatable(corev1.ResourceList{
				corev1.ResourceCPU:  resource.MustParse("8"),
				corev1.ResourcePods: resource.MustParse("10"),
			}).
			Unschedulable().
			Ready().
			Obj())
		createNode(testingnode.MakeNode("good-schedulable").
			Label(poolLabelKey, pool).
			Label(tasRackLabel, "r1").
			StatusAllocatable(corev1.ResourceList{
				corev1.ResourceCPU:  resource.MustParse("2"),
				corev1.ResourcePods: resource.MustParse("10"),
			}).
			Ready().
			Obj())

		rf := createFlavor("tas-rack-unschedulable", pool, topo.Name)
		_, lq := createDeepsCQAndLQ("cq-rack-unschedulable", rf.Name, "50")
		waitForNodesSynced(lq, tasRackLabel, map[string]string{tasRackLabel: "r1"})

		wl := utiltestingapi.MakeWorkload("wl-rack-unschedulable", ns.Name).
			Queue(kueue.LocalQueueName(lq.Name)).
			PodSets(*utiltestingapi.MakePodSet("main", 1).
				RequiredTopologyRequest(tasRackLabel).
				Request(corev1.ResourceCPU, "4").
				Toleration(corev1.Toleration{
					Key:      corev1.TaintNodeUnschedulable,
					Operator: corev1.TolerationOpExists,
					Effect:   corev1.TaintEffectNoSchedule,
				}).
				Obj()).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, wl)
		expectSimulationFailed(wl)
	})
})
