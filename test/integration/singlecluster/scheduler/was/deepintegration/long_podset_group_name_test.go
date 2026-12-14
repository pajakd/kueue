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
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	testingnode "sigs.k8s.io/kueue/pkg/util/testingjobs/node"
	"sigs.k8s.io/kueue/test/util/behavioral"
	"sigs.k8s.io/kueue/test/util/behavioral/integration"
)

var _ = ginkgo.Describe("Long PodSetGroupName under SchedulerLibraryDeepIntegration", func() {
	var (
		ns       *corev1.Namespace
		topology *kueue.Topology
		node     *corev1.Node
		rf       *kueue.ResourceFlavor
		cq       *kueue.ClusterQueue
		lq       *kueue.LocalQueue
	)

	ginkgo.BeforeEach(func() {
		ns = behavioral.CreateNamespaceFromPrefixWithLog(ctx, k8sClient, "was-long-group-")

		topology = utiltestingapi.MakeDefaultOneLevelTopology("long-group-topo")
		behavioral.MustCreate(ctx, k8sClient, topology)

		node = testingnode.MakeNode("long-group-node").
			Label(poolLabelKey, "long-group").
			Label(corev1.LabelHostname, "long-group-node").
			StatusAllocatable(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("4Gi"),
				corev1.ResourcePods:   resource.MustParse("10"),
			}).
			Ready().
			Obj()
		integration.CreateNodesWithStatus(ctx, k8sClient, []corev1.Node{*node})

		rf = utiltestingapi.MakeResourceFlavor("long-group-rf").
			NodeLabel(poolLabelKey, "long-group").
			TopologyName(topology.Name).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, rf)

		cq = utiltestingapi.MakeClusterQueue("long-group-cq").
			Annotation(kueue.PreferredAssignmentPlannerAnnotation, string(kueue.KubeSchedulerDeepIntegration)).
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas(rf.Name).Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, cq)
		behavioral.ExpectClusterQueuesToBeActive(ctx, k8sClient, cq)

		lq = utiltestingapi.MakeLocalQueue("long-group-lq", ns.Name).ClusterQueue(cq.Name).Obj()
		behavioral.MustCreate(ctx, k8sClient, lq)
	})

	ginkgo.AfterEach(func() {
		gomega.Expect(behavioral.DeleteWorkloadsInNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		gomega.Expect(behavioral.DeleteNamespace(ctx, k8sClient, ns)).To(gomega.Succeed())
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, node, true)
		behavioral.ExpectObjectToBeDeleted(ctx, k8sClient, topology, true)
	})

	// A 228-character PodSetGroupName passes both the Workload CRD schema (maxLength: 256)
	// and WorkloadWebhook.ValidateCreate, then panics with a negative slice bound in
	// was.virtualGroupName via wasPlanner.Plan on unmodified main.
	ginkgo.It("should admit a Workload with a 228-character PodSetGroupName without panicking", func() {
		longGroup := strings.Repeat("a", 228)
		wl := utiltestingapi.MakeWorkload("wl-long-group", ns.Name).
			Queue(kueue.LocalQueueName(lq.Name)).
			PodSets(
				*utiltestingapi.MakePodSet("leader", 1).
					RequiredTopologyRequest(corev1.LabelHostname).
					PodSetGroup(longGroup).
					Request(corev1.ResourceCPU, "1").
					Obj(),
				*utiltestingapi.MakePodSet("workers", 1).
					RequiredTopologyRequest(corev1.LabelHostname).
					PodSetGroup(longGroup).
					Request(corev1.ResourceCPU, "1").
					Obj(),
			).
			Obj()
		behavioral.MustCreate(ctx, k8sClient, wl)
		behavioral.ExpectWorkloadsToBeAdmitted(ctx, k8sClient, wl)
	})
})
