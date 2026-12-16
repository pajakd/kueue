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
	"fmt"
	"slices"
	"strings"
	"time"

	"gopkg.in/inf.v0"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/core/indexer"
	"sigs.k8s.io/kueue/pkg/util/api"
	utildqo "sigs.k8s.io/kueue/pkg/util/dqo"
	"sigs.k8s.io/kueue/pkg/util/resourcegroups"
)

// reconcileDistribution performs Phase 2 reconciliation: validates subtree conflicts, resolves the target hierarchy, and distributes effective quotas.
// After a successful distribution it returns when the earliest expirationTime in the subtree needs renewal.
func (r *Reconciler) reconcileDistribution(ctx context.Context, orchestrator *kueuealpha.DynamicQuotaOrchestrator, effectiveCapacity *kueuealpha.EffectiveCapacity) (time.Time, error) {
	rootRef := orchestrator.Spec.CapacityDistribution.SubtreeRootQuotaRef
	if rootRef.Kind != kueuealpha.CohortSubtreeRootRefKind && rootRef.Kind != kueuealpha.ClusterQueueSubtreeRootRefKind {
		r.setDistributionCondition(orchestrator, metav1.ConditionFalse, kueuealpha.DynamicQuotaOrchestratorReasonMisconfigured, fmt.Sprintf("unsupported subtree root kind %q", rootRef.Kind))
		return time.Time{}, nil
	}

	otherOrchestrators, err := r.listDistributingDQOs(ctx)
	if err != nil {
		return time.Time{}, err
	}

	conflictMsg, err := r.findConflictingDistributingDQO(ctx, orchestrator, otherOrchestrators)
	if err != nil {
		return time.Time{}, err
	}
	if conflictMsg != "" {
		r.setDistributionCondition(orchestrator, metav1.ConditionFalse, kueuealpha.DynamicQuotaOrchestratorReasonConflictingDynamicQuotaOrchestrator, conflictMsg)
		return time.Time{}, nil
	}

	tree, err := r.resolveSubtree(ctx, rootRef, sets.New(orchestrator.Spec.CapacityDistribution.ExcludedSubtreeRootQuotaRefs...))
	if err != nil {
		if apierrors.IsNotFound(err) {
			r.setDistributionCondition(orchestrator, metav1.ConditionFalse, kueuealpha.DynamicQuotaOrchestratorReasonMisconfigured, fmt.Sprintf("%s %q not found", rootRef.Kind, rootRef.Name))
			return time.Time{}, nil
		}
		return time.Time{}, err
	}

	// The excluded ClusterQueues and Cohorts are not checked, because the orchestrator does not write to them.
	conflictMsg, err = r.findOwnershipConflict(ctx, orchestrator, tree.clusterQueues, tree.cohorts, otherOrchestrators)
	if err != nil {
		return time.Time{}, err
	}
	if conflictMsg != "" {
		r.setDistributionCondition(orchestrator, metav1.ConditionFalse, kueuealpha.DynamicQuotaOrchestratorReasonEffectiveQuotasConflict, conflictMsg)
		return time.Time{}, nil
	}

	allocatedQuantities := calculateAllocations(effectiveCapacity, tree)
	renewAt, err := r.applyEffectiveQuotas(ctx, orchestrator.Name, utildqo.EffectiveQuotasTTL(orchestrator), tree, allocatedQuantities)
	if err != nil {
		// Earlier participants may already have received new quotas.
		r.setDistributionCondition(orchestrator, metav1.ConditionUnknown,
			kueuealpha.DynamicQuotaOrchestratorReasonDistributionIncomplete, err.Error())
		return time.Time{}, err
	}

	r.setDistributionCondition(orchestrator, metav1.ConditionTrue, kueuealpha.DynamicQuotaOrchestratorReasonQuotasDistributed, "Quotas successfully distributed")
	return renewAt, nil
}

// listDistributingDQOs returns all DynamicQuotaOrchestrators currently configured for distribution.
func (r *Reconciler) listDistributingDQOs(ctx context.Context) ([]kueuealpha.DynamicQuotaOrchestrator, error) {
	var list kueuealpha.DynamicQuotaOrchestratorList
	if err := r.client.List(ctx, &list, client.MatchingFields{
		indexer.DynamicQuotaOrchestratorIsDistributingKey: "true",
	}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

// findConflictingDistributingDQO checks if another distributing DQO conflicts by being an ancestor or an older instance on the same root.
// It returns a non-empty conflict message string if a conflict is found, or an empty string if no conflict exists.
func (r *Reconciler) findConflictingDistributingDQO(
	ctx context.Context,
	orchestrator *kueuealpha.DynamicQuotaOrchestrator,
	otherOrchestrators []kueuealpha.DynamicQuotaOrchestrator,
) (string, error) {
	currentRoot := orchestrator.Spec.CapacityDistribution.SubtreeRootQuotaRef
	for _, otherOrchestrator := range otherOrchestrators {
		if otherOrchestrator.Name == orchestrator.Name || !otherOrchestrator.DeletionTimestamp.IsZero() {
			continue
		}

		otherRoot := otherOrchestrator.Spec.CapacityDistribution.SubtreeRootQuotaRef
		isAncestor, err := r.isStrictAncestor(ctx, otherRoot, currentRoot)
		if err != nil {
			return "", err
		}
		if isAncestor {
			return fmt.Sprintf("Conflicts with ancestor DynamicQuotaOrchestrator %q", otherOrchestrator.Name), nil
		}

		if otherRoot == currentRoot && hasPrecedence(&otherOrchestrator, orchestrator) {
			return fmt.Sprintf("Conflicts with older DynamicQuotaOrchestrator %q", otherOrchestrator.Name), nil
		}
	}
	return "", nil
}

// findOwnershipConflict checks whether any target ClusterQueue or Cohort is currently managed by another active distributing orchestrator.
// If the target object is managed by a descendant orchestrator, the current ancestor orchestrator has higher precedence and is allowed to take over.
func (r *Reconciler) findOwnershipConflict(
	ctx context.Context,
	orchestrator *kueuealpha.DynamicQuotaOrchestrator,
	targetClusterQueues []kueue.ClusterQueue,
	targetCohorts []kueue.Cohort,
	otherOrchestrators []kueuealpha.DynamicQuotaOrchestrator,
) (string, error) {
	currentRoot := orchestrator.Spec.CapacityDistribution.SubtreeRootQuotaRef
	for _, clusterQueue := range targetClusterQueues {
		msg, err := r.checkManagedConflict(
			ctx,
			orchestrator,
			currentRoot,
			kueuealpha.ClusterQueueSubtreeRootRefKind,
			clusterQueue.Name,
			clusterQueue.Status.EffectiveQuotas,
			otherOrchestrators,
		)
		if err != nil || msg != "" {
			return msg, err
		}
	}
	for _, cohort := range targetCohorts {
		msg, err := r.checkManagedConflict(ctx, orchestrator, currentRoot, kueuealpha.CohortSubtreeRootRefKind, cohort.Name, cohort.Status.EffectiveQuotas, otherOrchestrators)
		if err != nil || msg != "" {
			return msg, err
		}
	}
	return "", nil
}

// checkManagedConflict verifies whether an individual object's EffectiveQuotas is owned by another active distributing orchestrator.
// It returns a conflict message for a competing owner, and an error for failed hierarchy reads.
func (r *Reconciler) checkManagedConflict(
	ctx context.Context,
	orchestrator *kueuealpha.DynamicQuotaOrchestrator,
	currentRoot kueuealpha.CapacityDistributionSubtreeRootRef,
	kind kueuealpha.SubtreeRootRefKind,
	name string,
	quotas *kueue.EffectiveQuotaStatus,
	otherOrchestrators []kueuealpha.DynamicQuotaOrchestrator,
) (string, error) {
	if quotas == nil {
		return "", nil
	}
	ref := quotas.OrchestratorRef
	if !isDynamicQuotaOrchestratorRef(ref) {
		return fmt.Sprintf("%s %q already managed by %s/%s", kind, name, ref.Kind, ref.Name), nil
	}
	if ref.Name == orchestrator.Name {
		return "", nil
	}
	idx := slices.IndexFunc(otherOrchestrators, func(o kueuealpha.DynamicQuotaOrchestrator) bool {
		return o.Name == ref.Name
	})
	if idx == -1 {
		return "", nil
	}

	other := &otherOrchestrators[idx]
	if !other.DeletionTimestamp.IsZero() || other.Spec.CapacityDistribution == nil {
		return "", nil
	}

	if isDistributedFalse(other) {
		// The other orchestrator is deactivated; its effective quota can be taken over.
		return "", nil
	}
	covered, err := r.subtreeCovers(ctx, other.Spec.CapacityDistribution.SubtreeRootQuotaRef, kind, name)
	if err != nil {
		return "", err
	}
	if !covered {
		// The previous owner no longer reaches this target, so its reference is stale.
		return "", nil
	}
	isAncestor, err := r.isStrictAncestor(ctx, currentRoot, other.Spec.CapacityDistribution.SubtreeRootQuotaRef)
	if err != nil {
		return "", err
	}
	if isAncestor {
		// Current orchestrator is a strict ancestor of the managing orchestrator, so it has precedence.
		return "", nil
	}
	if other.Spec.CapacityDistribution.SubtreeRootQuotaRef == currentRoot && hasPrecedence(orchestrator, other) {
		// Current orchestrator has the same root and has precedence (older or UID tie-break).
		return "", nil
	}
	return fmt.Sprintf("%s %q already managed by %s/%s", kind, name, ref.Kind, ref.Name), nil
}

// subtreeCovers conservatively treats a missing root or target, or a cyclic
// hierarchy, as covered: it cannot prove that the previous owner has stopped
// managing the target.
func (r *Reconciler) subtreeCovers(ctx context.Context, root kueuealpha.CapacityDistributionSubtreeRootRef, kind kueuealpha.SubtreeRootRefKind, name string) (bool, error) {
	var rootObj client.Object
	switch root.Kind {
	case kueuealpha.CohortSubtreeRootRefKind:
		rootObj = &kueue.Cohort{}
	case kueuealpha.ClusterQueueSubtreeRootRefKind:
		rootObj = &kueue.ClusterQueue{}
	default:
		return true, nil
	}
	if err := r.client.Get(ctx, types.NamespacedName{Name: root.Name}, rootObj); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}
	if root.Kind == kind && root.Name == name {
		return true, nil
	}
	if root.Kind == kueuealpha.ClusterQueueSubtreeRootRefKind {
		return false, nil
	}

	target := kueuealpha.CapacityDistributionSubtreeRootRef{Kind: kind, Name: name}
	result, err := r.ancestry(ctx, root, target)
	return result != ancestorAbsent, err
}

// isDistributedFalse reports whether Distributed is present and False.
func isDistributedFalse(orchestrator *kueuealpha.DynamicQuotaOrchestrator) bool {
	return apimeta.IsStatusConditionFalse(orchestrator.Status.Conditions, kueuealpha.DynamicQuotaOrchestratorDistributed)
}

// isDynamicQuotaOrchestratorRef reports whether ref points to a DynamicQuotaOrchestrator.
func isDynamicQuotaOrchestratorRef(ref kueue.EffectiveQuotaStatusOrchestratorRef) bool {
	return ref.Kind == dynamicQuotaOrchestratorKind && (ref.APIGroup == "" || ref.APIGroup == kueuealpha.SchemeGroupVersion.Group)
}

// ownsEffectiveQuotas reports whether the DynamicQuotaOrchestrator with the given name wrote the effective quotas.
func ownsEffectiveQuotas(orchestratorName string, quotas *kueue.EffectiveQuotaStatus) bool {
	return quotas != nil && isDynamicQuotaOrchestratorRef(quotas.OrchestratorRef) && quotas.OrchestratorRef.Name == orchestratorName
}

// calculateAllocations distributes total capacity across all flavors and resources to participant nodes in the subtree.
// A flavor present in the effective capacity is fully orchestrated: every (flavor, resource) pair declared
// in the subtree that is missing from its resources is distributed as zero instead of falling back to
// spec.resourceGroups.
// The excluded ClusterQueues and Cohorts are not participants. They keep the nominal quotas of
// spec.resourceGroups, so the participants share only the capacity that is left.
func calculateAllocations(
	effectiveCapacity *kueuealpha.EffectiveCapacity,
	tree *subtree,
) map[quotaKey]map[string]resource.Quantity {
	participantsByKey := indexParticipantsByQuotaKey(tree.cohorts, tree.clusterQueues)
	excludedQuotas := sumSpecNominalQuotas(indexParticipantsByQuotaKey(tree.excludedCohorts, tree.excludedClusterQueues))
	allocatedQuantities := make(map[quotaKey]map[string]resource.Quantity)
	orchestratedFlavors := sets.New[kueuealpha.ResourceFlavorReference]()
	for _, flavor := range effectiveCapacity.Flavors {
		orchestratedFlavors.Insert(flavor.Name)
		for resourceName, totalCapacity := range flavor.Resources {
			key := quotaKey{flavor: flavor.Name, resource: resourceName}
			capacity := totalCapacity
			if excludedQuota, found := excludedQuotas[key]; found {
				capacity = capacityWithoutExcludedQuota(totalCapacity, excludedQuota)
			}
			allocatedQuantities[key] = distributeCapacityProportionally(resourceName, capacity, participantsByKey[key])
		}
	}
	for key, participants := range participantsByKey {
		if _, found := allocatedQuantities[key]; found || !orchestratedFlavors.Has(key.flavor) {
			continue
		}
		allocatedQuantities[key] = distributeCapacityProportionally(key.resource, *resource.NewQuantity(0, resource.DecimalSI), participants)
	}
	return allocatedQuantities
}

// sumSpecNominalQuotas returns the sum of the spec.resourceGroups nominal quotas of the participants, by flavor and resource.
func sumSpecNominalQuotas(participantsByKey map[quotaKey][]quotaParticipant) map[quotaKey]resource.Quantity {
	sums := make(map[quotaKey]resource.Quantity, len(participantsByKey))
	for key, participants := range participantsByKey {
		var sum resource.Quantity
		for _, participant := range participants {
			sum.Add(participant.specNominalQuota)
		}
		sums[key] = sum
	}
	return sums
}

// capacityWithoutExcludedQuota returns the capacity that is left for the participants after the excluded
// ClusterQueues and Cohorts keep their nominal quota. It is zero when the excluded quota is not below the capacity.
func capacityWithoutExcludedQuota(capacity, excludedQuota resource.Quantity) resource.Quantity {
	if excludedQuota.Cmp(capacity) >= 0 {
		return *resource.NewQuantity(0, capacity.Format)
	}
	left := capacity.DeepCopy()
	left.Sub(excludedQuota)
	return left
}

// effectiveQuotasUpdate is the planned update of status.effectiveQuotas of one
// ClusterQueue or Cohort.
type effectiveQuotasUpdate struct {
	obj  client.Object
	kind kueuealpha.SubtreeRootRefKind
	// final is the distributed effective quotas. For an excluded ClusterQueue or
	// Cohort, it holds the quotas of spec.resourceGroups, which the scheduler uses
	// after the removal of status.effectiveQuotas.
	final *kueue.EffectiveQuotaStatus
	// remove is true for an excluded ClusterQueue or Cohort. The update then ends
	// with the removal of status.effectiveQuotas instead of writing final.
	remove bool
	// current holds the quotas that the scheduler uses now, by flavor and resource.
	current map[quotaKey]kueue.ResourceQuota
	// increased and decreased list the flavor and resource pairs whose nominal
	// quota is higher or lower in final than in current.
	increased, decreased []quotaKey
}

// finalStatus returns the status.effectiveQuotas that the update ends with.
func (u *effectiveQuotasUpdate) finalStatus() *kueue.EffectiveQuotaStatus {
	if u.remove {
		return nil
	}
	return u.final
}

func (u *effectiveQuotasUpdate) effectiveQuotas() *kueue.EffectiveQuotaStatus {
	switch o := u.obj.(type) {
	case *kueue.ClusterQueue:
		return o.Status.EffectiveQuotas
	case *kueue.Cohort:
		return o.Status.EffectiveQuotas
	default:
		return nil
	}
}

func (u *effectiveQuotasUpdate) setEffectiveQuotas(quotas *kueue.EffectiveQuotaStatus) {
	switch o := u.obj.(type) {
	case *kueue.ClusterQueue:
		o.Status.EffectiveQuotas = quotas
	case *kueue.Cohort:
		o.Status.EffectiveQuotas = quotas
	}
}

// planEffectiveQuotasUpdates builds the planned status updates for all target
// ClusterQueues and Cohorts, and returns the flavor and resource pairs whose
// nominal quota at least one update increases. For an excluded ClusterQueue or
// Cohort that has effective quotas from this DynamicQuotaOrchestrator, it plans
// the removal of status.effectiveQuotas.
func planEffectiveQuotasUpdates(
	orchestratorName string,
	tree *subtree,
	allocatedQuantities map[quotaKey]map[string]resource.Quantity,
) ([]effectiveQuotasUpdate, sets.Set[quotaKey]) {
	updates := make([]effectiveQuotasUpdate, 0, len(tree.clusterQueues)+len(tree.cohorts))
	increasedKeys := sets.New[quotaKey]()
	add := func(
		obj client.Object,
		kind kueuealpha.SubtreeRootRefKind,
		specResourceGroups []kueue.ResourceGroup,
		currentResourceGroups []kueue.ResourceGroup,
		remove bool,
	) {
		// An excluded ClusterQueue or Cohort has no allocated quantities, so final
		// holds the quotas of spec.resourceGroups.
		final := buildEffectiveQuotas(
			orchestratorName,
			kind,
			specResourceGroups,
			allocatedQuantities,
			getParticipantID(kind, obj.GetName()),
		)
		update := planEffectiveQuotasUpdate(obj, kind, currentResourceGroups, final)
		update.remove = remove
		increasedKeys.Insert(update.increased...)
		updates = append(updates, update)
	}
	for i := range tree.clusterQueues {
		clusterQueue := &tree.clusterQueues[i]
		add(clusterQueue, kueuealpha.ClusterQueueSubtreeRootRefKind, clusterQueue.Spec.ResourceGroups, resourcegroups.EffectiveResourceGroups(clusterQueue), false)
	}
	for i := range tree.cohorts {
		cohort := &tree.cohorts[i]
		add(cohort, kueuealpha.CohortSubtreeRootRefKind, cohort.Spec.ResourceGroups, resourcegroups.EffectiveCohortResourceGroups(cohort), false)
	}
	for i := range tree.excludedClusterQueues {
		clusterQueue := &tree.excludedClusterQueues[i]
		if ownsEffectiveQuotas(orchestratorName, clusterQueue.Status.EffectiveQuotas) {
			add(clusterQueue, kueuealpha.ClusterQueueSubtreeRootRefKind, clusterQueue.Spec.ResourceGroups, resourcegroups.EffectiveResourceGroups(clusterQueue), true)
		}
	}
	for i := range tree.excludedCohorts {
		cohort := &tree.excludedCohorts[i]
		if ownsEffectiveQuotas(orchestratorName, cohort.Status.EffectiveQuotas) {
			add(cohort, kueuealpha.CohortSubtreeRootRefKind, cohort.Spec.ResourceGroups, resourcegroups.EffectiveCohortResourceGroups(cohort), true)
		}
	}
	return updates, increasedKeys
}

// planEffectiveQuotasUpdate compares final with the quotas that the scheduler uses
// now: status.effectiveQuotas while it is active, and spec.resourceGroups otherwise.
func planEffectiveQuotasUpdate(
	obj client.Object,
	kind kueuealpha.SubtreeRootRefKind,
	currentResourceGroups []kueue.ResourceGroup,
	final *kueue.EffectiveQuotaStatus,
) effectiveQuotasUpdate {
	update := effectiveQuotasUpdate{
		obj:     obj,
		kind:    kind,
		final:   final,
		current: indexResourceQuotas(currentResourceGroups),
	}
	finalQuotas := indexResourceQuotas(final.ResourceGroups)
	for key, quota := range finalQuotas {
		switch quota.NominalQuota.Cmp(update.current[key].NominalQuota) {
		case 1:
			update.increased = append(update.increased, key)
		case -1:
			update.decreased = append(update.decreased, key)
		}
	}
	// A flavor or resource that spec.resourceGroups no longer lists loses its quota.
	for key, quota := range update.current {
		if _, found := finalQuotas[key]; !found && quota.NominalQuota.Sign() > 0 {
			update.decreased = append(update.decreased, key)
		}
	}
	return update
}

// indexResourceQuotas indexes the quotas of the resource groups by flavor and resource.
func indexResourceQuotas(resourceGroups []kueue.ResourceGroup) map[quotaKey]kueue.ResourceQuota {
	quotas := make(map[quotaKey]kueue.ResourceQuota)
	for _, rg := range resourceGroups {
		for _, flavor := range rg.Flavors {
			for _, quota := range flavor.Resources {
				quotas[quotaKey{flavor: kueuealpha.ResourceFlavorReference(flavor.Name), resource: quota.Name}] = quota
			}
		}
	}
	return quotas
}

// keepCurrentQuotas returns a copy of quotas in which every flavor and resource
// pair in increasedKeys whose nominalQuota is lower than in current keeps its
// current quota, including its borrowingLimit and lendingLimit. It ignores
// pairs that quotas does not list. If no pair changes, it returns quotas
// unchanged and false.
func keepCurrentQuotas(
	quotas *kueue.EffectiveQuotaStatus,
	current map[quotaKey]kueue.ResourceQuota,
	increasedKeys sets.Set[quotaKey],
) (*kueue.EffectiveQuotaStatus, bool) {
	var kept *kueue.EffectiveQuotaStatus
	for rgIdx, rg := range quotas.ResourceGroups {
		for flavorIdx, flavor := range rg.Flavors {
			for resIdx, res := range flavor.Resources {
				key := quotaKey{flavor: kueuealpha.ResourceFlavorReference(flavor.Name), resource: res.Name}
				if !increasedKeys.Has(key) {
					continue
				}
				currentQuota, found := current[key]
				if !found || currentQuota.NominalQuota.Cmp(res.NominalQuota) <= 0 {
					continue
				}
				if kept == nil {
					kept = quotas.DeepCopy()
				}
				kept.ResourceGroups[rgIdx].Flavors[flavorIdx].Resources[resIdx] = *currentQuota.DeepCopy()
			}
		}
	}
	if kept == nil {
		return quotas, false
	}
	return kept, true
}

// applyEffectiveQuotas updates status.effectiveQuotas on all target ClusterQueues and Cohorts in the subtree,
// and returns when the earliest expirationTime among them needs renewal. With a ttl of 0 it writes no expirationTime
// and returns the zero time.
//
// The scheduler can run between two status updates. If DQO decreases a nominal quota before it writes the
// increase that compensates for it, the total quota can drop below the usage. The scheduler then preempts more
// workloads than necessary. So the updates run in two passes:
//  1. Increase nominal quotas. If a target also decreases a nominal quota that another target increases, the
//     target keeps the current quota of that flavor and resource for now.
//  2. Decrease nominal quotas, and update the targets that only renew expirationTime.
//
// Between the passes, and until a failed update succeeds in a later reconcile, the total quota can be above the
// distributed capacity. A decrease waits for a later reconcile while an increase of the same flavor and resource
// fails.
//
// The order does not help in three cases. effectiveQuotas cannot keep the quota of a flavor or resource that
// spec.resourceGroups no longer lists, so a target that also increases a nominal quota loses that quota in the
// first pass. An expired effective quota is used again only after the ClusterQueue or Cohort controller
// observes the new expirationTime, which can happen in any order. And the scheduler cache gets ClusterQueue
// and Cohort updates from two separate watches, so it can apply the decrease of one kind before the increase
// of the other kind.
//
// For an excluded ClusterQueue or Cohort that has effective quotas from this DynamicQuotaOrchestrator, the
// update ends with the removal of status.effectiveQuotas. The quotas then change to the ones of
// spec.resourceGroups, so the removal follows the same two passes.
func (r *Reconciler) applyEffectiveQuotas(
	ctx context.Context,
	orchestratorName string,
	ttl time.Duration,
	tree *subtree,
	allocatedQuantities map[quotaKey]map[string]resource.Quantity,
) (time.Time, error) {
	updates, increasedKeys := planEffectiveQuotasUpdates(orchestratorName, tree, allocatedQuantities)

	var errs []error
	var earliest time.Time
	// The clock is read per update, so a long pass does not write an
	// expirationTime that has already passed.
	update := func(target *effectiveQuotasUpdate, effectiveQuotas *kueue.EffectiveQuotaStatus, isFinal bool) bool {
		old := target.effectiveQuotas()
		// The removal of status.effectiveQuotas writes no expirationTime.
		if ttl > 0 && effectiveQuotas != nil {
			effectiveQuotas.ExpirationTime = nextExpirationTime(old, effectiveQuotas, ttl, r.clock.Now())
			// Only the final quotas count. A target that keeps a current quota in
			// the first pass gets a later expirationTime in the second pass.
			if isFinal && (earliest.IsZero() || effectiveQuotas.ExpirationTime.Time.Before(earliest)) {
				earliest = effectiveQuotas.ExpirationTime.Time
			}
		}
		if equality.Semantic.DeepEqual(old, effectiveQuotas) {
			return true
		}
		target.setEffectiveQuotas(effectiveQuotas)
		if err := r.client.Status().Update(ctx, target.obj); err != nil {
			errs = append(errs, fmt.Errorf("updating %s %q effectiveQuotas: %w", target.kind, target.obj.GetName(), err))
			return false
		}
		return true
	}

	// Pass 1: increase nominal quotas.
	failedIncreaseKeys := sets.New[quotaKey]()
	var secondPass []*effectiveQuotasUpdate
	for i := range updates {
		target := &updates[i]
		if len(target.increased) == 0 {
			secondPass = append(secondPass, target)
			continue
		}
		effectiveQuotas, deferred := target.finalStatus(), false
		// A decrease has to wait for the second pass only if another target
		// compensates for it with an increase.
		if slices.ContainsFunc(target.decreased, increasedKeys.Has) {
			if kept, ok := keepCurrentQuotas(target.final, target.current, increasedKeys); ok {
				effectiveQuotas, deferred = kept, true
			}
		}
		if !update(target, effectiveQuotas, !deferred) {
			failedIncreaseKeys.Insert(target.increased...)
			continue
		}
		if deferred {
			secondPass = append(secondPass, target)
		}
	}

	// Pass 2: decrease nominal quotas, and renew expirationTime of the unchanged targets.
	for _, target := range secondPass {
		if slices.ContainsFunc(target.decreased, failedIncreaseKeys.Has) {
			continue
		}
		update(target, target.finalStatus(), true)
	}

	if len(errs) > 0 || earliest.IsZero() {
		return time.Time{}, errors.Join(errs...)
	}
	return earliest.Add(-ttl / 2), nil
}

// nextExpirationTime keeps the current expirationTime while the quota is unchanged and
// more than half of the TTL, and at most the TTL, is left. Otherwise it returns
// now plus the TTL, in whole seconds as the API server stores it.
func nextExpirationTime(oldEffectiveQuotas, newEffectiveQuotas *kueue.EffectiveQuotaStatus, ttl time.Duration, now time.Time) *metav1.Time {
	if oldEffectiveQuotas != nil && oldEffectiveQuotas.ExpirationTime != nil {
		oldQuotas := *oldEffectiveQuotas
		oldQuotas.ExpirationTime = newEffectiveQuotas.ExpirationTime
		left := oldEffectiveQuotas.ExpirationTime.Sub(now)
		if left > ttl/2 && left <= ttl && equality.Semantic.DeepEqual(&oldQuotas, newEffectiveQuotas) {
			return oldEffectiveQuotas.ExpirationTime
		}
	}
	return &metav1.Time{Time: now.Add(ttl).Truncate(time.Second)}
}

type quotaKey struct {
	flavor   kueuealpha.ResourceFlavorReference
	resource corev1.ResourceName
}

type quotaParticipant struct {
	kind             kueuealpha.SubtreeRootRefKind
	name             string
	uid              types.UID
	specNominalQuota resource.Quantity
}

// getParticipantID returns a canonical identifier string for a participant Cohort or ClusterQueue.
func getParticipantID(kind kueuealpha.SubtreeRootRefKind, name string) string {
	return string(kind) + "/" + name
}

// indexParticipantsByQuotaKey indexes Cohorts and ClusterQueues by the (flavor, resource) pairs they declare in spec.resourceGroups.
func indexParticipantsByQuotaKey(cohorts []kueue.Cohort, clusterQueues []kueue.ClusterQueue) map[quotaKey][]quotaParticipant {
	index := make(map[quotaKey][]quotaParticipant)

	addParticipants := func(kind kueuealpha.SubtreeRootRefKind, name string, uid types.UID, rgs []kueue.ResourceGroup) {
		for _, rg := range rgs {
			for _, f := range rg.Flavors {
				for _, r := range f.Resources {
					key := quotaKey{flavor: kueuealpha.ResourceFlavorReference(f.Name), resource: r.Name}
					index[key] = append(index[key], quotaParticipant{
						kind:             kind,
						name:             name,
						uid:              uid,
						specNominalQuota: r.NominalQuota,
					})
				}
			}
		}
	}

	for _, cohort := range cohorts {
		addParticipants(kueuealpha.CohortSubtreeRootRefKind, cohort.Name, cohort.UID, cohort.Spec.ResourceGroups)
	}
	for _, cq := range clusterQueues {
		addParticipants(kueuealpha.ClusterQueueSubtreeRootRefKind, cq.Name, cq.UID, cq.Spec.ResourceGroups)
	}

	return index
}

type remainderEntry struct {
	participant quotaParticipant
	floor       *inf.Dec
	remainder   *inf.Dec
}

// distributeCapacityProportionally distributes total capacity among participants using the largest-remainder method
// for deterministic proportional allocation per KEP-12382:
//  1. Determines the resource scale and unit: milliCPU (1m, scale 3) for CPU; integer (scale 0) for other resources.
//  2. Calculates each participant's floor_i and exact remainder_i = (capacity * specNominal_i) - (floor_i * sumSpecNominal).
//  3. Calculates the unallocated surplus capacity: diff = capacity - sum(floor_i).
//  4. Sorts participants by remainder descending. Ties are broken deterministically by object UID (lexicographical).
//  5. Assigns final allocations, adding +1 capacity unit to each of the top N participants (where N = diff / unit), and records the result.
func distributeCapacityProportionally(
	resourceName corev1.ResourceName,
	capacity resource.Quantity,
	participants []quotaParticipant,
) map[string]resource.Quantity {
	result := make(map[string]resource.Quantity, len(participants))
	if len(participants) == 0 {
		return result
	}

	sumSpecNominalQuota := new(inf.Dec)
	for _, p := range participants {
		sumSpecNominalQuota.Add(sumSpecNominalQuota, p.specNominalQuota.AsDec())
	}

	if sumSpecNominalQuota.Sign() <= 0 {
		for _, p := range participants {
			result[getParticipantID(p.kind, p.name)] = *resource.NewQuantity(0, capacity.Format)
		}
		return result
	}

	// Step 1: Determine the resource scale and unit.
	// Per KEP-12382, CPU is distributed in milliCPUs (1m, scale 3) because container CPU requests in Kubernetes
	// are fractional down to millicores. Other resources (e.g. memory in bytes, GPUs, or scalar items) use integer units (scale 0).
	var scale inf.Scale
	if resourceName == corev1.ResourceCPU {
		scale = 3
	}
	unitDec := inf.NewDec(1, scale)

	capacityAtScale := new(inf.Dec).Round(capacity.AsDec(), scale, inf.RoundDown)

	// Step 2: Calculate floor_i and exact remainder_i = (capacity * specNominal_i) - (floor_i * sumSpecNominal).
	entries := make([]remainderEntry, len(participants))
	sumFloors := new(inf.Dec)

	for i, p := range participants {
		idealNumerator := new(inf.Dec).Mul(capacityAtScale, p.specNominalQuota.AsDec())
		floor := new(inf.Dec).QuoRound(idealNumerator, sumSpecNominalQuota, scale, inf.RoundDown)

		floorTimesSum := new(inf.Dec).Mul(floor, sumSpecNominalQuota)
		remainder := new(inf.Dec).Sub(idealNumerator, floorTimesSum)

		entries[i] = remainderEntry{participant: p, floor: floor, remainder: remainder}
		sumFloors.Add(sumFloors, floor)
	}

	// Step 3: Calculate unallocated surplus capacity (diff) and number of surplus units (surplusUnits).
	// Mathematically, 0 <= surplusUnits < len(entries) is guaranteed by the largest-remainder method.
	diff := new(inf.Dec).Sub(capacityAtScale, sumFloors)
	surplusUnits := int(diff.UnscaledBig().Int64())

	// Step 4: Sort participants by remainder descending, breaking ties deterministically by object UID per KEP-12382.
	slices.SortFunc(entries, func(a, b remainderEntry) int {
		if cmp := b.remainder.Cmp(a.remainder); cmp != 0 {
			return cmp
		}
		return strings.Compare(string(a.participant.uid), string(b.participant.uid))
	})

	// Step 5: Assign final allocations, adding +1 capacity unit to each of the top N (surplusUnits) participants, and record them in result.
	for i, entry := range entries {
		allocated := entry.floor
		if i < surplusUnits {
			allocated = new(inf.Dec).Add(allocated, unitDec)
		}
		result[getParticipantID(entry.participant.kind, entry.participant.name)] = *resource.NewDecimalQuantity(*allocated, capacity.Format)
	}

	return result
}

// buildEffectiveQuotas creates an EffectiveQuotaStatus for a participant with its allocated nominal quotas.
// For ClusterQueues, any non-null lendingLimit is capped at the effective nominalQuota per KEP-12382.
func buildEffectiveQuotas(
	orchestratorName string,
	kind kueuealpha.SubtreeRootRefKind,
	specResourceGroups []kueue.ResourceGroup,
	allocatedQuantities map[quotaKey]map[string]resource.Quantity,
	participantID string,
) *kueue.EffectiveQuotaStatus {
	if len(specResourceGroups) == 0 {
		return &kueue.EffectiveQuotaStatus{
			OrchestratorRef: kueue.EffectiveQuotaStatusOrchestratorRef{
				APIGroup: kueuealpha.SchemeGroupVersion.Group,
				Kind:     dynamicQuotaOrchestratorKind,
				Name:     orchestratorName,
			},
			ResourceGroups: []kueue.ResourceGroup{},
		}
	}
	effectiveResourceGroups := make([]kueue.ResourceGroup, len(specResourceGroups))
	for i, resourceGroup := range specResourceGroups {
		effectiveResourceGroups[i] = *resourceGroup.DeepCopy()
		for j, flavorQuotas := range effectiveResourceGroups[i].Flavors {
			for k, resourceQuota := range flavorQuotas.Resources {
				key := quotaKey{
					flavor:   kueuealpha.ResourceFlavorReference(flavorQuotas.Name),
					resource: resourceQuota.Name,
				}
				if participantAllocations, found := allocatedQuantities[key]; found {
					if allocated, ok := participantAllocations[participantID]; ok {
						effectiveResourceGroups[i].Flavors[j].Resources[k].NominalQuota = allocated
						if kind == kueuealpha.ClusterQueueSubtreeRootRefKind && resourceQuota.LendingLimit != nil {
							if resourceQuota.LendingLimit.Cmp(allocated) > 0 {
								effectiveResourceGroups[i].Flavors[j].Resources[k].LendingLimit = new(allocated.DeepCopy())
							}
						}
					}
				}
			}
		}
	}

	return &kueue.EffectiveQuotaStatus{
		OrchestratorRef: kueue.EffectiveQuotaStatusOrchestratorRef{
			APIGroup: kueuealpha.SchemeGroupVersion.Group,
			Kind:     dynamicQuotaOrchestratorKind,
			Name:     orchestratorName,
		},
		ResourceGroups: effectiveResourceGroups,
	}
}

// subtree holds the ClusterQueues and Cohorts in the subtree of a DynamicQuotaOrchestrator.
type subtree struct {
	// clusterQueues and cohorts get effective quotas.
	clusterQueues []kueue.ClusterQueue
	cohorts       []kueue.Cohort
	// excludedClusterQueues and excludedCohorts keep the quotas of spec.resourceGroups.
	excludedClusterQueues []kueue.ClusterQueue
	excludedCohorts       []kueue.Cohort
}

// resolveSubtree traverses the quota hierarchy downwards from the specified root reference to find all member ClusterQueues and Cohorts.
// A ClusterQueue or Cohort is excluded if excludedRefs lists it, or lists a Cohort above it in the subtree.
// The root is never excluded.
func (r *Reconciler) resolveSubtree(
	ctx context.Context,
	rootRef kueuealpha.CapacityDistributionSubtreeRootRef,
	excludedRefs sets.Set[kueuealpha.CapacityDistributionSubtreeRootRef],
) (*subtree, error) {
	if rootRef.Kind == kueuealpha.ClusterQueueSubtreeRootRefKind {
		var clusterQueue kueue.ClusterQueue
		if err := r.client.Get(ctx, types.NamespacedName{Name: rootRef.Name}, &clusterQueue); err != nil {
			return nil, err
		}
		return &subtree{clusterQueues: []kueue.ClusterQueue{clusterQueue}}, nil
	}

	if rootRef.Kind == kueuealpha.CohortSubtreeRootRefKind {
		var rootCohort kueue.Cohort
		if err := r.client.Get(ctx, types.NamespacedName{Name: rootRef.Name}, &rootCohort); err != nil {
			return nil, err
		}

		tree := &subtree{cohorts: []kueue.Cohort{rootCohort}}
		cohortQueue := []string{rootCohort.Name}
		visitedCohorts := sets.New(rootCohort.Name)
		excludedCohortNames := sets.New[string]()

		for len(cohortQueue) > 0 {
			currentCohortName := cohortQueue[0]
			cohortQueue = cohortQueue[1:]
			// An excluded Cohort excludes everything below it.
			currentExcluded := excludedCohortNames.Has(currentCohortName)

			// Find direct ClusterQueues under this cohort using indexer
			var cqList kueue.ClusterQueueList
			if err := r.client.List(ctx, &cqList, client.MatchingFields{
				indexer.ClusterQueueCohortKey: currentCohortName,
			}); err != nil {
				return nil, err
			}
			for _, clusterQueue := range cqList.Items {
				ref := kueuealpha.CapacityDistributionSubtreeRootRef{Kind: kueuealpha.ClusterQueueSubtreeRootRefKind, Name: clusterQueue.Name}
				if currentExcluded || excludedRefs.Has(ref) {
					tree.excludedClusterQueues = append(tree.excludedClusterQueues, clusterQueue)
				} else {
					tree.clusterQueues = append(tree.clusterQueues, clusterQueue)
				}
			}

			// Find direct child Cohorts under this cohort using indexer
			var childCohortList kueue.CohortList
			if err := r.client.List(ctx, &childCohortList, client.MatchingFields{
				indexer.CohortParentKey: currentCohortName,
			}); err != nil {
				return nil, err
			}
			for _, child := range childCohortList.Items {
				if visitedCohorts.Has(child.Name) {
					continue
				}
				visitedCohorts.Insert(child.Name)
				cohortQueue = append(cohortQueue, child.Name)
				ref := kueuealpha.CapacityDistributionSubtreeRootRef{Kind: kueuealpha.CohortSubtreeRootRefKind, Name: child.Name}
				if currentExcluded || excludedRefs.Has(ref) {
					excludedCohortNames.Insert(child.Name)
					tree.excludedCohorts = append(tree.excludedCohorts, child)
				} else {
					tree.cohorts = append(tree.cohorts, child)
				}
			}
		}

		return tree, nil
	}

	return nil, fmt.Errorf("unsupported subtree root kind %q", rootRef.Kind)
}

type ancestryResult int

const (
	ancestorAbsent ancestryResult = iota
	ancestorPresent
	ancestorUnknown
)

// isStrictAncestor returns true if candidate is a strict ancestor of target in the cohort hierarchy.
func (r *Reconciler) isStrictAncestor(
	ctx context.Context,
	candidate kueuealpha.CapacityDistributionSubtreeRootRef,
	target kueuealpha.CapacityDistributionSubtreeRootRef,
) (bool, error) {
	result, err := r.ancestry(ctx, candidate, target)
	return result == ancestorPresent, err
}

// ancestry distinguishes an absent ancestor from an unresolved target or cycle.
// A referenced Cohort without an object is an implicit root with no parent.
func (r *Reconciler) ancestry(
	ctx context.Context,
	candidate kueuealpha.CapacityDistributionSubtreeRootRef,
	target kueuealpha.CapacityDistributionSubtreeRootRef,
) (ancestryResult, error) {
	if candidate.Kind != kueuealpha.CohortSubtreeRootRefKind || candidate == target {
		return ancestorAbsent, nil
	}

	currentName := target.Name
	switch target.Kind {
	case kueuealpha.ClusterQueueSubtreeRootRefKind:
		var cq kueue.ClusterQueue
		if err := r.client.Get(ctx, types.NamespacedName{Name: target.Name}, &cq); err != nil {
			if apierrors.IsNotFound(err) {
				return ancestorUnknown, nil
			}
			return ancestorUnknown, err
		}
		currentName = string(cq.Spec.CohortName)
	case kueuealpha.CohortSubtreeRootRefKind:
	default:
		return ancestorUnknown, nil
	}

	visited := sets.New[string]()
	for currentName != "" {
		if currentName == candidate.Name {
			return ancestorPresent, nil
		}
		if visited.Has(currentName) {
			return ancestorUnknown, nil
		}
		visited.Insert(currentName)
		var cohort kueue.Cohort
		if err := r.client.Get(ctx, types.NamespacedName{Name: currentName}, &cohort); err != nil {
			if !apierrors.IsNotFound(err) {
				return ancestorUnknown, err
			}
			if target.Kind == kueuealpha.CohortSubtreeRootRefKind && currentName == target.Name {
				return ancestorUnknown, nil
			}
			return ancestorAbsent, nil
		}
		currentName = string(cohort.Spec.ParentName)
	}
	return ancestorAbsent, nil
}

// hasPrecedence returns true if a has precedence over b (i.e. created earlier, breaking ties with UID).
func hasPrecedence(a, b *kueuealpha.DynamicQuotaOrchestrator) bool {
	if a.CreationTimestamp.Before(&b.CreationTimestamp) {
		return true
	}
	if b.CreationTimestamp.Before(&a.CreationTimestamp) {
		return false
	}
	return a.UID < b.UID
}

// setDistributionCondition sets the Distributed condition on the orchestrator status.
func (r *Reconciler) setDistributionCondition(orchestrator *kueuealpha.DynamicQuotaOrchestrator, status metav1.ConditionStatus, reason, message string) {
	apimeta.SetStatusCondition(&orchestrator.Status.Conditions, metav1.Condition{
		Type:               kueuealpha.DynamicQuotaOrchestratorDistributed,
		Status:             status,
		ObservedGeneration: orchestrator.Generation,
		Reason:             reason,
		Message:            api.TruncateConditionMessage(message),
	})
}
