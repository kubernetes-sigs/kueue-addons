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

package flinkdeployment

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	jobframeworktas "sigs.k8s.io/kueue/pkg/controller/jobframework/tas"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/podset"
	utilpod "sigs.k8s.io/kueue/pkg/util/pod"
	"sigs.k8s.io/kueue/pkg/workload"
	"sigs.k8s.io/kueue/pkg/workloadslicing"
)

var gvk = flinkv1beta1.GroupVersion.WithKind("FlinkDeployment")

const (
	frameworkName         = "flink.apache.org/flinkdeployment"
	jobManagerPodSetName  = "jobmanager"
	taskManagerPodSetName = "taskmanager"

	// Labels that Flink puts on the pods it creates in native mode.
	labelApp             = "app"
	labelType            = "type"
	labelComponent       = "component"
	typeNativeKubernetes = "flink-native-kubernetes"
	componentTaskManager = "taskmanager"

	// Annotations recording the highest TaskManager ordinal of the current Flink
	// job submission so elastic workload-slice names never collide across scale-ups.
	maxTaskManagerIDAnnotation    = "kueue.x-k8s.io/flink-max-taskmanager-id"
	maxTaskManagerIDJobAnnotation = "kueue.x-k8s.io/flink-max-taskmanager-id-job"
)

// The JobManager and TaskManager PodSets are always present, in this order.
const (
	jobManagerPodSetIndex  = 0
	taskManagerPodSetIndex = 1
	podSetsCount           = 2
)

func RegisterIntegration(m *jobframework.IntegrationManager) error {
	return m.RegisterIntegration(frameworkName, jobframework.IntegrationCallbacks{
		SetupIndexes:          SetupIndexes,
		NewJob:                newJob,
		NewReconciler:         NewReconciler,
		SetupWebhook:          SetupWebhook,
		JobType:               &flinkv1beta1.FlinkDeployment{},
		AddToScheme:           flinkv1beta1.AddToScheme,
		CanSupportIntegration: canSupportIntegration,
	})
}

// +kubebuilder:rbac:groups=flink.apache.org,resources=flinkdeployments,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=flink.apache.org,resources=flinkdeployments/status,verbs=get
// +kubebuilder:rbac:groups=flink.apache.org,resources=flinkdeployments/finalizers,verbs=update

func newJob() jobframework.GenericJob {
	return &flinkDeployment{}
}

var NewReconciler = jobframework.NewGenericReconcilerFactory(newJob,
	func(b *builder.Builder, _ client.Client) *builder.Builder {
		// The operator does not update FlinkDeployment status on TaskManager pod changes;
		// both PodsReady and elastic workload slicing inspect TaskManager pods directly.
		return b.Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(taskManagerPodToFlinkDeployment),
			builder.WithPredicates(predicate.Funcs{
				CreateFunc: func(event.CreateEvent) bool {
					return features.Enabled(features.ElasticJobsViaWorkloadSlices)
				},
				UpdateFunc: func(e event.UpdateEvent) bool {
					return podReadinessChanged(e) ||
						(features.Enabled(features.ElasticJobsViaWorkloadSlices) && podPhaseChanged(e))
				},
			}))
	},
)

func taskManagerPodToFlinkDeployment(_ context.Context, obj client.Object) []reconcile.Request {
	podLabels := obj.GetLabels()
	name := podLabels[labelApp]
	if podLabels[labelType] != typeNativeKubernetes || podLabels[labelComponent] != componentTaskManager || name == "" {
		return nil
	}
	return []reconcile.Request{{Namespace: obj.GetNamespace(), Name: name}}
}

func podReadinessChanged(e event.UpdateEvent) bool {
	oldPod, isOldPod := e.ObjectOld.(*corev1.Pod)
	newPod, isNewPod := e.ObjectNew.(*corev1.Pod)
	return !isOldPod || !isNewPod || isTaskManagerReady(oldPod) != isTaskManagerReady(newPod)
}

func podPhaseChanged(e event.UpdateEvent) bool {
	oldPod, isOldPod := e.ObjectOld.(*corev1.Pod)
	newPod, isNewPod := e.ObjectNew.(*corev1.Pod)
	return !isOldPod || !isNewPod || oldPod.Status.Phase != newPod.Status.Phase
}

type flinkDeployment flinkv1beta1.FlinkDeployment

var _ jobframework.GenericJob = (*flinkDeployment)(nil)
var _ jobframework.ElasticWorkloadNameProvider = (*flinkDeployment)(nil)
var _ jobframework.JobWithCustomAnnotations = (*flinkDeployment)(nil)

func (j *flinkDeployment) Object() client.Object {
	return (*flinkv1beta1.FlinkDeployment)(j)
}

func (j *flinkDeployment) isElastic() bool {
	return workloadslicing.Enabled(j.Object())
}

// IsSuspended treats a session cluster (no spec.job) as running: it cannot
// be suspended, and the webhook rejects it when Kueue manages it.
func (j *flinkDeployment) IsSuspended() bool {
	return j.Spec.Job != nil && j.Spec.Job.State == flinkv1beta1.JobStateSuspended
}

// IsActive reports whether the JobManager deployment still exists, e.g. while
// the operator takes the savepoint of a suspended job. A job the operator has
// suspended is not active: after a savepoint the operator stops the job and its
// TaskManagers but keeps the JobManager until the shutdown TTL passes.
func (j *flinkDeployment) IsActive() bool {
	if j.IsSuspended() && j.Status.LifecycleState == flinkv1beta1.ResourceLifecycleStateSuspended {
		return false
	}
	status := j.Status.JobManagerDeploymentStatus
	return status != "" && status != flinkv1beta1.JobManagerDeploymentStatusMissing
}

func (j *flinkDeployment) Suspend() {
	if j.Spec.Job != nil {
		j.Spec.Job.State = flinkv1beta1.JobStateSuspended
	}
}

func (j *flinkDeployment) GVK() schema.GroupVersionKind {
	return gvk
}

func (j *flinkDeployment) PodLabelSelector() string {
	return labels.SelectorFromSet(labels.Set{
		labelApp:  j.Name,
		labelType: typeNativeKubernetes,
	}).String()
}

func (j *flinkDeployment) PodSets(ctx context.Context, c client.Client) ([]kueue.PodSet, error) {
	podSets, errs, listErr := j.buildPodSetsForClient(ctx, c)
	if listErr != nil {
		return nil, listErr
	}
	if len(errs) > 0 {
		return nil, errs.ToAggregate()
	}
	if features.Enabled(features.TopologyAwareScheduling) {
		for i := range podSets {
			topologyRequest, err := jobframeworktas.NewPodSetTopologyRequest(&podSets[i].Template.ObjectMeta).Build()
			if err != nil {
				return nil, err
			}
			podSets[i].TopologyRequest = topologyRequest
		}
	}
	return podSets, nil
}

func (j *flinkDeployment) RunWithPodSetsInfo(ctx context.Context, _ client.Client, podSetsInfo []podset.PodSetInfo) error {
	if len(podSetsInfo) != podSetsCount {
		return podset.BadPodSetsInfoLenError(podSetsCount, len(podSetsInfo))
	}
	if j.Spec.Job == nil {
		return podset.BadPodSetsUpdateError("job", errors.New("spec.job is not set"))
	}
	log := ctrl.LoggerFrom(ctx)
	for index, info := range podSetsInfo {
		template := j.componentPodTemplate(index, true)
		if *template == nil {
			*template = &corev1.PodTemplateSpec{}
		}
		if err := podset.Merge(log, &(*template).ObjectMeta, &(*template).Spec, info); err != nil {
			return podset.BadPodSetsUpdateError(string(info.Name), err)
		}
	}
	j.Spec.Job.State = flinkv1beta1.JobStateRunning
	return nil
}

// RestorePodSetsInfo sets the component pod templates back to the values
// recorded in the Workload, stripping values inherited from spec.podTemplate first.
func (j *flinkDeployment) RestorePodSetsInfo(ctx context.Context, podSetsInfo []podset.PodSetInfo) bool {
	if len(podSetsInfo) != podSetsCount {
		ctrl.LoggerFrom(ctx).V(1).Info(
			"Skipping pod set info restore because the pod set count does not match the admitted workload",
			"expectedCount", podSetsCount,
			"gotCount", len(podSetsInfo),
		)
		return false
	}
	changed := false
	for index, info := range podSetsInfo {
		info = withoutCommonTemplate(info, j.Spec.PodTemplate)
		template := j.componentPodTemplate(index, false)
		if template == nil || *template == nil {
			if isEmptyInfo(info) {
				continue
			}
			template = j.componentPodTemplate(index, true)
			*template = &corev1.PodTemplateSpec{}
		}
		changed = podset.RestorePodSpec(&(*template).ObjectMeta, &(*template).Spec, info) || changed
	}
	return changed
}

// Finished ignores job state while suspended or before the operator reconciles a resume.
// FINISHED finishes the Workload as succeeded (except when LifecycleState is FAILED, which
// can occur if a resume reconcile errors while stale FINISHED state remains from savepoint-suspend).
// FAILED and CANCELED finish the Workload as failed.
func (j *flinkDeployment) Finished(_ context.Context) (message string, success, finished bool) {
	if j.IsSuspended() {
		return "", false, false
	}
	switch j.Status.LifecycleState {
	case flinkv1beta1.ResourceLifecycleStateDeployed, flinkv1beta1.ResourceLifecycleStateStable,
		flinkv1beta1.ResourceLifecycleStateRolledBack, flinkv1beta1.ResourceLifecycleStateFailed:
	default:
		return "", false, false
	}
	switch j.Status.JobStatus.State {
	case flinkv1beta1.FlinkJobStateFinished:
		if j.Status.LifecycleState == flinkv1beta1.ResourceLifecycleStateFailed {
			return "", false, false
		}
		return j.Status.Error, true, true
	case flinkv1beta1.FlinkJobStateFailed, flinkv1beta1.FlinkJobStateCanceled:
		return j.Status.Error, false, true
	}
	return "", false, false
}

// PodsReady requires the expected TaskManager pods to be Running and Ready: Flink
// marks the job RUNNING while still waiting for slots. For admitted elastic jobs,
// expected comes from the admitted Workload slice's granted TaskManager count.
func (j *flinkDeployment) PodsReady(ctx context.Context, c client.Client, options ...jobframework.PodsReadyOption) bool {
	if j.Status.JobManagerDeploymentStatus != flinkv1beta1.JobManagerDeploymentStatusReady ||
		j.Status.JobStatus.State != flinkv1beta1.FlinkJobStateRunning {
		podsReadyChecksTotal.WithLabelValues("not_ready").Inc()
		return false
	}
	conf, err := flattenFlinkConfiguration(j.Spec.FlinkConfiguration)
	if err != nil {
		podsReadyChecksTotal.WithLabelValues("error").Inc()
		return false
	}
	expected, fieldErr := j.taskManagerCount(conf)
	if fieldErr != nil {
		podsReadyChecksTotal.WithLabelValues("error").Inc()
		return false
	}
	if j.isElastic() {
		if wl := jobframework.PodsReadyWorkload(options...); wl != nil && workload.IsAdmitted(wl) {
			if granted, ok := workload.ExtractGrantedPodSetCounts(wl)[taskManagerPodSetName]; ok {
				expected = granted
			}
		}
	}
	stats, err := j.taskManagerPodStats(ctx, c)
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Listing TaskManager pods for PodsReady")
		podsReadyChecksTotal.WithLabelValues("error").Inc()
		return false
	}
	if stats.ready >= expected {
		podsReadyChecksTotal.WithLabelValues("ready").Inc()
		return true
	}
	ctrl.LoggerFrom(ctx).V(4).Info("Waiting for TaskManager pods to become ready",
		"ready", stats.ready, "expected", expected, "active", stats.active)
	podsReadyChecksTotal.WithLabelValues("not_ready").Inc()
	return false
}

type tmOrdinal struct {
	attempt int
	id      int
}

func (o tmOrdinal) greaterThan(other tmOrdinal) bool {
	if o.attempt != other.attempt {
		return o.attempt > other.attempt
	}
	return o.id > other.id
}

func (o tmOrdinal) String() string {
	return fmt.Sprintf("%d_%d", o.attempt, o.id)
}

func parseStoredTMOrdinal(s string) tmOrdinal {
	parts := strings.SplitN(s, "_", 2)
	if len(parts) != 2 {
		return tmOrdinal{}
	}
	a, errA := strconv.Atoi(parts[0])
	id, errID := strconv.Atoi(parts[1])
	if errA != nil || errID != nil || a < 1 || id < 1 {
		return tmOrdinal{}
	}
	return tmOrdinal{attempt: a, id: id}
}

// parseTaskManagerOrdinal extracts (attempt, podID) from Flink's native
// "<app>-taskmanager-<attempt>-<podID>" pod naming.
func parseTaskManagerOrdinal(appName, podName string) (tmOrdinal, bool) {
	prefix := appName + "-taskmanager-"
	rest, ok := strings.CutPrefix(podName, prefix)
	if !ok {
		return tmOrdinal{}, false
	}
	parts := strings.SplitN(rest, "-", 2)
	if len(parts) != 2 {
		return tmOrdinal{}, false
	}
	a, errA := strconv.Atoi(parts[0])
	id, errID := strconv.Atoi(parts[1])
	if errA != nil || errID != nil || a < 1 || id < 1 {
		return tmOrdinal{}, false
	}
	return tmOrdinal{attempt: a, id: id}, true
}

func (j *flinkDeployment) jobManagerStarted() bool {
	if j.IsSuspended() || j.Status.LifecycleState == flinkv1beta1.ResourceLifecycleStateSuspended {
		return false
	}
	if j.Status.JobManagerDeploymentStatus == flinkv1beta1.JobManagerDeploymentStatusReady {
		return true
	}
	switch j.Status.JobStatus.State {
	case flinkv1beta1.FlinkJobStateRunning, flinkv1beta1.FlinkJobStateFinished,
		flinkv1beta1.FlinkJobStateFailed, flinkv1beta1.FlinkJobStateCanceled:
		return true
	}
	return false
}

func (j *flinkDeployment) currentJobIdentity() string {
	if j.Status.JobStatus.JobID != "" {
		return j.Status.JobStatus.JobID
	}
	return "gen-" + strconv.FormatInt(j.Generation, 10)
}

func (j *flinkDeployment) recordedMaxTaskManagerOrdinal() tmOrdinal {
	if j.Annotations[maxTaskManagerIDJobAnnotation] != j.currentJobIdentity() {
		return tmOrdinal{}
	}
	return parseStoredTMOrdinal(j.Annotations[maxTaskManagerIDAnnotation])
}

type tmPodStats struct {
	active int32
	ready  int32
	maxOrd tmOrdinal
}

func (j *flinkDeployment) taskManagerPodStats(ctx context.Context, c client.Client) (tmPodStats, error) {
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(j.Namespace), client.MatchingLabels{
		labelApp:       j.Name,
		labelType:      typeNativeKubernetes,
		labelComponent: componentTaskManager,
	}, client.UnsafeDisableDeepCopy); err != nil {
		return tmPodStats{}, err
	}
	stats := tmPodStats{maxOrd: j.recordedMaxTaskManagerOrdinal()}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.Phase == corev1.PodPending || pod.Status.Phase == corev1.PodRunning {
			stats.active++
		}
		if isTaskManagerReady(pod) {
			stats.ready++
		}
		if ord, ok := parseTaskManagerOrdinal(j.Name, pod.Name); ok && ord.greaterThan(stats.maxOrd) {
			stats.maxOrd = ord
		}
	}
	return stats, nil
}

// numTaskManagers returns the TaskManager PodSet count to request quota for.
// On an elastic FlinkDeployment whose JobManager has started, the count follows
// live Pending + Running TaskManager pods, holding at least the initial spec count
// while the first TaskManagers ramp up.
func (j *flinkDeployment) numTaskManagers(ctx context.Context, c client.Client, conf map[string]string) (int32, *field.Error, error) {
	initial, fieldErr := j.taskManagerCount(conf)
	if fieldErr != nil {
		return 0, fieldErr, nil
	}
	if !j.isElastic() || c == nil || !j.jobManagerStarted() {
		return initial, nil, nil
	}
	stats, err := j.taskManagerPodStats(ctx, c)
	if err != nil {
		return 0, nil, err
	}
	// Hold at least initial until the JobManager has created all initial
	// TaskManagers or stopped one (meaning it already lowered its target).
	rampingUp := stats.maxOrd.attempt <= 1 && stats.maxOrd.id < int(initial) && stats.maxOrd.id <= int(stats.active)
	if rampingUp {
		return max(initial, stats.active), nil, nil
	}
	return max(stats.active, 1), nil, nil
}

func (j *flinkDeployment) GetCustomAnnotations(ctx context.Context, c client.Client) (map[string]string, error) {
	if !j.isElastic() || !j.jobManagerStarted() {
		return nil, nil
	}
	stats, err := j.taskManagerPodStats(ctx, c)
	if err != nil {
		return nil, err
	}
	if stats.maxOrd.id == 0 {
		return nil, nil
	}
	return map[string]string{
		maxTaskManagerIDAnnotation:    stats.maxOrd.String(),
		maxTaskManagerIDJobAnnotation: j.currentJobIdentity(),
	}, nil
}

func (j *flinkDeployment) GetWorkloadNameExtraPart() string {
	extra := strconv.FormatInt(j.Generation, 10)
	if ord := j.recordedMaxTaskManagerOrdinal(); ord.id > 0 {
		extra += "_" + ord.String()
	}
	return extra
}

func isTaskManagerReady(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	return utilpod.HasCondition(pod, &corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})
}

func (j *flinkDeployment) componentPodTemplate(index int, create bool) **corev1.PodTemplateSpec {
	switch index {
	case jobManagerPodSetIndex:
		if j.Spec.JobManager == nil {
			if !create {
				return nil
			}
			j.Spec.JobManager = &flinkv1beta1.JobManagerSpec{}
		}
		return &j.Spec.JobManager.PodTemplate
	case taskManagerPodSetIndex:
		if j.Spec.TaskManager == nil {
			if !create {
				return nil
			}
			j.Spec.TaskManager = &flinkv1beta1.TaskManagerSpec{}
		}
		return &j.Spec.TaskManager.PodTemplate
	}
	return nil
}

func withoutCommonTemplate(info podset.PodSetInfo, common *corev1.PodTemplateSpec) podset.PodSetInfo {
	if common == nil {
		return info
	}
	info.Annotations = withoutEqualEntries(info.Annotations, common.Annotations)
	info.Labels = withoutEqualEntries(info.Labels, common.Labels)
	info.NodeSelector = withoutEqualEntries(info.NodeSelector, common.Spec.NodeSelector)
	info.Tolerations = withoutElementsFunc(info.Tolerations, common.Spec.Tolerations, func(a, b corev1.Toleration) bool {
		return apiequality.Semantic.DeepEqual(a, b)
	})
	info.SchedulingGates = withoutElements(info.SchedulingGates, common.Spec.SchedulingGates)
	return info
}

func withoutEqualEntries(m, common map[string]string) map[string]string {
	var out map[string]string
	for k, v := range m {
		if cv, found := common[k]; found && cv == v {
			continue
		}
		if out == nil {
			out = make(map[string]string, len(m))
		}
		out[k] = v
	}
	return out
}

func withoutElements[T comparable](s, common []T) []T {
	return withoutElementsFunc(s, common, func(a, b T) bool { return a == b })
}

func withoutElementsFunc[T any](s, common []T, equal func(T, T) bool) []T {
	out := slices.Clone(s)
	for _, c := range common {
		if i := slices.IndexFunc(out, func(e T) bool { return equal(e, c) }); i >= 0 {
			out = slices.Delete(out, i, i+1)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func isEmptyInfo(info podset.PodSetInfo) bool {
	return len(info.Annotations) == 0 && len(info.Labels) == 0 && len(info.NodeSelector) == 0 &&
		len(info.Tolerations) == 0 && len(info.SchedulingGates) == 0
}

func SetupIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	return jobframework.SetupWorkloadOwnerIndex(ctx, indexer, gvk)
}

func GetWorkloadNameForFlinkDeployment(name string, uid types.UID) string {
	return jobframework.GetWorkloadNameForOwnerWithGVK(name, uid, gvk)
}

func canSupportIntegration(_ ...jobframework.Option) (bool, error) {
	return true, nil
}

func fromObject(o runtime.Object) *flinkDeployment {
	return (*flinkDeployment)(o.(*flinkv1beta1.FlinkDeployment))
}
