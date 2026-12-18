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
	"encoding/json"
	"reflect"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	flinkv1beta1 "sigs.k8s.io/kueue-addons/integrations/flink/apis/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	jobframeworktas "sigs.k8s.io/kueue/pkg/controller/jobframework/tas"
	"sigs.k8s.io/kueue/pkg/features"
	utilpod "sigs.k8s.io/kueue/pkg/util/pod"
	"sigs.k8s.io/kueue/pkg/util/webhook"
	"sigs.k8s.io/kueue/pkg/workloadslicing"
)

const (
	statelessUpgradeModeWarning = "spec.job.upgradeMode is stateless: the job state is lost when Kueue suspends the job on preemption or eviction"
	omittedUpgradeModeWarning   = "spec.job.upgradeMode is not set and the operator default is stateless: the job state is lost when Kueue suspends the job on preemption or eviction"
	lastStateWithoutHAWarning   = "spec.job.upgradeMode is last-state and spec.flinkConfiguration[" + confHAType + "] is not set: the operator may refuse to suspend the job without high availability, so Kueue cannot release its quota"
	jmShutdownTTLWarning        = "spec.flinkConfiguration[" + confJMShutdownTTL + "] is not zero: Kueue releases the quota of a finished or suspended job while its JobManager keeps running for this time"

	// defaultJMShutdownTTL removes the JobManager of a finished or
	// savepoint-suspended job at the operator's next reconcile rather than
	// leaving it running for the operator's 1-day default after quota release.
	defaultJMShutdownTTL = "0s"
)

var (
	elasticJobAnnotationPath = field.NewPath("metadata", "annotations").Key(workloadslicing.EnabledAnnotationKey)
	podSetPaths              = [podSetsCount]*field.Path{
		jobManagerPodSetIndex:  jobManagerPath,
		taskManagerPodSetIndex: taskManagerPath,
	}
)

type flinkDeploymentWebhook struct {
	integrationManager           *jobframework.IntegrationManager
	client                       client.Client
	queues                       *qcache.Manager
	manageJobsWithoutQueueName   bool
	managedJobsNamespaceSelector labels.Selector
	maxTimeoutOnWorkload         *metav1.Duration
}

func SetupWebhook(mgr ctrl.Manager, opts ...jobframework.Option) error {
	options := jobframework.ProcessOptions(opts...)
	im := options.IntegrationManager
	if im == nil {
		im = jobframework.NewIntegrationManager()
		if err := RegisterIntegration(im); err != nil {
			return err
		}
	}
	wh := &flinkDeploymentWebhook{
		integrationManager:           im,
		client:                       mgr.GetClient(),
		queues:                       options.Queues,
		manageJobsWithoutQueueName:   options.ManageJobsWithoutQueueName,
		managedJobsNamespaceSelector: options.ManagedJobsNamespaceSelector,
		maxTimeoutOnWorkload:         options.MaxTimeoutOnWorkload,
	}
	obj := &flinkv1beta1.FlinkDeployment{}
	if options.NoopWebhook {
		return webhook.SetupNoopWebhook(mgr, obj)
	}
	return ctrl.NewWebhookManagedBy(mgr, obj).
		WithValidator(wh).
		WithDefaulter(wh).
		WithLogConstructor(jobframework.WebhookLogConstructor(gvk, options.RoleTracker)).
		Complete()
}

func (w *flinkDeploymentWebhook) defaultLocalQueueExist(ctx context.Context) (func(string) bool, *error) {
	var lookupErr error
	if w.queues != nil {
		return w.queues.DefaultLocalQueueExist, &lookupErr
	}
	return func(namespace string) bool {
		if w.client == nil {
			return false
		}
		var lq kueue.LocalQueue
		if err := w.client.Get(ctx, types.NamespacedName{
			Namespace: namespace,
			Name:      string(controllerconstants.DefaultLocalQueueName),
		}, &lq); err != nil {
			if !apierrors.IsNotFound(err) {
				lookupErr = err
			}
			return false
		}
		return true
	}, &lookupErr
}

func (w *flinkDeploymentWebhook) isNamespaceManaged(ctx context.Context, namespace string) (bool, error) {
	if w.managedJobsNamespaceSelector == nil || w.managedJobsNamespaceSelector.Empty() || w.client == nil {
		return true, nil
	}
	var ns corev1.Namespace
	if err := w.client.Get(ctx, types.NamespacedName{Name: namespace}, &ns); err != nil {
		return false, err
	}
	return w.managedJobsNamespaceSelector.Matches(labels.Set(ns.Labels)), nil
}

// +kubebuilder:webhook:path=/mutate-flink-apache-org-v1beta1-flinkdeployment,mutating=true,failurePolicy=fail,sideEffects=None,groups=flink.apache.org,resources=flinkdeployments,verbs=create;update,versions=v1beta1,name=mflinkdeployment.kb.io,admissionReviewVersions=v1

var _ admission.Defaulter[*flinkv1beta1.FlinkDeployment] = &flinkDeploymentWebhook{}

// Default implements admission.Defaulter.
func (w *flinkDeploymentWebhook) Default(ctx context.Context, obj *flinkv1beta1.FlinkDeployment) error {
	log := ctrl.LoggerFrom(ctx).WithName("flinkdeployment-webhook")
	log.V(5).Info("Applying defaults")

	// oldObj is nil on create. An error indicates an undecodable old object.
	oldObj, err := webhook.OldObjectFromContext[flinkv1beta1.FlinkDeployment](ctx)
	if err != nil {
		webhookRequestsTotal.WithLabelValues("mutate", "error").Inc()
		return err
	}
	original := obj.DeepCopy()
	if oldObj == nil {
		err = w.applyDefaults(ctx, fromObject(obj))
	} else {
		err = w.applyUpdateDefaults(fromObject(oldObj), fromObject(obj))
	}
	if err != nil {
		webhookRequestsTotal.WithLabelValues("mutate", "error").Inc()
		return err
	}
	// controller-runtime computes a JSON patch from the encoded struct; corev1.PodSpec
	// marshals nil Containers as null, which the FlinkDeployment CRD rejects.
	if !reflect.DeepEqual(original, obj) {
		setEmptyContainers(obj)
	}
	webhookRequestsTotal.WithLabelValues("mutate", "allowed").Inc()
	return nil
}

func (w *flinkDeploymentWebhook) applyDefaults(ctx context.Context, job *flinkDeployment) error {
	// Strip controller-owned elastic ordinal annotations if a user sets them on create.
	delete(job.Annotations, maxTaskManagerIDAnnotation)
	delete(job.Annotations, maxTaskManagerIDJobAnnotation)

	defaultLQExist, lookupErr := w.defaultLocalQueueExist(ctx)
	if err := w.integrationManager.ApplyDefaultLocalQueue(ctx, w.client, job.Object(), defaultLQExist, w.managedJobsNamespaceSelector); err != nil {
		return err
	}
	if *lookupErr != nil {
		return *lookupErr
	}
	if err := w.integrationManager.ApplyDefaultWorkloadPriorityClass(ctx, w.client, job.Object(), w.managedJobsNamespaceSelector); err != nil {
		return err
	}
	if err := w.integrationManager.ApplyDefaultForSuspend(ctx, job, w.client, w.manageJobsWithoutQueueName, w.managedJobsNamespaceSelector); err != nil {
		return err
	}
	nsManaged, err := w.isNamespaceManaged(ctx, job.Namespace)
	if err != nil {
		return err
	}
	if !nsManaged {
		return nil
	}
	if err := w.defaultJMShutdownTTL(job); err != nil {
		return err
	}
	if w.isManaged(job) && job.isElastic() {
		// In native mode the JobManager creates TaskManager pods directly, including
		// on Autoscaler REST scale-up, so TaskManagers start gated until admitted.
		if job.Spec.TaskManager == nil {
			job.Spec.TaskManager = &flinkv1beta1.TaskManagerSpec{}
		}
		if job.Spec.TaskManager.PodTemplate == nil {
			job.Spec.TaskManager.PodTemplate = &corev1.PodTemplateSpec{}
		}
		utilpod.GateTemplate(job.Spec.TaskManager.PodTemplate, kueue.ElasticJobSchedulingGate)
	}
	return nil
}

// applyUpdateDefaults only sets the JobManager shutdown TTL when an update
// makes a suspended job managed.
func (w *flinkDeploymentWebhook) applyUpdateDefaults(oldJob, job *flinkDeployment) error {
	if w.isManaged(oldJob) {
		return nil
	}
	return w.defaultJMShutdownTTL(job)
}

func (w *flinkDeploymentWebhook) defaultJMShutdownTTL(job *flinkDeployment) error {
	if job.IsSuspended() && w.isManaged(job) && !setsJMShutdownTTL(job) {
		return applyDefaultJMShutdownTTL(job)
	}
	return nil
}

func setEmptyContainers(obj *flinkv1beta1.FlinkDeployment) {
	templates := []*corev1.PodTemplateSpec{obj.Spec.PodTemplate}
	if obj.Spec.JobManager != nil {
		templates = append(templates, obj.Spec.JobManager.PodTemplate)
	}
	if obj.Spec.TaskManager != nil {
		templates = append(templates, obj.Spec.TaskManager.PodTemplate)
	}
	for _, template := range templates {
		if template != nil && template.Spec.Containers == nil {
			template.Spec.Containers = []corev1.Container{}
		}
	}
}

func setsJMShutdownTTL(job *flinkDeployment) bool {
	conf, err := flattenFlinkConfiguration(job.Spec.FlinkConfiguration)
	if err != nil {
		return true
	}
	_, found := conf[confJMShutdownTTL]
	return found
}

func applyDefaultJMShutdownTTL(job *flinkDeployment) error {
	var raw map[string]json.RawMessage
	if c := job.Spec.FlinkConfiguration; c != nil && len(c.Raw) > 0 {
		if err := json.Unmarshal(c.Raw, &raw); err != nil {
			return err
		}
	}
	if raw == nil {
		raw = make(map[string]json.RawMessage, 1)
	}
	value, err := json.Marshal(defaultJMShutdownTTL)
	if err != nil {
		return err
	}
	raw[confJMShutdownTTL] = value
	out, err := json.Marshal(raw)
	if err != nil {
		return err
	}
	job.Spec.FlinkConfiguration = &runtime.RawExtension{Raw: out}
	return nil
}

// +kubebuilder:webhook:path=/validate-flink-apache-org-v1beta1-flinkdeployment,mutating=false,failurePolicy=fail,sideEffects=None,groups=flink.apache.org,resources=flinkdeployments,verbs=create;update,versions=v1beta1,name=vflinkdeployment.kb.io,admissionReviewVersions=v1

var _ admission.Validator[*flinkv1beta1.FlinkDeployment] = &flinkDeploymentWebhook{}

// ValidateCreate implements admission.Validator.
func (w *flinkDeploymentWebhook) ValidateCreate(ctx context.Context, obj *flinkv1beta1.FlinkDeployment) (admission.Warnings, error) {
	log := ctrl.LoggerFrom(ctx).WithName("flinkdeployment-webhook")
	log.V(5).Info("Validating create")
	job := fromObject(obj)
	var warnings admission.Warnings
	allErrors := w.validateCreate(ctx, job, w.maxTimeoutOnWorkload)
	if w.isManaged(job) {
		warnings = managedJobWarnings(obj)
		// Checked on create (and on newly elastic updates) so pre-existing elastic
		// FlinkDeployments stay updatable if ElasticJobsViaWorkloadSlices is turned off.
		if hasElasticJobAnnotation(obj) && !features.Enabled(features.ElasticJobsViaWorkloadSlices) {
			allErrors = append(allErrors, field.Forbidden(elasticJobAnnotationPath,
				"an elastic FlinkDeployment requires the ElasticJobsViaWorkloadSlices feature gate"))
		}
	}
	if err := allErrors.ToAggregate(); err != nil {
		log.V(3).Info("Rejected FlinkDeployment on create", "errorCount", len(allErrors))
		webhookRequestsTotal.WithLabelValues("validate_create", "denied").Inc()
		return warnings, err
	}
	webhookRequestsTotal.WithLabelValues("validate_create", "allowed").Inc()
	return warnings, nil
}

func managedJobWarnings(obj *flinkv1beta1.FlinkDeployment) admission.Warnings {
	var warnings admission.Warnings
	conf, confErr := flattenFlinkConfiguration(obj.Spec.FlinkConfiguration)
	if obj.Spec.Job != nil {
		switch obj.Spec.Job.UpgradeMode {
		case "":
			warnings = append(warnings, omittedUpgradeModeWarning)
		case flinkv1beta1.UpgradeModeStateless:
			warnings = append(warnings, statelessUpgradeModeWarning)
		case flinkv1beta1.UpgradeModeLastState:
			if confErr == nil && !setsHighAvailability(conf) {
				warnings = append(warnings, lastStateWithoutHAWarning)
			}
		}
	}
	if confErr == nil {
		if ttl, found := conf[confJMShutdownTTL]; found && !isZeroFlinkDuration(ttl) {
			warnings = append(warnings, jmShutdownTTLWarning)
		}
	}
	return warnings
}

// ValidateUpdate implements admission.Validator.
func (w *flinkDeploymentWebhook) ValidateUpdate(ctx context.Context, oldObj, newObj *flinkv1beta1.FlinkDeployment) (admission.Warnings, error) {
	oldJob, newJob := fromObject(oldObj), fromObject(newObj)
	if !jobframework.ShouldValidateRayOrSparkJobOnUpdate(oldJob, newJob, w.manageJobsWithoutQueueName) {
		return nil, nil
	}
	log := ctrl.LoggerFrom(ctx).WithName("flinkdeployment-webhook")
	log.V(5).Info("Validating update")
	defaultLQExist, lookupErr := w.defaultLocalQueueExist(ctx)
	allErrors := jobframework.ValidateJobOnUpdate(oldJob, newJob, defaultLQExist, w.maxTimeoutOnWorkload)
	if *lookupErr != nil {
		webhookRequestsTotal.WithLabelValues("validate_update", "error").Inc()
		return nil, *lookupErr
	}
	if w.isManaged(newJob) && hasElasticJobAnnotation(newObj) &&
		(!w.isManaged(oldJob) || !hasElasticJobAnnotation(oldObj)) &&
		!features.Enabled(features.ElasticJobsViaWorkloadSlices) {
		allErrors = append(allErrors, field.Forbidden(elasticJobAnnotationPath,
			"an elastic FlinkDeployment requires the ElasticJobsViaWorkloadSlices feature gate"))
	}
	allowElasticConfig := newJob.isElastic() || (w.isManaged(oldJob) && hasElasticJobAnnotation(oldObj))
	allErrors = append(allErrors, w.validateJob(ctx, newJob, allowElasticConfig, nil)...)
	var warnings admission.Warnings
	if !w.isManaged(oldJob) && w.isManaged(newJob) {
		warnings = managedJobWarnings(newObj)
	}
	if err := allErrors.ToAggregate(); err != nil {
		log.V(3).Info("Rejected FlinkDeployment on update", "errorCount", len(allErrors))
		webhookRequestsTotal.WithLabelValues("validate_update", "denied").Inc()
		return warnings, err
	}
	webhookRequestsTotal.WithLabelValues("validate_update", "allowed").Inc()
	return warnings, nil
}

// ValidateDelete implements admission.Validator.
func (w *flinkDeploymentWebhook) ValidateDelete(_ context.Context, _ *flinkv1beta1.FlinkDeployment) (admission.Warnings, error) {
	return nil, nil
}

func (w *flinkDeploymentWebhook) isManaged(job *flinkDeployment) bool {
	return w.manageJobsWithoutQueueName || jobframework.QueueName(job) != ""
}

func (w *flinkDeploymentWebhook) validateCreate(ctx context.Context, job *flinkDeployment, maxTimeoutOnWorkload *metav1.Duration) field.ErrorList {
	return w.validateJob(ctx, job, job.isElastic(), maxTimeoutOnWorkload)
}

func (w *flinkDeploymentWebhook) validateJob(ctx context.Context, job *flinkDeployment, allowElasticConfig bool, maxTimeoutOnWorkload *metav1.Duration) field.ErrorList {
	var allErrors field.ErrorList
	if w.isManaged(job) {
		conf, confErr := flattenFlinkConfiguration(job.Spec.FlinkConfiguration)
		allErrors = append(allErrors, validateSupportedShape(job, conf, confErr, allowElasticConfig)...)
		podSets, podSetErrs := job.buildPodSets(ctx)
		allErrors = append(allErrors, podSetErrs...)
		if len(podSetErrs) == 0 {
			if job.isElastic() {
				allErrors = append(allErrors, validateElasticJob(conf, confErr, podSets)...)
			}
			for i := range podSets {
				path := podSetPaths[i].Child("podTemplate", "metadata")
				meta := &podSets[i].Template.ObjectMeta
				allErrors = append(allErrors, jobframeworktas.ValidateElasticJobTopologyRequest(job, path, meta)...)
				if features.Enabled(features.TopologyAwareScheduling) {
					allErrors = append(allErrors, jobframeworktas.ValidateTASPodSetRequest(path, meta)...)
					allErrors = append(allErrors, jobframeworktas.ValidateSliceSizeAnnotationUpperBound(path, meta, &podSets[i])...)
				}
			}
		}
	}
	// TODO(https://github.com/kubernetes-sigs/kueue/issues/20918): remove this filter
	// once Kueue exposes an external elastic framework hook in jobframework.ValidateJobOnCreate
	// instead of checking its package-private built-in GVK allow-list (supportedElasticJobGVKs).
	for _, err := range jobframework.ValidateJobOnCreate(job, maxTimeoutOnWorkload) {
		if err.Type == field.ErrorTypeForbidden && err.Field == elasticJobAnnotationPath.String() {
			continue
		}
		allErrors = append(allErrors, err)
	}
	return allErrors
}

func hasElasticJobAnnotation(obj metav1.Object) bool {
	return obj.GetAnnotations()[workloadslicing.EnabledAnnotationKey] == workloadslicing.EnabledAnnotationValue
}

// validateSupportedShape allows native application clusters. Active autoscaler
// and reactive mode require an elastic FlinkDeployment; passive/advisory
// autoscaling (scaling.enabled=false) is allowed on all jobs.
func validateSupportedShape(job *flinkDeployment, conf map[string]string, confErr error, allowElasticConfig bool) field.ErrorList {
	var allErrors field.ErrorList
	if job.Spec.Job == nil {
		allErrors = append(allErrors, field.Required(jobPath, "a kueue managed FlinkDeployment must run in application mode; session clusters are not supported"))
	}
	if job.Spec.Mode != "" && job.Spec.Mode != flinkv1beta1.KubernetesDeploymentModeNative {
		allErrors = append(allErrors, field.NotSupported(specPath.Child("mode"), job.Spec.Mode, []flinkv1beta1.KubernetesDeploymentMode{flinkv1beta1.KubernetesDeploymentModeNative}))
	}
	if confErr != nil || allowElasticConfig {
		return allErrors
	}
	if value, found := conf[confSchedulerMode]; found && strings.EqualFold(strings.TrimSpace(value), "reactive") {
		allErrors = append(allErrors, field.Invalid(flinkConfigurationPath.Key(confSchedulerMode), value, "reactive mode is not supported for a kueue managed FlinkDeployment"))
	}
	if !isAutoscalerScalingDisabled(conf) {
		for _, key := range []string{confAutoscalerEnabled, confOldAutoscalerEnabled} {
			if value, found := conf[key]; found && strings.EqualFold(strings.TrimSpace(value), "true") {
				allErrors = append(allErrors, field.Invalid(flinkConfigurationPath.Key(key), value, "the autoscaler is not supported for a kueue managed FlinkDeployment"))
			}
		}
	}
	return allErrors
}

func isAutoscalerScalingDisabled(conf map[string]string) bool {
	for _, key := range []string{confAutoscalerScalingEnabled, confOldAutoscalerScalingEnabled} {
		if value, found := conf[key]; found {
			return strings.EqualFold(strings.TrimSpace(value), "false")
		}
	}
	return false
}

func validateElasticJob(conf map[string]string, confErr error, podSets []kueue.PodSet) field.ErrorList {
	var allErrors field.ErrorList
	gate := corev1.PodSchedulingGate{Name: kueue.ElasticJobSchedulingGate}
	tmGates := podSets[taskManagerPodSetIndex].Template.Spec.SchedulingGates
	if !slices.Contains(tmGates, gate) {
		allErrors = append(allErrors, field.Invalid(
			taskManagerPath.Child("podTemplate", "spec", "schedulingGates"),
			tmGates,
			"an elastic job must have the ElasticJobSchedulingGate",
		))
	}
	if confErr == nil {
		for _, key := range []string{confAutoscalerMemoryTuningEnabled, confOldAutoscalerMemoryTuningEnabled} {
			if value, found := conf[key]; found && strings.EqualFold(strings.TrimSpace(value), "true") {
				allErrors = append(allErrors, field.Invalid(
					flinkConfigurationPath.Key(key),
					value,
					"autoscaler memory tuning is not supported for an elastic kueue managed FlinkDeployment",
				))
			}
		}
	}
	return allErrors
}

func setsHighAvailability(conf map[string]string) bool {
	for _, key := range []string{confHAType, confOldHAType} {
		if value, found := conf[key]; found {
			value = strings.TrimSpace(value)
			return value != "" && !strings.EqualFold(value, "none") && !strings.EqualFold(value, "standalone")
		}
	}
	return false
}

func isZeroFlinkDuration(s string) bool {
	s = strings.TrimSpace(s)
	end := 0
	for end < len(s) && s[end] >= '0' && s[end] <= '9' {
		end++
	}
	return end > 0 && strings.Trim(s[:end], "0") == ""
}
