/*
Copyright 2025.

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

package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	pipelinesv1alpha1 "github.com/PlainsightAI/openfilter-pipelines-controller/api/v1alpha1"
	"github.com/PlainsightAI/openfilter-pipelines-controller/internal/tracing"
)

// reconcileStreaming handles the streaming (Deployment-based) reconciliation
// path. `sourceBindings` is the resolved list of (filterName, source) pairs;
// for legacy single-source `Spec.SourceRef` PipelineInstances the list has
// one entry with FilterName="" (broadcast). For multi-source `Spec.Sources`
// PipelineInstances the list has one entry per binding and the controller
// targets the matching filter container by name.
func (r *PipelineInstanceReconciler) reconcileStreaming(ctx context.Context, pipelineInstance *pipelinesv1alpha1.PipelineInstance, pipeline *pipelinesv1alpha1.Pipeline, sourceBindings []ResolvedSourceBinding) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// Handle deletion (finalizer cleanup) before any status initialization
	finalizerName := FinalizerStreamingCleanup
	if !pipelineInstance.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(pipelineInstance, finalizerName) {
			// Delete the Deployment
			if err := r.deleteStreamingDeployment(ctx, pipelineInstance); err != nil {
				log.Error(err, "Failed to delete streaming deployment")
				return ctrl.Result{}, err
			}

			// Delete the Services (pipeline can be nil during deletion)
			if err := r.deleteFilterServices(ctx, pipelineInstance); err != nil {
				log.Error(err, "Failed to delete filter services")
				return ctrl.Result{}, err
			}

			// Remove finalizer
			controllerutil.RemoveFinalizer(pipelineInstance, finalizerName)
			if err := r.Update(ctx, pipelineInstance); err != nil {
				log.Error(err, "Failed to remove finalizer")
				return ctrl.Result{}, err
			}
			log.Info("Successfully removed finalizer and cleaned up resources")
		}
		return ctrl.Result{}, nil
	}

	// Past the deletion block — Pipeline is required for normal reconciliation.
	if pipeline == nil {
		return ctrl.Result{}, fmt.Errorf("pipeline is required for non-deletion reconciliation")
	}

	// Initialize streaming status if not already set
	if pipelineInstance.Status.Streaming == nil {
		pipelineInstance.Status.Streaming = &pipelinesv1alpha1.StreamingStatus{}
	}

	// Set start time if not already set. Stamp claim.acquired on the active
	// reconcile span the same way the batch claim phase does: true on the
	// cold-start pass that performs per-instance initialization (here, writing
	// StartTime), false on every steady-state pass thereafter. Reusing the
	// canonical attribute gives streaming reconciles equivalent trace coverage
	// to batch without inventing a streaming-only key.
	streamingClaimAcquired := pipelineInstance.Status.StartTime == nil
	tracing.Stamp(ctx, tracing.ClaimAcquired(streamingClaimAcquired))
	if streamingClaimAcquired {
		now := metav1.Now()
		pipelineInstance.Status.StartTime = &now
		if err := r.Status().Update(ctx, pipelineInstance); err != nil {
			log.Error(err, "Failed to set start time")
			return ctrl.Result{}, err
		}
	}

	// Add finalizer if not present (requeue to reconcile against the updated object)
	if !controllerutil.ContainsFinalizer(pipelineInstance, finalizerName) {
		controllerutil.AddFinalizer(pipelineInstance, finalizerName)
		if err := r.Update(ctx, pipelineInstance); err != nil {
			log.Error(err, "Failed to add finalizer")
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: requeueAfterConflict}, nil
	}

	// Step 1: Ensure Deployment exists
	if err := r.ensureStreamingDeployment(ctx, pipelineInstance, pipeline, sourceBindings); err != nil {
		log.Error(err, "Failed to ensure streaming deployment")
		r.setCondition(pipelineInstance, ConditionTypeDegraded, metav1.ConditionTrue, "DeploymentCreationFailed", err.Error())
		if err := r.Status().Update(ctx, pipelineInstance); err != nil {
			log.Error(err, "Failed to update status")
		}
		return ctrl.Result{}, err
	}

	// Step 1.5: Ensure Services exist for filters with exposed ports
	if err := r.ensureFilterServices(ctx, pipelineInstance, pipeline); err != nil {
		log.Error(err, "Failed to ensure filter services")
		r.setCondition(pipelineInstance, ConditionTypeDegraded, metav1.ConditionTrue, "ServiceCreationFailed", err.Error())
		if err := r.Status().Update(ctx, pipelineInstance); err != nil {
			log.Error(err, "Failed to update status")
		}
		return ctrl.Result{}, err
	}

	// Step 2: Update streaming status from Deployment
	if err := r.updateStreamingStatus(ctx, pipelineInstance); err != nil {
		log.Error(err, "Failed to update streaming status")
		// Don't fail reconciliation, just log and continue
	}

	// Step 3: Check for idle timeout. Multi-source pipelines anchor the
	// idle-timeout policy to ONE binding's source for V1 — the semantic of
	// "ANY source idle vs ALL sources idle" is not yet well-defined for
	// multi-camera. Operators who need per-source idle budgets can author
	// multiple PipelineInstances today. The anchor is the binding with the
	// lexicographically-smallest filterName (NOT slice position: sources is
	// a listType=map field, so element order is not semantically stable
	// across patches), making the applied policy deterministic.
	idleAnchor := idleAnchorBinding(sourceBindings)
	idleSource := idleAnchor.Source
	idleAnchorName := idleAnchor.FilterName
	if idleSource != nil && idleSource.Spec.RTSP != nil && idleSource.Spec.RTSP.IdleTimeout != nil {
		if shouldComplete, reason := r.checkIdleTimeout(pipelineInstance, idleSource); shouldComplete {
			log.Info("Streaming run idle timeout reached, marking as complete", "reason", reason, "anchorBinding", idleAnchorName)
			r.setCondition(pipelineInstance, ConditionTypeSucceeded, metav1.ConditionTrue, "IdleTimeout", reason)
			r.setCondition(pipelineInstance, ConditionTypeProgressing, metav1.ConditionFalse, "IdleTimeout", reason)

			now := metav1.Now()
			pipelineInstance.Status.CompletionTime = &now

			// Delete the Deployment
			if err := r.deleteStreamingDeployment(ctx, pipelineInstance); err != nil {
				log.Error(err, "Failed to delete deployment after idle timeout")
			}

			// Delete the Services
			if err := r.deleteFilterServices(ctx, pipelineInstance); err != nil {
				log.Error(err, "Failed to delete services after idle timeout")
			}

			if err := r.Status().Update(ctx, pipelineInstance); err != nil {
				log.Error(err, "Failed to update status after idle timeout")
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, nil
		}
	}

	// Step 4: Update conditions based on deployment + pod health.
	//
	// A crashed pipeline pod must surface as Degraded rather than a perpetual
	// "Running"/"Starting": a misconfigured filter that CrashLoopBackOffs, an
	// image-pull failure, or a container that crashed while the pod phase stays
	// Running (one container dead, another alive) would otherwise be reported as
	// healthy (PLAT-1254). The pod-health check takes precedence over the
	// ready-replica count.
	if msg, failed := r.streamingPodFailure(ctx, pipelineInstance); failed {
		r.setCondition(pipelineInstance, ConditionTypeDegraded, metav1.ConditionTrue, ReasonPipelinePodFailed, msg)
		r.setCondition(pipelineInstance, ConditionTypeProgressing, metav1.ConditionFalse, ReasonPipelinePodFailed, msg)
	} else {
		// Healthy pods — clear a stale pod-failure Degraded left by a prior crash
		// that has since recovered (only ours; never another dimension's).
		if cond := meta.FindStatusCondition(pipelineInstance.Status.Conditions, ConditionTypeDegraded); cond != nil && cond.Reason == ReasonPipelinePodFailed {
			meta.RemoveStatusCondition(&pipelineInstance.Status.Conditions, ConditionTypeDegraded)
		}
		if pipelineInstance.Status.Streaming.ReadyReplicas > 0 {
			r.setCondition(pipelineInstance, ConditionTypeProgressing, metav1.ConditionTrue, "Running", "Stream is processing")
			// Note: We don't set Available=True for streaming runs as they run indefinitely
		} else {
			r.setCondition(pipelineInstance, ConditionTypeProgressing, metav1.ConditionTrue, ReasonStarting, "Waiting for stream to become ready")
		}
	}

	if err := r.Status().Update(ctx, pipelineInstance); err != nil {
		log.Error(err, "Failed to update status")
		return ctrl.Result{}, err
	}

	// Requeue for periodic status updates
	return ctrl.Result{RequeueAfter: StatusUpdateInterval}, nil
}

// ensureStreamingDeployment creates or updates the Deployment for streaming
// mode. `sourceBindings` carries the per-filter source bindings; for legacy
// single-source CRs there is one entry with FilterName="" (broadcast).
func (r *PipelineInstanceReconciler) ensureStreamingDeployment(ctx context.Context, pipelineInstance *pipelinesv1alpha1.PipelineInstance, pipeline *pipelinesv1alpha1.Pipeline, sourceBindings []ResolvedSourceBinding) error {
	log := logf.FromContext(ctx)

	// Lazy-init Status.Streaming so callers (and tests) don't have to
	// pre-seed it. The status sub-resource on a freshly created CR is
	// zero-valued, and we write Status.Streaming.DeploymentName below
	// after Create — without this guard, an envtest reconcile that
	// drives a brand-new CR straight into ensureStreamingDeployment
	// nil-derefs at the assignment site (caught in #45 envtest run).
	if pipelineInstance.Status.Streaming == nil {
		pipelineInstance.Status.Streaming = &pipelinesv1alpha1.StreamingStatus{}
	}

	deploymentName := pipelineInstance.Name + "-deploy"
	deployment := &appsv1.Deployment{}
	err := r.Get(ctx, types.NamespacedName{Name: deploymentName, Namespace: pipelineInstance.Namespace}, deployment)

	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to get deployment: %w", err)
	}

	// Build phase (PLAT-1028): pure CPU work — render the desired
	// Deployment from the Pipeline + PipelineInstance + PipelineSource,
	// and on the create path stamp the owner reference. Mirrors the
	// batch path (buildJob) so a SetControllerReference failure flows
	// into the build span rather than escaping the trace.
	buildCtx, endBuild := tracing.StartSpan(ctx, spanBuild)
	desiredDeployment := r.buildStreamingDeployment(buildCtx, pipelineInstance, pipeline, sourceBindings, deploymentName)
	desiredContainers := desiredDeployment.Spec.Template.Spec.Containers
	desiredReplicas := int32(0)
	if desiredDeployment.Spec.Replicas != nil {
		desiredReplicas = *desiredDeployment.Spec.Replicas
	}
	tracing.Stamp(buildCtx,
		tracing.BuildContainerCount(len(desiredContainers)),
		tracing.BuildGPU(requiresGPU(desiredContainers)),
		tracing.BuildReplicas(desiredReplicas),
	)

	if apierrors.IsNotFound(err) {
		// Create the Deployment. SetControllerReference stamps owner
		// metadata onto the rendered spec — pure CPU, no apiserver
		// round-trip — so it belongs in the build phase. The update
		// path below does not restamp the owner ref (it already exists
		// on the live Deployment) and so closes the build span before
		// patching.
		if err := controllerutil.SetControllerReference(pipelineInstance, desiredDeployment, r.Scheme); err != nil {
			endPhase(buildCtx, endBuild, err)
			return fmt.Errorf("failed to set controller reference: %w", err)
		}
		endPhase(buildCtx, endBuild, nil)

		log.Info("Creating streaming deployment", "deployment", deploymentName)
		// Apply phase (PLAT-1028): kube-apiserver round-trip for the
		// initial Create. Sibling of the build span above. The update
		// path below has its own apply span so both lifecycles get
		// equivalent attribution in the trace.
		applyCtx, endApply := tracing.StartSpan(ctx, spanApply)
		createErr := r.Create(applyCtx, desiredDeployment)
		if createErr == nil {
			tracing.Stamp(applyCtx, tracing.ApplyResultAttr(tracing.ApplyResultCreated))
		}
		endPhase(applyCtx, endApply, createErr)
		if createErr != nil {
			return fmt.Errorf("failed to create deployment: %w", createErr)
		}
		pipelineInstance.Status.Streaming.DeploymentName = deploymentName
		return nil
	}

	// Update path: owner ref already exists on the live Deployment, so
	// nothing more belongs in the build phase. Close it before the patch.
	endPhase(buildCtx, endBuild, nil)

	// Update existing Deployment using Patch to avoid conflicts.
	// We deliberately patch ObjectMeta.Labels + Spec only — never .Status,
	// which is owned by the Deployment controller and would race with
	// status updates if reassigned here. Patching .Labels is necessary so
	// pre-existing Deployments converge their `plainsight.ai/*` labels
	// when the CR's whitelisted labels change (Loki log-correlation by
	// Deployment label depends on this — pod-template labels ride inside
	// .Spec.Template and were already covered, but the Deployment
	// resource itself was previously left with stale labels until the
	// next recreate).
	//
	// Scope note: the Service update path in ensureFilterServices follows
	// the same "reassign Labels + Spec, then Patch" shape, but Services
	// are intentionally out of scope for PLAT-707 CR-label propagation —
	// their label set is hardcoded to {app, pipelineinstance, filter}
	// in ensureFilterServices and never goes through mergeLabelsFromCR.
	// Only the assignment-then-Patch ordering is shared.
	patchBase := client.MergeFrom(deployment.DeepCopy())
	deployment.Labels = desiredDeployment.Labels
	deployment.Spec = desiredDeployment.Spec
	// Apply phase (PLAT-1028): the update-path counterpart to the
	// create-path apply span above. Same span name and parent so the
	// trace shape is identical regardless of whether the Deployment
	// was new or pre-existing. Stamp `updated` on success — we don't
	// distinguish a no-op patch from a real mutation here because
	// MergeFrom-based patches always round-trip, and the kube-apiserver
	// returns 200 either way.
	applyCtx, endApply := tracing.StartSpan(ctx, spanApply)
	patchErr := r.Patch(applyCtx, deployment, patchBase)
	if patchErr == nil {
		tracing.Stamp(applyCtx, tracing.ApplyResultAttr(tracing.ApplyResultUpdated))
	}
	endPhase(applyCtx, endApply, patchErr)
	if patchErr != nil {
		return fmt.Errorf("failed to update deployment: %w", patchErr)
	}
	pipelineInstance.Status.Streaming.DeploymentName = deploymentName

	return nil
}

// buildStreamingDeployment constructs a Deployment for streaming mode.
//
// `sourceBindings` carries the per-filter source bindings (PLAT-1071). For
// each filter container we look up the matching binding by name and inject
// the source-derived env vars (RTSP_URL plus, when credentials are present,
// _RTSP_USERNAME / _RTSP_PASSWORD) into only that container. Legacy CRs that
// use the singular `Spec.SourceRef` convenience form resolve to one binding with
// FilterName="" which broadcasts the env vars to every filter container —
// preserving today's behavior.
func (r *PipelineInstanceReconciler) buildStreamingDeployment(ctx context.Context, pipelineInstance *pipelinesv1alpha1.PipelineInstance, pipeline *pipelinesv1alpha1.Pipeline, sourceBindings []ResolvedSourceBinding, deploymentName string) *appsv1.Deployment {
	log := logf.FromContext(ctx)
	log.V(1).Info("Building streaming deployment", "deployment", deploymentName, "filters", len(pipeline.Spec.Filters), "bindings", len(sourceBindings))

	replicas := int32(1)
	maxUnavailable := intstr.FromInt32(0)
	maxSurge := intstr.FromInt32(1)

	// Split bindings into per-filter (FilterName!="") and broadcast (FilterName=="").
	// The per-filter map gives O(1) lookup inside the container loop; the
	// broadcast slice is applied to every container after the per-filter env.
	bindingsByFilter := make(map[string]*pipelinesv1alpha1.PipelineSource, len(sourceBindings))
	broadcastSources := make([]*pipelinesv1alpha1.PipelineSource, 0, 1)
	for i := range sourceBindings {
		if sourceBindings[i].FilterName == "" {
			broadcastSources = append(broadcastSources, sourceBindings[i].Source)
		} else {
			bindingsByFilter[sourceBindings[i].FilterName] = sourceBindings[i].Source
		}
	}

	// Filters that expose a Service get a readiness probe on the port they
	// serve, so the Service's EndpointSlice only ever carries pods that are
	// actually listening.
	//
	// Without one a container counts as Ready the moment it is Running, which
	// is before the filter has bound its port. The Service picks the pod up
	// straight away and whatever is in front of it -- an Ingress, a Gateway,
	// another filter -- gets connection-refused until the bind completes. The
	// faster the routing layer attaches, the more likely a client lands inside
	// that window.
	//
	// TCP rather than HTTP: a filter is arbitrary user code and need not serve
	// a readiness path at all. Some serve a stream on every path, so an HTTP
	// probe against them answers 200 whatever it asks for and reports ready
	// without meaning it. A completed TCP handshake is the most the controller
	// can check without knowing what the filter speaks.
	//
	// Readiness only, no liveness: a filter that stops accepting connections
	// should leave the endpoints, not be restarted out from under a running
	// pipeline.
	probePorts := make(map[string]int32, len(pipeline.Spec.Services))
	for _, svc := range pipeline.Spec.Services {
		// A TCP probe against a UDP port can never succeed, and the pod would
		// stay NotReady for good. Kubernetes has no UDP equivalent, so a
		// UDP-only service simply goes unprobed -- same behaviour as before
		// this existed.
		if svc.Protocol == corev1.ProtocolUDP {
			continue
		}
		// targetPort is the CONTAINER port and port is the Service's. They are
		// equal unless targetPort is set, and probing the Service port when
		// they differ would dial a port nothing listens on.
		port := svc.Port
		if svc.TargetPort != nil {
			port = *svc.TargetPort
		}
		// A filter may declare several services. A probe can only name one
		// port, and any one of them being up answers the question.
		if _, seen := probePorts[svc.Name]; !seen {
			probePorts[svc.Name] = port
		}
	}

	// Build filter containers
	containers := make([]corev1.Container, 0, len(pipeline.Spec.Filters))
	for _, filter := range pipeline.Spec.Filters {
		container := corev1.Container{
			Name:            filter.Name,
			Image:           filter.Image,
			ImagePullPolicy: filter.ImagePullPolicy,
			// Surface the filter's real error in the pod termination message so a
			// crashed streaming container is diagnosable from status (PLAT-1254).
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		}

		if len(filter.Command) > 0 {
			container.Command = filter.Command
		}
		if len(filter.Args) > 0 {
			container.Args = filter.Args
		}

		// Resolve the source(s) feeding THIS container. Order is:
		//   1. The per-filter binding whose `filterName` matches this
		//      container's name (multi-source path). At most one because
		//      `Sources` is listType=map keyed on filterName.
		//   2. Any broadcast bindings (legacy `Spec.SourceRef` path, exactly
		//      one entry). These are injected into every container.
		// In the multi-source path, containers without a matching binding
		// receive NO source env vars — they're downstream filters whose
		// `sources: tcp://localhost:...` config wires them to siblings.
		var perContainerSources []*pipelinesv1alpha1.PipelineSource
		if src, ok := bindingsByFilter[filter.Name]; ok {
			perContainerSources = append(perContainerSources, src)
		}
		perContainerSources = append(perContainerSources, broadcastSources...)

		// Inject RTSP environment variables first so they can be referenced
		// in filter config (filter authors write `sources: "$(RTSP_URL)"`).
		// If multiple sources end up applied to one container — only happens
		// when a singular SourceRef coexists with a Sources entry that targets
		// this container, which validation rejects — the last write wins.
		var envVars []corev1.EnvVar
		for _, src := range perContainerSources {
			if src == nil || src.Spec.RTSP == nil {
				continue
			}
			// If credentials are provided, inject internal env vars for username/password
			// and build URL with embedded credentials
			if src.Spec.RTSP.CredentialsSecret != nil {
				secretName := src.Spec.RTSP.CredentialsSecret.Name
				envVars = append(envVars,
					corev1.EnvVar{
						Name: "_RTSP_USERNAME",
						ValueFrom: &corev1.EnvVarSource{
							SecretKeyRef: &corev1.SecretKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
								Key:                  "username",
							},
						},
					},
					corev1.EnvVar{
						Name: "_RTSP_PASSWORD",
						ValueFrom: &corev1.EnvVarSource{
							SecretKeyRef: &corev1.SecretKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
								Key:                  "password",
							},
						},
					},
				)
				rtspURL := buildRTSPURLWithCredentials(src.Spec.RTSP)
				envVars = append(envVars, corev1.EnvVar{
					Name:  "RTSP_URL",
					Value: rtspURL,
				})
			} else {
				rtspURL := buildRTSPURL(src.Spec.RTSP)
				envVars = append(envVars, corev1.EnvVar{
					Name:  "RTSP_URL",
					Value: rtspURL,
				})
			}
		}

		// Add filter config as env vars with FILTER_ prefix
		// These are added after RTSP_URL so they can reference it using $(RTSP_URL)
		for _, cfg := range filter.Config {
			envVars = append(envVars, corev1.EnvVar{
				Name:  "FILTER_" + strings.ToUpper(cfg.Name),
				Value: cfg.Value,
			})
		}

		// Inject GPU env vars before user env vars so users can override if needed.
		// Skipped when the respective path field is empty (e.g. on EKS).
		if filter.Resources != nil && containerResourcesRequireGPU(*filter.Resources) {
			if r.GPULibraryPath != "" {
				envVars = append(envVars,
					corev1.EnvVar{Name: ldLibraryPathEnvName, Value: r.GPULibraryPath},
				)
			}
			if r.GPUBinPath != "" {
				envVars = append(envVars,
					corev1.EnvVar{Name: appendPathEnvName, Value: r.GPUBinPath},
				)
			}
		}

		// Inject distributed-tracing context and OTel exporter config. See
		// (*PipelineInstanceReconciler).tracingEnvVars for cross-repo invariants
		// (annotation keys, env var names, why PIPELINE_ID is intentionally
		// not set here).
		envVars = append(envVars, r.tracingEnvVars(pipelineInstance)...)

		// User-supplied filter.Env appears AFTER controller-injected env so
		// that kubelet's effective-env construction (last entry with a given
		// Name wins on the running container) reflects the user's choice for
		// any duplicated names.
		envVars = append(envVars, filter.Env...)

		container.Env = envVars

		if filter.Resources != nil {
			container.Resources = *filter.Resources
		}

		if port, ok := probePorts[filter.Name]; ok {
			container.ReadinessProbe = &corev1.Probe{
				ProbeHandler: corev1.ProbeHandler{
					TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(port)},
				},
				// No initial delay: a filter that binds fast should be routable
				// fast, which is the whole point. Polling every 2s keeps the
				// pickup tight, and the cost is a TCP connect against a local
				// port. A slow filter (model load) simply stays out of the
				// endpoints until it binds, which is the intended behaviour.
				PeriodSeconds:    2,
				TimeoutSeconds:   1,
				FailureThreshold: 3,
			}
		}

		containers = append(containers, container)
	}

	// Reshape GPU-requesting containers so that exactly one container holds the
	// nvidia.com/gpu limit (the lead) and every GPU-requesting container can
	// see the allocated device(s) via NVIDIA_VISIBLE_DEVICES=all. CPU-only
	// containers are left alone. See applyGPUContainerSharing for the rationale.
	pipelineRequiresGPU := requiresGPU(containers)
	if pipelineRequiresGPU {
		applyGPUContainerSharing(containers, instanceGPUCount(pipelineInstance.Spec), r.GPUSharingStrategy)
	}

	// Build the effective nodeSelector: controller-wide GPU labels (only when
	// the pipeline requires GPU) merged with the per-instance NodeSelector,
	// with instance values winning on conflict. The returned map is always a
	// fresh allocation, preserving the previous defensive-copy behavior.
	nodeSelector := mergeNodeSelector(r.GPUNodeSelectorLabels, pipelineInstance.Spec.NodeSelector, pipelineRequiresGPU)
	if pipelineRequiresGPU {
		// device-plugin sharing mode: pack this pod's GPU containers onto one
		// physical GPU via the GKE GPU-sharing nodeSelector (no-op on-prem).
		nodeSelector = addGPUSharingNodeSelector(nodeSelector, r.GPUSharingStrategy, gpuContainerCount(containers))
	}

	// Base labels used for deployment/pod selector (MUST stay stable — selector is immutable)
	streamSelectorLabels := map[string]string{
		LabelKeyApp:              LabelValueAppStream,
		LabelKeyPipelineInstance: pipelineInstance.Name,
	}

	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      deploymentName,
			Namespace: pipelineInstance.Namespace,
			// Fresh map per call site to avoid shared-map mutation bugs
			Labels: mergeLabelsFromCR(streamSelectorLabels, pipelineInstance),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Strategy: appsv1.DeploymentStrategy{
				Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{
					MaxUnavailable: &maxUnavailable,
					MaxSurge:       &maxSurge,
				},
			},
			Selector: &metav1.LabelSelector{
				MatchLabels: streamSelectorLabels,
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: mergeLabelsFromCR(streamSelectorLabels, pipelineInstance),
				},
				Spec: corev1.PodSpec{
					// No dedicated ServiceAccount required for streaming mode; default SA is sufficient
					RestartPolicy:    corev1.RestartPolicyAlways,
					NodeSelector:     nodeSelector,
					RuntimeClassName: gpuRuntimeClassName(r.GPURuntimeClassName, pipelineRequiresGPU),
					ImagePullSecrets: pipeline.Spec.ImagePullSecrets,
					Containers:       containers,
				},
			},
		},
	}

	// Append per-instance Tolerations and pass Affinity through verbatim.
	// Tolerations append (never replace) so any controller-injected toleration
	// stays in place; Affinity has no controller-side baseline today.
	applyInstanceScheduling(&deployment.Spec.Template.Spec, pipelineInstance.Spec)

	// Mount filter image volumes (PLAT-1095); no-op when no filter declares any.
	applyImageVolumes(&deployment.Spec.Template.Spec, pipeline.Spec.Filters)

	return deployment
}

// updateStreamingStatus updates the streaming status from the Deployment and Pods
func (r *PipelineInstanceReconciler) updateStreamingStatus(ctx context.Context, pipelineInstance *pipelinesv1alpha1.PipelineInstance) error {
	if pipelineInstance.Status.Streaming == nil || pipelineInstance.Status.Streaming.DeploymentName == "" {
		return nil
	}

	deployment := &appsv1.Deployment{}
	err := r.Get(ctx, types.NamespacedName{Name: pipelineInstance.Status.Streaming.DeploymentName, Namespace: pipelineInstance.Namespace}, deployment)
	if err != nil {
		return fmt.Errorf("failed to get deployment: %w", err)
	}

	// Update replica counts
	pipelineInstance.Status.Streaming.ReadyReplicas = deployment.Status.ReadyReplicas
	pipelineInstance.Status.Streaming.UpdatedReplicas = deployment.Status.UpdatedReplicas
	pipelineInstance.Status.Streaming.AvailableReplicas = deployment.Status.AvailableReplicas

	// Track if deployment just became ready
	if deployment.Status.ReadyReplicas > 0 && pipelineInstance.Status.Streaming.LastReadyTime == nil {
		now := metav1.Now()
		pipelineInstance.Status.Streaming.LastReadyTime = &now
	}

	// Count container restarts from pods
	podList := &corev1.PodList{}
	if err := r.List(ctx, podList, client.InNamespace(pipelineInstance.Namespace), client.MatchingLabels{LabelKeyPipelineInstance: pipelineInstance.Name}); err != nil {
		return fmt.Errorf("failed to list pods: %w", err)
	}

	totalRestarts := int32(0)
	for _, pod := range podList.Items {
		for _, containerStatus := range pod.Status.ContainerStatuses {
			totalRestarts += containerStatus.RestartCount
		}
	}
	pipelineInstance.Status.Streaming.ContainerRestarts = totalRestarts

	return nil
}

// streamingPodFailure inspects the streaming pods and returns an operator-facing
// Degraded message when any pod has a container that cannot start (ImagePullBackOff,
// CrashLoopBackOff, config error) or has crashed while the pod stays Running. It
// reuses the batch path's detectPodStartFailure/detectContainerCrash so both paths
// classify failures identically, then enriches with the container's real error tail
// (surfaced via TerminationMessageFallbackToLogsOnError) and bounds the whole string
// under the condition.message CRD cap. Returns ("", false) when every pod is healthy.
// PLAT-1254.
func (r *PipelineInstanceReconciler) streamingPodFailure(ctx context.Context, pipelineInstance *pipelinesv1alpha1.PipelineInstance) (string, bool) {
	podList := &corev1.PodList{}
	if err := r.List(ctx, podList, client.InNamespace(pipelineInstance.Namespace), client.MatchingLabels{LabelKeyPipelineInstance: pipelineInstance.Name}); err != nil {
		return "", false
	}
	for i := range podList.Items {
		pod := &podList.Items[i]
		reason, ok := detectPodStartFailure(pod)
		if !ok {
			reason, ok = detectContainerCrash(pod)
		}
		if !ok {
			continue
		}
		msg := reason
		if detail := crashDetail(pod); detail != "" {
			msg = fmt.Sprintf("%s [%s]", reason, detail)
		}
		return boundConditionMessage(msg), true
	}
	return "", false
}

// crashDetail pulls the real error tail from the first container that terminated
// with an error (current or last state), collapsed to one line and length-capped.
// Init containers are checked first so a claimer/init failure wins over a
// downstream filter's noise.
func crashDetail(pod *corev1.Pod) string {
	scan := func(statuses []corev1.ContainerStatus) string {
		for _, cs := range statuses {
			term := cs.State.Terminated
			if term == nil {
				term = cs.LastTerminationState.Terminated
			}
			if term == nil || term.ExitCode == 0 {
				continue
			}
			if d := oneLine(term.Message, maxContainerDetailLen); d != "" {
				return fmt.Sprintf("%s: %s", cs.Name, d)
			}
		}
		return ""
	}
	if d := scan(pod.Status.InitContainerStatuses); d != "" {
		return d
	}
	return scan(pod.Status.ContainerStatuses)
}

// checkIdleTimeout checks if the streaming run should complete due to idle timeout
func (r *PipelineInstanceReconciler) checkIdleTimeout(pipelineInstance *pipelinesv1alpha1.PipelineInstance, pipelineSource *pipelinesv1alpha1.PipelineSource) (bool, string) {
	if pipelineSource == nil || pipelineSource.Spec.RTSP == nil || pipelineSource.Spec.RTSP.IdleTimeout == nil {
		return false, ""
	}

	// Ensure streaming status exists
	if pipelineInstance.Status.Streaming == nil {
		return false, ""
	}

	idleTimeout := pipelineSource.Spec.RTSP.IdleTimeout.Duration

	// Check if all replicas are unready
	if pipelineInstance.Status.Streaming.ReadyReplicas > 0 {
		// Stream is ready, reset idle tracking
		return false, ""
	}

	// If LastReadyTime is set, check how long it's been unready
	if pipelineInstance.Status.Streaming.LastReadyTime != nil {
		unreadyDuration := time.Since(pipelineInstance.Status.Streaming.LastReadyTime.Time)
		if unreadyDuration >= idleTimeout {
			return true, fmt.Sprintf("Stream has been unready for %v (idle timeout: %v)", unreadyDuration, idleTimeout)
		}
	} else if pipelineInstance.Status.StartTime != nil {
		// Never became ready, check time since start
		unreadyDuration := time.Since(pipelineInstance.Status.StartTime.Time)
		if unreadyDuration >= idleTimeout {
			return true, fmt.Sprintf("Stream never became ready after %v (idle timeout: %v)", unreadyDuration, idleTimeout)
		}
	}

	return false, ""
}

// deleteStreamingDeployment deletes the Deployment for a streaming PipelineInstance
func (r *PipelineInstanceReconciler) deleteStreamingDeployment(ctx context.Context, pipelineInstance *pipelinesv1alpha1.PipelineInstance) error {
	if pipelineInstance.Status.Streaming == nil || pipelineInstance.Status.Streaming.DeploymentName == "" {
		return nil
	}

	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      pipelineInstance.Status.Streaming.DeploymentName,
			Namespace: pipelineInstance.Namespace,
		},
	}

	err := r.Delete(ctx, deployment)
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to delete deployment: %w", err)
	}

	return nil
}

// normalizeRTSPComponents extracts and normalizes host, port, and path from an RTSPSource.
// Defaults port to 554 if unset and ensures path starts with "/" if non-empty.
func normalizeRTSPComponents(rtspSource *pipelinesv1alpha1.RTSPSource) (host string, port int32, path string) {
	host = rtspSource.Host

	port = rtspSource.Port
	if port == 0 {
		port = 554
	}

	path = rtspSource.Path
	if path != "" && !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	return host, port, path
}

// buildRTSPURL constructs an RTSP URL from RTSPSource components without credentials
// Format: rtsp://host:port/path
func buildRTSPURL(rtspSource *pipelinesv1alpha1.RTSPSource) string {
	host, port, path := normalizeRTSPComponents(rtspSource)
	return fmt.Sprintf("rtsp://%s:%d%s", host, port, path)
}

// buildRTSPURLWithCredentials constructs an RTSP URL with embedded credentials
// Format: rtsp://$(_RTSP_USERNAME):$(_RTSP_PASSWORD)@host:port/path
// The credential env vars will be substituted at runtime by Kubernetes.
// K8s only expands $(VAR) syntax, not $VAR or ${VAR}.
func buildRTSPURLWithCredentials(rtspSource *pipelinesv1alpha1.RTSPSource) string {
	host, port, path := normalizeRTSPComponents(rtspSource)
	return fmt.Sprintf("rtsp://$(_RTSP_USERNAME):$(_RTSP_PASSWORD)@%s:%d%s", host, port, path)
}

// ensureFilterServices creates or updates Kubernetes Services for filters with exposed ports
func (r *PipelineInstanceReconciler) ensureFilterServices(ctx context.Context, pipelineInstance *pipelinesv1alpha1.PipelineInstance, pipeline *pipelinesv1alpha1.Pipeline) error {
	log := logf.FromContext(ctx)

	if len(pipeline.Spec.Services) == 0 {
		return nil
	}

	// Group services by filter name to assign indices
	servicesByFilter := make(map[string][]pipelinesv1alpha1.ServicePort)
	for _, svc := range pipeline.Spec.Services {
		servicesByFilter[svc.Name] = append(servicesByFilter[svc.Name], svc)
	}

	// Create or update each service
	for filterName, services := range servicesByFilter {
		for idx, svcPort := range services {
			serviceName := fmt.Sprintf("%s-%s-%d", pipelineInstance.Name, filterName, idx)

			service := &corev1.Service{}
			err := r.Get(ctx, types.NamespacedName{Name: serviceName, Namespace: pipelineInstance.Namespace}, service)

			targetPort := svcPort.Port
			if svcPort.TargetPort != nil {
				targetPort = *svcPort.TargetPort
			}

			protocol := corev1.ProtocolTCP
			if svcPort.Protocol != "" {
				protocol = svcPort.Protocol
			}

			desiredService := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name:      serviceName,
					Namespace: pipelineInstance.Namespace,
					Labels: map[string]string{
						LabelKeyApp:              LabelValueAppStream,
						LabelKeyPipelineInstance: pipelineInstance.Name,
						"filter":                 filterName,
					},
				},
				Spec: corev1.ServiceSpec{
					Selector: map[string]string{
						LabelKeyApp:              LabelValueAppStream,
						LabelKeyPipelineInstance: pipelineInstance.Name,
					},
					Ports: []corev1.ServicePort{
						{
							Name:       filterName,
							Port:       svcPort.Port,
							TargetPort: intstr.FromInt32(targetPort),
							Protocol:   protocol,
						},
					},
					Type: corev1.ServiceTypeClusterIP,
				},
			}

			if svcPort.AppProtocol == pipelinesv1alpha1.AppProtocolOpenFilter {
				desiredService.Spec.Ports = append(desiredService.Spec.Ports, corev1.ServicePort{
					Name:       filterName + "-reply",
					Port:       svcPort.Port + 1,
					TargetPort: intstr.FromInt32(targetPort + 1),
					Protocol:   protocol,
				})
			}

			if apierrors.IsNotFound(err) {
				// Create the Service
				log.Info("Creating filter service", "service", serviceName, "filter", filterName, "port", svcPort.Port)
				if err := controllerutil.SetControllerReference(pipelineInstance, desiredService, r.Scheme); err != nil {
					return fmt.Errorf("failed to set controller reference on service %s: %w", serviceName, err)
				}
				if err := r.Create(ctx, desiredService); err != nil {
					return fmt.Errorf("failed to create service %s: %w", serviceName, err)
				}
			} else if err != nil {
				return fmt.Errorf("failed to get service %s: %w", serviceName, err)
			} else {
				// Update existing Service using Patch to avoid conflicts
				patchBase := client.MergeFrom(service.DeepCopy())
				service.Spec = desiredService.Spec
				service.Labels = desiredService.Labels
				if err := r.Patch(ctx, service, patchBase); err != nil {
					return fmt.Errorf("failed to update service %s: %w", serviceName, err)
				}
			}
		}
	}

	return nil
}

// deleteFilterServices deletes all Services created for this PipelineInstance's filters
// Uses label selectors to find services, so it works even if the Pipeline is deleted
func (r *PipelineInstanceReconciler) deleteFilterServices(ctx context.Context, pipelineInstance *pipelinesv1alpha1.PipelineInstance) error {
	log := logf.FromContext(ctx)

	// List all services with the pipelineinstance label
	serviceList := &corev1.ServiceList{}
	if err := r.List(ctx, serviceList,
		client.InNamespace(pipelineInstance.Namespace),
		client.MatchingLabels{LabelKeyPipelineInstance: pipelineInstance.Name}); err != nil {
		return fmt.Errorf("failed to list services: %w", err)
	}

	// Delete each service found
	for _, service := range serviceList.Items {
		log.Info("Deleting filter service", "service", service.Name)
		if err := r.Delete(ctx, &service); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to delete service %s: %w", service.Name, err)
		}
	}

	return nil
}

// idleAnchorBinding picks the binding whose source anchors the V1
// idle-timeout policy: the lexicographically-smallest FilterName. NOT slice
// position — `spec.sources` is a listType=map field, so element order is
// not semantically stable across patches; sorting makes the applied policy
// deterministic. The legacy broadcast sentinel (single binding,
// FilterName=="") trivially anchors itself.
func idleAnchorBinding(bindings []ResolvedSourceBinding) ResolvedSourceBinding {
	anchor := bindings[0]
	for _, b := range bindings[1:] {
		if b.FilterName < anchor.FilterName {
			anchor = b
		}
	}
	return anchor
}
