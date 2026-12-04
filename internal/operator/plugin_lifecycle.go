/*
Copyright 2025 YANDEX LLC.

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

package operator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	cnpgv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	"github.com/cloudnative-pg/cnpg-i-machinery/pkg/pluginhelper/decoder"
	"github.com/cloudnative-pg/cnpg-i-machinery/pkg/pluginhelper/object"
	"github.com/cloudnative-pg/cnpg-i/pkg/lifecycle"
	"github.com/go-logr/logr"
	"github.com/wal-g/cnpg-plugin-wal-g/api/v1beta1"
	"github.com/wal-g/cnpg-plugin-wal-g/internal/common"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// LifecycleImplementation is the implementation of the lifecycle handler
type LifecycleImplementation struct {
	lifecycle.UnimplementedOperatorLifecycleServer
	Client client.Client
}

// GetCapabilities exposes the lifecycle capabilities
func (impl LifecycleImplementation) GetCapabilities(
	_ context.Context,
	_ *lifecycle.OperatorLifecycleCapabilitiesRequest,
) (*lifecycle.OperatorLifecycleCapabilitiesResponse, error) {
	return &lifecycle.OperatorLifecycleCapabilitiesResponse{
		LifecycleCapabilities: []*lifecycle.OperatorLifecycleCapabilities{
			{
				Group: "",
				Kind:  "Pod",
				OperationTypes: []*lifecycle.OperatorOperationType{
					{
						Type: lifecycle.OperatorOperationType_TYPE_CREATE,
					},
					{
						Type: lifecycle.OperatorOperationType_TYPE_PATCH,
					},
					{
						Type: lifecycle.OperatorOperationType_TYPE_EVALUATE,
					},
				},
			},
			{
				Group: batchv1.GroupName,
				Kind:  "Job",
				OperationTypes: []*lifecycle.OperatorOperationType{
					{
						Type: lifecycle.OperatorOperationType_TYPE_CREATE,
					},
				},
			},
		},
	}, nil
}

// LifecycleHook is called on Kubernetes Pods / Jobs creation by CNPG
func (impl LifecycleImplementation) LifecycleHook(
	ctx context.Context,
	request *lifecycle.OperatorLifecycleRequest,
) (*lifecycle.OperatorLifecycleResponse, error) {
	operation := request.GetOperationType().GetType().Enum()
	if operation == nil {
		return nil, errors.New("no operation set")
	}

	kind, err := object.GetKind(request.GetObjectDefinition())
	if err != nil {
		return nil, err
	}

	var cluster cnpgv1.Cluster
	if err := decoder.DecodeObjectLenient(
		request.GetClusterDefinition(),
		&cluster,
	); err != nil {
		return nil, err
	}

	logger := logr.FromContextOrDiscard(ctx).WithName("lifecycleHook").
		WithValues("clusterName", cluster.Name, "clusterNamespace", cluster.Namespace, "entity", kind)
	logger.V(1).Info("Lifecycle hook reconciliation start")
	childCtx := logr.NewContext(ctx, logger)

	switch kind {
	case "Pod":
		return impl.reconcilePod(childCtx, &cluster, request)
	case "Job":
		return impl.reconcileJob(childCtx, &cluster, request)
	default:
		return nil, fmt.Errorf("unsupported kind: %s", kind)
	}
}

// reconcilePod changes Kubernetes Pod resource if needed and returns patch with changes
func (impl LifecycleImplementation) reconcilePod(
	ctx context.Context,
	cluster *cnpgv1.Cluster,
	request *lifecycle.OperatorLifecycleRequest,
) (*lifecycle.OperatorLifecycleResponse, error) {
	pod, err := decoder.DecodePodJSON(request.GetObjectDefinition())
	if err != nil {
		return nil, err
	}
	logger := logr.FromContextOrDiscard(ctx).WithValues("podName", pod.Name, "podNamespace", pod.Namespace)
	logger.V(1).Info("Reconciling pod")

	allowedChangeTypesToApplyPatch := []lifecycle.OperatorOperationType_Type{
		lifecycle.OperatorOperationType_TYPE_CREATE,
		lifecycle.OperatorOperationType_TYPE_EVALUATE,
	}

	// Perform spec changes only on "allowed" change requests
	if !slices.Contains(allowedChangeTypesToApplyPatch, request.OperationType.Type) {
		logger.V(1).Info("Nothing to do, because operation is not in allowed change types to be patched", "operation", request.OperationType.Type)
		return &lifecycle.OperatorLifecycleResponse{}, nil
	}

	mutatedPod := pod.DeepCopy()

	backupConfig, err := v1beta1.GetBackupConfigForCluster(ctx, impl.Client, cluster)
	if err != nil {
		return nil, fmt.Errorf("while getting backup configuration for cluster: %w", err)
	}
	if backupConfig == nil {
		logger.V(1).Info("No need to mutate instance with no backup & archiving configuration")
		return &lifecycle.OperatorLifecycleResponse{}, nil
	}

	sidecarImage, err := resolveSidecarImage(ctx, impl.Client, cluster, pod.Name,
		request.OperationType.Type == lifecycle.OperatorOperationType_TYPE_EVALUATE)
	if err != nil {
		return nil, err
	}

	if err := reconcilePodSpecWithPluginSidecar(
		cluster,
		backupConfig,
		&mutatedPod.Spec,
		"postgres",
		sidecarImage,
		make([]corev1.EnvVar, 0),
	); err != nil {
		return nil, fmt.Errorf("while reconciling pod spec for pod: %w", err)
	}

	patch, err := object.CreatePatch(mutatedPod, pod)
	if err != nil {
		return nil, err
	}

	logger.V(1).Info("Generated patch for pod", "content", string(patch))
	return &lifecycle.OperatorLifecycleResponse{
		JsonPatch: patch,
	}, nil
}

func (impl LifecycleImplementation) reconcileJob(
	ctx context.Context,
	cluster *cnpgv1.Cluster,
	request *lifecycle.OperatorLifecycleRequest,
) (*lifecycle.OperatorLifecycleResponse, error) {
	var job batchv1.Job
	if err := decoder.DecodeObjectStrict(
		request.GetObjectDefinition(),
		&job,
		batchv1.SchemeGroupVersion.WithKind("Job"),
	); err != nil {
		return nil, err
	}

	logger := logr.FromContextOrDiscard(ctx).WithValues("jobName", job.Name, "jobNamespace", job.Namespace, "jobRole", getCNPGJobRole(&job))

	if getCNPGJobRole(&job) != "full-recovery" {
		logger.V(1).Info("job is not a recovery job, skipping")
		return &lifecycle.OperatorLifecycleResponse{}, nil
	}

	recoveryBackupConfig, err := v1beta1.GetBackupConfigForClusterRecovery(ctx, impl.Client, cluster)
	if err != nil {
		return nil, fmt.Errorf("while getting recovery backups configuration for cluster: %w", err)
	}
	if recoveryBackupConfig == nil {
		logger.V(1).Info("No need to mutate instance with no recovery backups configuration")
		return &lifecycle.OperatorLifecycleResponse{}, nil
	}

	mutatedJob := job.DeepCopy()

	sidecarImage, err := resolveSidecarImage(ctx, impl.Client, cluster, "", false)
	if err != nil {
		return nil, err
	}

	if err := reconcilePodSpecWithPluginSidecar(
		cluster,
		recoveryBackupConfig,
		&mutatedJob.Spec.Template.Spec,
		"full-recovery",
		sidecarImage,
		make([]corev1.EnvVar, 0),
	); err != nil {
		return nil, fmt.Errorf("while reconciling pod spec for job: %w", err)
	}

	patch, err := object.CreatePatch(mutatedJob, &job)
	if err != nil {
		return nil, err
	}

	return &lifecycle.OperatorLifecycleResponse{
		JsonPatch: patch,
	}, nil
}

// reconcilePodSpecWithPluginSidecar updates pod spec to have properly injected plugin sidecar container
// with appropriate volumes, environment variables and so on
func reconcilePodSpecWithPluginSidecar(
	cluster *cnpgv1.Cluster,
	backupConfig *v1beta1.BackupConfig,
	spec *corev1.PodSpec,
	jobRole string,
	sidecarImage string,
	additionalEnvs []corev1.EnvVar,
) error {
	pgMajorVersion, err := cluster.GetPostgresqlMajorVersion()
	if err != nil {
		return fmt.Errorf("while getting Postgresql version for cluster: %w", err)
	}
	envs := []corev1.EnvVar{
		{
			Name:  "NAMESPACE",
			Value: cluster.Namespace,
		},
		{
			Name:  "CLUSTER_NAME",
			Value: cluster.Name,
		},
		{
			Name:  "PGDATA",
			Value: "/var/lib/postgresql/data/pgdata",
		},
		{
			Name:  "PG_MAJOR",
			Value: strconv.FormatInt(int64(pgMajorVersion), 10),
		},
	}

	envs = append(envs, additionalEnvs...)

	sidecarConfig := corev1.Container{}
	sidecarConfig.Name = "plugin-wal-g"
	sidecarConfig.Image = sidecarImage
	sidecarConfig.ImagePullPolicy = cluster.Spec.ImagePullPolicy
	if jobRole == "full-recovery" {
		sidecarConfig.Args = []string{"instance", "--mode", "recovery"}
	} else {
		sidecarConfig.Args = []string{"instance", "--mode", "normal"}
	}

	sidecarConfig.Resources = backupConfig.Spec.Resources

	readOnlyRoot := common.IsSidecarReadOnlyRootFilesystem(cluster)
	if readOnlyRoot {
		injectSidecarTmpVolume(spec)
		sidecarConfig.VolumeMounts = []corev1.VolumeMount{{Name: sidecarTmpVolumeName, MountPath: "/tmp"}}
	}

	sidecarConfig.SecurityContext = &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr.To(false),
		RunAsNonRoot:             ptr.To(true),
		Privileged:               ptr.To(false),
		ReadOnlyRootFilesystem:   ptr.To(readOnlyRoot),
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
	}

	// merge the main container envs if they aren't already set
	for i := range spec.Containers {
		container := &spec.Containers[i]
		if container.Name == jobRole {
			for _, env := range container.Env {
				found := false
				for _, existingEnv := range sidecarConfig.Env {
					if existingEnv.Name == env.Name {
						found = true
						break
					}
				}
				if !found {
					sidecarConfig.Env = append(sidecarConfig.Env, env)
				}
			}
			break
		}
	}

	// merge the default envs if they aren't already set
	for _, env := range envs {
		found := false
		for _, existingEnv := range sidecarConfig.Env {
			if existingEnv.Name == env.Name {
				found = true
				break
			}
		}
		if !found {
			sidecarConfig.Env = append(sidecarConfig.Env, env)
		}
	}

	restartPolicy := common.GetInitContainerRestartPolicy(cluster)
	// Only a native sidecar (restartPolicy Always) may carry a startupProbe;
	// a plain init container is rejected by the API server if it has one.
	if restartPolicy != nil && *restartPolicy == corev1.ContainerRestartPolicyAlways {
		sidecarConfig.StartupProbe = sidecarStartupProbe()
	}

	if err := injectPluginSidecarPodSpec(spec, &sidecarConfig, jobRole, restartPolicy); err != nil {
		return err
	}

	return nil
}

// sidecarStartupProbeScript is the startupProbe's shell script; $0 is the
// plugin binary. See sidecarStartupProbe.
const sidecarStartupProbeScript = `out=$("$0" healthcheck 2>&1) && exit 0
case "$out" in *'unknown command "healthcheck"'*) exit 0 ;; esac
printf '%s\n' "$out" >&2
exit 1`

// sidecarStartupProbe gates the Pod's main containers on the instance plugin's
// CNPG-I socket. The kubelet starts the main containers only after a native
// sidecar's startupProbe has succeeded, and the instance manager loads the
// plugins it finds on /plugins once, at start-up: if postgres starts before
// the socket answers, the instance manager runs without the plugin for its
// whole life ("Unknown plugin"). Seen after node reboots on 2026-10-19/20.
//
// It probes every 2s (the main containers wait at most ~2s past the socket),
// and after 3 minutes without an answer the kubelet restarts the sidecar.
//
// The probe runs in the sidecar image, which --cnpg-i-pg-sidecar-image may set
// to an older build than this operator's: one without the `healthcheck`
// subcommand. Exec'ing it directly would then fail forever and, because the
// kubelet waits for a native sidecar's startupProbe, keep postgres from ever
// starting. So the probe checks the capability where it runs: when the binary
// answers `unknown command "healthcheck"` (cobra's error for a missing
// subcommand) it succeeds at once, the pre-probe behavior; every other
// failure of the check fails the probe and is printed for the kubelet event.
func sidecarStartupProbe() *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			Exec: &corev1.ExecAction{
				// $0 is the plugin binary (the argument after the script).
				Command: []string{"/bin/sh", "-c", sidecarStartupProbeScript, common.PluginBinaryPath},
			},
		},
		PeriodSeconds:    2,
		TimeoutSeconds:   5,
		SuccessThreshold: 1,
		FailureThreshold: 90,
	}
}

// injectPluginSidecarPodSpec injects a plugin sidecar into a CNPG Pod spec.
//
// If the "injectMainContainerVolumes" flag is true, this will append all the volume
// mounts that are used in the instance manager Pod to the passed sidecar
// container, granting it superuser access to the PostgreSQL instance.
func injectPluginSidecarPodSpec(
	spec *corev1.PodSpec,
	sidecar *corev1.Container,
	mainContainerName string,
	restartPolicy *corev1.ContainerRestartPolicy,
) error {
	injectPluginVolumePodSpec(spec, mainContainerName)
	sidecar = sidecar.DeepCopy()

	var volumeMounts []corev1.VolumeMount
	sidecarContainerFound := false
	mainContainerFound := false
	for i := range spec.Containers {
		if spec.Containers[i].Name == mainContainerName {
			volumeMounts = spec.Containers[i].VolumeMounts
			mainContainerFound = true
		}
	}

	if !mainContainerFound {
		return errors.New("main container not found")
	}

	for i := range spec.InitContainers {
		if spec.InitContainers[i].Name == sidecar.Name {
			sidecarContainerFound = true
		}
	}

	if sidecarContainerFound {
		// The sidecar container was already added
		return nil
	}

	// Do not modify the passed sidecar definition
	sidecar.VolumeMounts = append(sidecar.VolumeMounts, volumeMounts...)

	if restartPolicy != nil {
		sidecar.RestartPolicy = restartPolicy
	}

	spec.InitContainers = append(spec.InitContainers, *sidecar)
	return nil
}

// sidecarTmpVolumeName is the sidecar's /tmp when its root filesystem is read-only.
const sidecarTmpVolumeName = "plugin-wal-g-tmp"

// injectSidecarTmpVolume adds the sidecar's /tmp emptyDir to spec once.
func injectSidecarTmpVolume(spec *corev1.PodSpec) {
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == sidecarTmpVolumeName {
			return
		}
	}
	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name:         sidecarTmpVolumeName,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	})
}

// injectPluginVolumePodSpec injects the plugin volume into a CNPG Pod spec.
func injectPluginVolumePodSpec(spec *corev1.PodSpec, mainContainerName string) {
	const (
		pluginVolumeName = "plugins"
		pluginMountPath  = "/plugins"
	)

	foundPluginVolume := false
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == pluginVolumeName {
			foundPluginVolume = true
		}
	}

	if foundPluginVolume {
		return
	}

	spec.Volumes = append(spec.Volumes, corev1.Volume{
		Name: pluginVolumeName,
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{},
		},
	})

	for i := range spec.Containers {
		if spec.Containers[i].Name == mainContainerName {
			spec.Containers[i].VolumeMounts = append(
				spec.Containers[i].VolumeMounts,
				corev1.VolumeMount{
					Name:      pluginVolumeName,
					MountPath: pluginMountPath,
				},
			)
		}
	}
}

// getCNPGJobRole gets the role associated to a CNPG job
func getCNPGJobRole(job *batchv1.Job) string {
	const jobRoleLabelSuffix = "/jobRole"
	for k, v := range job.Spec.Template.Labels {
		if strings.HasSuffix(k, jobRoleLabelSuffix) {
			return v
		}
	}

	return ""
}
