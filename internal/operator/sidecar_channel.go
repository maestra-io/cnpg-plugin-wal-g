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
	"fmt"
	"strings"

	cnpgv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	"github.com/spf13/viper"
	"github.com/wal-g/cnpg-plugin-wal-g/internal/common"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// SidecarChannelsConfigMapKey names the ConfigMap ("<namespace>/<name>") that maps sidecar
// channels to image tags, one place per Kubernetes cluster:
//
//	data:
//	  stable: v0.3.0-maestra.23   # every Cluster without sidecarChannel
//	  canary: v0.3.0-maestra.24   # Clusters with sidecarChannel: canary
//	  paused: "true"              # optional: no running instance changes its sidecar
//
// Empty (the default) keeps the old behaviour: --cnpg-i-pg-sidecar-image for every Cluster.
const SidecarChannelsConfigMapKey = "sidecar-channels-configmap"

// SidecarChannelParameter selects the channel of one Cluster (default "stable").
const SidecarChannelParameter = "sidecarChannel"

const (
	defaultSidecarChannel = "stable"
	sidecarPausedKey      = "paused"
)

// resolveSidecarImage returns the sidecar image of a pod (or recovery Job) of cluster:
//  1. the Cluster's sidecarImageTag pin (a canary or a hold of one Cluster), else
//  2. the tag of the Cluster's channel in the channels ConfigMap, else
//  3. --cnpg-i-pg-sidecar-image.
//
// While the ConfigMap says paused, an EVALUATE of an existing pod answers the image that pod
// already runs, so CNPG sees no PodSpec difference and starts no new rollout; pods already
// rolled stay where they are (stopping a fleet roll without rolling anything back). A pod
// created while paused (failover, drain) gets the channel tag.
//
// An unreadable ConfigMap fails an EVALUATE (CNPG logs it and does not roll the pod) instead
// of falling back to the default, which would roll every Cluster to it; a CREATE falls back,
// so an instance can always be created.
func resolveSidecarImage(
	ctx context.Context,
	c client.Reader,
	cluster *cnpgv1.Cluster,
	podName string,
	evaluate bool,
) (string, error) {
	defaultImage := viper.GetString("cnpg-i-pg-sidecar-image")
	if pinned := common.GetSidecarImage(cluster, defaultImage); pinned != defaultImage {
		return pinned, nil
	}
	ref := viper.GetString(SidecarChannelsConfigMapKey)
	if ref == "" {
		return defaultImage, nil
	}
	namespace, name, ok := strings.Cut(ref, "/")
	if !ok {
		return "", fmt.Errorf("--%s %q: want <namespace>/<name>", SidecarChannelsConfigMapKey, ref)
	}
	var cm corev1.ConfigMap
	if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &cm); err != nil {
		if apierrors.IsNotFound(err) || !evaluate {
			return defaultImage, nil
		}
		return "", fmt.Errorf("while reading sidecar channels %s: %w", ref, err)
	}

	if evaluate && podName != "" && cm.Data[sidecarPausedKey] == "true" {
		var pod corev1.Pod
		err := c.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: podName}, &pod)
		if err != nil && !apierrors.IsNotFound(err) {
			return "", fmt.Errorf("while reading pod %s for a paused sidecar roll: %w", podName, err)
		}
		if err == nil {
			if image := runningSidecarImage(&pod); image != "" {
				return image, nil
			}
		}
	}

	channel := defaultSidecarChannel
	if pc := common.GetPluginConfigFromCluster(cluster); pc != nil && pc.Parameters[SidecarChannelParameter] != "" {
		channel = pc.Parameters[SidecarChannelParameter]
	}
	tag := cm.Data[channel]
	if !common.IsSidecarImageTag(tag) {
		tag = cm.Data[defaultSidecarChannel]
	}
	if !common.IsSidecarImageTag(tag) {
		return defaultImage, nil
	}
	return common.SidecarImageWithTag(defaultImage, tag), nil
}

func runningSidecarImage(pod *corev1.Pod) string {
	for _, list := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for _, container := range list {
			if container.Name == "plugin-wal-g" {
				return container.Image
			}
		}
	}
	return ""
}
