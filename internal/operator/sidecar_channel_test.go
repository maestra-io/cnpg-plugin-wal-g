package operator

import (
	"context"
	"testing"

	cnpgv1 "github.com/cloudnative-pg/cloudnative-pg/api/v1"
	"github.com/spf13/viper"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestResolveSidecarImage(t *testing.T) {
	const repo = "ecr.example/cnpg-plugin-wal-g"
	viper.Set("cnpg-i-pg-sidecar-image", repo+":v0.3.0-maestra.7")
	defer viper.Set(SidecarChannelsConfigMapKey, "")

	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	cluster := func(params map[string]string) *cnpgv1.Cluster {
		p := map[string]string{"backupConfig": "pg-walg"}
		for k, v := range params {
			p[k] = v
		}
		return &cnpgv1.Cluster{
			ObjectMeta: metav1.ObjectMeta{Name: "pg", Namespace: "app"},
			Spec: cnpgv1.ClusterSpec{Plugins: []cnpgv1.PluginConfiguration{
				{Name: "cnpg-extensions.yandex.cloud", Parameters: p},
			}},
		}
	}
	cm := func(data map[string]string) client.Object {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "op", Name: "sidecar"}, Data: data}
	}
	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "pg-1"},
		Spec: corev1.PodSpec{InitContainers: []corev1.Container{
			{Name: "plugin-wal-g", Image: repo + ":v0.3.0-maestra.23"},
		}},
	}

	for _, tc := range []struct {
		name     string
		flag     string
		objs     []client.Object
		params   map[string]string
		evaluate bool
		want     string
	}{
		{name: "no channels flag: default", want: repo + ":v0.3.0-maestra.7"},
		{name: "ConfigMap missing: default", flag: "op/sidecar", want: repo + ":v0.3.0-maestra.7"},
		{name: "stable channel", flag: "op/sidecar", objs: []client.Object{cm(map[string]string{"stable": "v0.3.0-maestra.23"})},
			want: repo + ":v0.3.0-maestra.23"},
		{name: "pin wins over channel (hold)", flag: "op/sidecar",
			objs:   []client.Object{cm(map[string]string{"stable": "v0.3.0-maestra.24"})},
			params: map[string]string{"sidecarImageTag": "v0.3.0-maestra.23"}, want: repo + ":v0.3.0-maestra.23"},
		{name: "canary channel", flag: "op/sidecar",
			objs:   []client.Object{cm(map[string]string{"stable": "v0.3.0-maestra.23", "canary": "v0.3.0-maestra.24"})},
			params: map[string]string{"sidecarChannel": "canary"}, want: repo + ":v0.3.0-maestra.24"},
		{name: "unknown channel falls back to stable", flag: "op/sidecar",
			objs:   []client.Object{cm(map[string]string{"stable": "v0.3.0-maestra.23"})},
			params: map[string]string{"sidecarChannel": "nope"}, want: repo + ":v0.3.0-maestra.23"},
		{name: "paused: an existing pod keeps its sidecar", flag: "op/sidecar", evaluate: true,
			objs: []client.Object{cm(map[string]string{"stable": "v0.3.0-maestra.24", "paused": "true"}), livePod},
			want: repo + ":v0.3.0-maestra.23"},
		{name: "paused: a new pod gets the channel tag", flag: "op/sidecar", evaluate: false,
			objs: []client.Object{cm(map[string]string{"stable": "v0.3.0-maestra.24", "paused": "true"}), livePod},
			want: repo + ":v0.3.0-maestra.24"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			viper.Set(SidecarChannelsConfigMapKey, tc.flag)
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(tc.objs...).Build()
			got, err := resolveSidecarImage(context.Background(), c, cluster(tc.params), "pg-1", tc.evaluate)
			if err != nil || got != tc.want {
				t.Fatalf("got %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}
