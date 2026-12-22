package agent

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/albatross/agent/internal/types"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"
)

type ResourceCollector interface {
	Collect(ctx context.Context, cfg Config, features types.FeatureGatewayConfig) ([]types.ResourceRecord, error)
}

type K8sCollector struct {
	client        kubernetes.Interface
	metricsClient metricsclient.Interface
}

func NewK8sCollector() (*K8sCollector, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		// fallback to kubeconfig for local/dev
		kubeconfig := os.Getenv("KUBECONFIG")
		if kubeconfig == "" {
			home, _ := os.UserHomeDir()
			if home != "" {
				kubeconfig = filepath.Join(home, ".kube", "config")
			}
		}
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
		if err != nil {
			return nil, fmt.Errorf("kubernetes config: %w", err)
		}
	}
	config.Timeout = 15 * time.Second
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	mc, err := metricsclient.NewForConfig(config)
	if err != nil {
		log.Printf("[agent] metrics client unavailable (pod metrics will be limited): %v", err)
	}
	return &K8sCollector{client: clientset, metricsClient: mc}, nil
}

func (c *K8sCollector) Collect(ctx context.Context, cfg Config, f types.FeatureGatewayConfig) ([]types.ResourceRecord, error) {
	var out []types.ResourceRecord
	secretKey := []byte(cfg.AgentID + "|albatross-secret-hmac")

	// Cluster inventory (nodes/namespaces) - collected when workloads or services are enabled.
	if f.CollectWorkloads || f.CollectServices {
		if err := c.collectClusterInventory(ctx, &out); err != nil {
			log.Printf("[agent] cluster inventory collection error: %v", err)
		}
	}
	if f.CollectWorkloads {
		if err := c.collectWorkloads(ctx, &out); err != nil {
			log.Printf("[agent] workload collection error: %v", err)
		}
	}
	if f.CollectServices {
		if err := c.collectServices(ctx, &out); err != nil {
			log.Printf("[agent] service collection error: %v", err)
		}
	}
	if f.CollectConfigMaps {
		if err := c.collectConfigMaps(ctx, &out); err != nil {
			log.Printf("[agent] configmap collection error: %v", err)
		}
	}
	if f.CollectSecrets {
		if err := c.collectSecrets(ctx, &out, secretKey); err != nil {
			log.Printf("[agent] secret collection error: %v", err)
		}
	}
	if f.CollectNetworkPolicies {
		if err := c.collectNetworkPolicies(ctx, &out); err != nil {
			log.Printf("[agent] networkpolicy collection error: %v", err)
		}
	}
	if f.CollectPodMetrics {
		if err := c.collectPodMetrics(ctx, &out); err != nil {
			log.Printf("[agent] pod metrics collection error: %v", err)
		}
	}
	return out, nil
}

func (c *K8sCollector) collectClusterInventory(ctx context.Context, out *[]types.ResourceRecord) error {
	nodes, err := c.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{Limit: 500})
	if err != nil {
		log.Printf("[agent] node list error: %v", err)
	} else {
		for _, n := range nodes.Items {
			ready := "Unknown"
			for _, cond := range n.Status.Conditions {
				if cond.Type == corev1.NodeReady {
					ready = string(cond.Status)
					break
				}
			}
			*out = append(*out, types.ResourceRecord{Kind: "Node", Name: n.Name, Labels: n.Labels, Meta: map[string]any{
				"ready":             ready,
				"kubelet_version":   n.Status.NodeInfo.KubeletVersion,
				"os_image":          n.Status.NodeInfo.OSImage,
				"container_runtime": n.Status.NodeInfo.ContainerRuntimeVersion,
				"architecture":      n.Status.NodeInfo.Architecture,
				"operating_system":  n.Status.NodeInfo.OperatingSystem,
				"cpu_allocatable":   n.Status.Allocatable.Cpu().String(),
				"memory_allocatable": n.Status.Allocatable.Memory().String(),
				"pods_allocatable":  n.Status.Allocatable.Pods().String(),
			}})
		}
	}

	nss, err := c.client.CoreV1().Namespaces().List(ctx, metav1.ListOptions{Limit: 500})
	if err != nil {
		log.Printf("[agent] namespace list error: %v", err)
	} else {
		for _, ns := range nss.Items {
			*out = append(*out, types.ResourceRecord{Kind: "Namespace", Name: ns.Name, Labels: ns.Labels, Meta: map[string]any{
				"phase": string(ns.Status.Phase),
			}})
		}
	}
	return nil
}

func (c *K8sCollector) collectWorkloads(ctx context.Context, out *[]types.ResourceRecord) error {
	// Deployments
	deps, err := c.client.AppsV1().Deployments("").List(ctx, metav1.ListOptions{Limit: 500})
	if err != nil {
		return err
	}
	for _, d := range deps.Items {
		*out = append(*out, types.ResourceRecord{Kind: "Deployment", Namespace: d.Namespace, Name: d.Name, Labels: d.Labels, Digest: workloadDigest(d.Spec.Template), Meta: map[string]any{
			"replicas": desiredReplicas(d.Spec.Replicas), "ready_replicas": d.Status.ReadyReplicas, "available_replicas": d.Status.AvailableReplicas,
			"strategy": string(d.Spec.Strategy.Type), "containers": containerSummaries(d.Spec.Template.Spec.Containers),
		}})
	}
	// StatefulSets
	sts, err := c.client.AppsV1().StatefulSets("").List(ctx, metav1.ListOptions{Limit: 500})
	if err == nil {
		for _, s := range sts.Items {
			*out = append(*out, types.ResourceRecord{Kind: "StatefulSet", Namespace: s.Namespace, Name: s.Name, Labels: s.Labels, Digest: workloadDigest(s.Spec.Template), Meta: map[string]any{
				"replicas": desiredReplicas(s.Spec.Replicas), "ready_replicas": s.Status.ReadyReplicas, "current_replicas": s.Status.CurrentReplicas,
				"service_name": s.Spec.ServiceName, "containers": containerSummaries(s.Spec.Template.Spec.Containers),
			}})
		}
	} else {
		log.Printf("[agent] statefulset list error: %v", err)
	}
	// DaemonSets
	dss, err := c.client.AppsV1().DaemonSets("").List(ctx, metav1.ListOptions{Limit: 500})
	if err == nil {
		for _, d := range dss.Items {
			*out = append(*out, types.ResourceRecord{Kind: "DaemonSet", Namespace: d.Namespace, Name: d.Name, Labels: d.Labels, Digest: workloadDigest(d.Spec.Template), Meta: map[string]any{
				"desired": d.Status.DesiredNumberScheduled, "ready": d.Status.NumberReady, "available": d.Status.NumberAvailable,
				"containers": containerSummaries(d.Spec.Template.Spec.Containers),
			}})
		}
	} else {
		log.Printf("[agent] daemonset list error: %v", err)
	}
	// CronJobs
	cjs, err := c.client.BatchV1().CronJobs("").List(ctx, metav1.ListOptions{Limit: 500})
	if err == nil {
		for _, j := range cjs.Items {
			*out = append(*out, types.ResourceRecord{Kind: "CronJob", Namespace: j.Namespace, Name: j.Name, Labels: j.Labels, Meta: map[string]any{
				"schedule": j.Spec.Schedule, "suspend": j.Spec.Suspend != nil && *j.Spec.Suspend,
				"active": len(j.Status.Active), "last_schedule_time": timePtr(j.Status.LastScheduleTime),
			}})
		}
	} else {
		log.Printf("[agent] cronjob list error: %v", err)
	}
	// Jobs
	jobs, err := c.client.BatchV1().Jobs("").List(ctx, metav1.ListOptions{Limit: 500})
	if err == nil {
		for _, j := range jobs.Items {
			*out = append(*out, types.ResourceRecord{Kind: "Job", Namespace: j.Namespace, Name: j.Name, Labels: j.Labels, Meta: map[string]any{
				"active": j.Status.Active, "succeeded": j.Status.Succeeded, "failed": j.Status.Failed,
				"start_time": timePtr(j.Status.StartTime), "completion_time": timePtr(j.Status.CompletionTime),
			}})
		}
	} else {
		log.Printf("[agent] job list error: %v", err)
	}
	// ReplicaSets (summary)
	rss, err := c.client.AppsV1().ReplicaSets("").List(ctx, metav1.ListOptions{Limit: 500})
	if err == nil {
		for _, rs := range rss.Items {
			*out = append(*out, types.ResourceRecord{Kind: "ReplicaSet", Namespace: rs.Namespace, Name: rs.Name, Labels: rs.Labels, Digest: workloadDigest(rs.Spec.Template), Meta: map[string]any{
				"replicas": rs.Status.Replicas, "ready_replicas": rs.Status.ReadyReplicas, "available_replicas": rs.Status.AvailableReplicas,
			}})
		}
	} else {
		log.Printf("[agent] replicaset list error: %v", err)
	}
	// Pods (summary - phase/status)
	pods, err := c.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{Limit: 1000})
	if err == nil {
		for _, p := range pods.Items {
			restarts := int32(0)
			readyContainers := 0
			for _, cs := range p.Status.ContainerStatuses {
				restarts += cs.RestartCount
				if cs.Ready {
					readyContainers++
				}
			}
			*out = append(*out, types.ResourceRecord{Kind: "Pod", Namespace: p.Namespace, Name: p.Name, Labels: p.Labels, Meta: map[string]any{
				"phase": string(p.Status.Phase), "node": p.Spec.NodeName, "pod_ip": p.Status.PodIP, "host_ip": p.Status.HostIP,
				"restarts": restarts, "containers": len(p.Spec.Containers), "ready_containers": readyContainers,
				"start_time": timePtr(p.Status.StartTime), "qos_class": string(p.Status.QOSClass),
			}})
		}
	} else {
		log.Printf("[agent] pod list error: %v", err)
	}

	// Recent events (signal)
	evs, err := c.client.CoreV1().Events("").List(ctx, metav1.ListOptions{Limit: 200})
	if err == nil {
		for _, e := range evs.Items {
			*out = append(*out, types.ResourceRecord{Kind: "Event", Namespace: e.Namespace, Name: e.Name, Meta: map[string]any{
				"type": e.Type, "reason": e.Reason, "message": truncate(e.Message, 300),
				"involved_kind": e.InvolvedObject.Kind, "involved_name": e.InvolvedObject.Name,
				"count": e.Count, "first_timestamp": timePtrNonMeta(e.FirstTimestamp.Time), "last_timestamp": timePtrNonMeta(e.LastTimestamp.Time),
				"source": e.Source.Component,
			}})
		}
	} else {
		log.Printf("[agent] event list error: %v", err)
	}
	return nil
}

func (c *K8sCollector) collectServices(ctx context.Context, out *[]types.ResourceRecord) error {
	svcs, err := c.client.CoreV1().Services("").List(ctx, metav1.ListOptions{Limit: 1000})
	if err != nil {
		return err
	}
	for _, s := range svcs.Items {
		ports := make([]map[string]any, 0, len(s.Spec.Ports))
		for _, p := range s.Spec.Ports {
			ports = append(ports, map[string]any{"name": p.Name, "port": p.Port, "targetPort": p.TargetPort.String(), "protocol": string(p.Protocol)})
		}
		*out = append(*out, types.ResourceRecord{Kind: "Service", Namespace: s.Namespace, Name: s.Name, Labels: s.Labels, Meta: map[string]any{
			"type": string(s.Spec.Type), "cluster_ip": s.Spec.ClusterIP, "ports": ports, "selector": s.Spec.Selector,
		}})
	}
	eps, err := c.client.CoreV1().Endpoints("").List(ctx, metav1.ListOptions{Limit: 1000})
	if err == nil {
		for _, e := range eps.Items {
			addrCount := 0
			for _, sub := range e.Subsets {
				addrCount += len(sub.Addresses)
			}
			*out = append(*out, types.ResourceRecord{Kind: "Endpoints", Namespace: e.Namespace, Name: e.Name, Meta: map[string]any{"ready_addresses": addrCount}})
		}
	} else {
		log.Printf("[agent] endpoints list error: %v", err)
	}

	ings, err := c.client.NetworkingV1().Ingresses("").List(ctx, metav1.ListOptions{Limit: 500})
	if err == nil {
		for _, ing := range ings.Items {
			hosts := []string{}
			for _, r := range ing.Spec.Rules {
				if r.Host != "" {
					hosts = append(hosts, r.Host)
				}
			}
			*out = append(*out, types.ResourceRecord{Kind: "Ingress", Namespace: ing.Namespace, Name: ing.Name, Labels: ing.Labels, Meta: map[string]any{"hosts": hosts, "class": ing.Spec.IngressClassName}})
		}
	} else {
		log.Printf("[agent] ingress list error: %v", err)
	}
	return nil
}

func (c *K8sCollector) collectConfigMaps(ctx context.Context, out *[]types.ResourceRecord) error {
	cms, err := c.client.CoreV1().ConfigMaps("").List(ctx, metav1.ListOptions{Limit: 1000})
	if err != nil {
		return err
	}
	for _, cm := range cms.Items {
		keys := sortedKeys(cm.Data)
		*out = append(*out, types.ResourceRecord{Kind: "ConfigMap", Namespace: cm.Namespace, Name: cm.Name, Labels: cm.Labels, Digest: digestMap(cm.Data), Meta: map[string]any{"keys": keys, "key_count": len(keys)}})
	}
	return nil
}

func (c *K8sCollector) collectSecrets(ctx context.Context, out *[]types.ResourceRecord, hmacKey []byte) error {
	secs, err := c.client.CoreV1().Secrets("").List(ctx, metav1.ListOptions{Limit: 1000})
	if err != nil {
		return err
	}
	for _, s := range secs.Items {
		keys := sortedByteKeys(s.Data)
		// HMAC each value individually; NEVER include raw value.
		valueHMACs := map[string]string{}
		for k, v := range s.Data {
			valueHMACs[k] = "hmac-sha256:" + hmacHex(hmacKey, v)
		}
		*out = append(*out, types.ResourceRecord{Kind: "Secret", Namespace: s.Namespace, Name: s.Name, Labels: s.Labels, Meta: map[string]any{
			"type": string(s.Type), "keys": keys, "key_count": len(keys), "value_hmacs": valueHMACs, "value_exposed": false,
		}})
	}
	return nil
}

func (c *K8sCollector) collectNetworkPolicies(ctx context.Context, out *[]types.ResourceRecord) error {
	nps, err := c.client.NetworkingV1().NetworkPolicies("").List(ctx, metav1.ListOptions{Limit: 1000})
	if err != nil {
		return err
	}
	for _, np := range nps.Items {
		typesList := []string{}
		for _, t := range np.Spec.PolicyTypes {
			typesList = append(typesList, string(t))
		}
		*out = append(*out, types.ResourceRecord{Kind: "NetworkPolicy", Namespace: np.Namespace, Name: np.Name, Labels: np.Labels, Meta: map[string]any{
			"pod_selector": np.Spec.PodSelector.MatchLabels, "policy_types": typesList,
			"ingress_rules": len(np.Spec.Ingress), "egress_rules": len(np.Spec.Egress),
		}})
	}
	return nil
}

func (c *K8sCollector) collectPodMetrics(ctx context.Context, out *[]types.ResourceRecord) error {
	if c.metricsClient == nil {
		// fallback: report pod phases as basic metrics
		pods, err := c.client.CoreV1().Pods("").List(ctx, metav1.ListOptions{Limit: 1000})
		if err != nil {
			return err
		}
		for _, p := range pods.Items {
			*out = append(*out, types.ResourceRecord{Kind: "PodMetrics", Namespace: p.Namespace, Name: p.Name, Meta: map[string]any{"phase": string(p.Status.Phase), "source": "pod-status"}})
		}
		return nil
	}
	podMetrics, err := c.metricsClient.MetricsV1beta1().PodMetricses("").List(ctx, metav1.ListOptions{Limit: 1000})
	if err != nil {
		log.Printf("[agent] metrics API unavailable, falling back to pod status: %v", err)
		c.metricsClient = nil
		return c.collectPodMetrics(ctx, out)
	}
	for _, pm := range podMetrics.Items {
		var cpuMilli, memMi int64
		for _, ctn := range pm.Containers {
			cpuMilli += ctn.Usage.Cpu().MilliValue()
			memMi += ctn.Usage.Memory().Value() / (1024 * 1024)
		}
		*out = append(*out, types.ResourceRecord{Kind: "PodMetrics", Namespace: pm.Namespace, Name: pm.Name, Meta: map[string]any{
			"cpu_m": cpuMilli, "memory_mib": memMi, "containers": len(pm.Containers), "window": pm.Window.Duration.String(),
		}})
	}
	return nil
}

// --- helpers ---

func containerSummaries(containers []corev1.Container) []map[string]any {
	out := make([]map[string]any, 0, len(containers))
	for _, c := range containers {
		ports := make([]int32, 0, len(c.Ports))
		for _, p := range c.Ports {
			ports = append(ports, p.ContainerPort)
		}
		out = append(out, map[string]any{"name": c.Name, "image": c.Image, "ports": ports})
	}
	return out
}

func workloadDigest(t corev1.PodTemplateSpec) string {
	// stable digest from container images + key pod spec fields
	parts := []string{}
	for _, c := range t.Spec.Containers {
		parts = append(parts, c.Name+"="+c.Image)
	}
	for _, c := range t.Spec.InitContainers {
		parts = append(parts, "init:"+c.Name+"="+c.Image)
	}
	sort.Strings(parts)
	return "sha256:" + digest(strings.Join(parts, "|"))
}

func desiredReplicas(r *int32) int32 {
	if r == nil {
		return 1
	}
	return *r
}
func timePtr(t *metav1.Time) string {
	if t == nil {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}
func timePtrNonMeta(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
func sortedByteKeys(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func digestMap(m map[string]string) string {
	keys := sortedKeys(m)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+m[k])
	}
	return "sha256:" + digest(strings.Join(parts, "\n"))
}

func hmacHex(key, value []byte) string {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(value)
	return hex.EncodeToString(mac.Sum(nil))
}
