# Lab addons (DEV/LAB ONLY)

These manifests are installed by `scripts/k8s-up.sh` for the multi-node kind
lab. They are not part of the production Helm chart.

| File | Purpose | Notes |
| --- | --- | --- |
| `calico.yaml` | Calico CNI + NetworkPolicy enforcement | vendored from `projectcalico/calico` v3.30.2 via the Gitee mirror because GitHub raw is not reachable from every network. `podSubnet` is `192.168.0.0/16`, matching Calico's default IPPool. |
| `metrics-server.yaml` | metrics-server for HPA | uses the Aliyun mirror image `registry.cn-hangzhou.aliyuncs.com/google_containers/metrics-server:v0.8.0`; `--kubelet-insecure-tls` is lab-only. |
| `traefik-values.yaml` | Traefik ingress controller | ingress-nginx is EOL; Traefik is installed with Helm, NodePort 30080 -> host 18000, WebSocket-friendly timeouts. |
| `traefik-43.1.0.tgz` | vendored Traefik Helm chart | pinned chart (appVersion v3.8.0) so the lab installs without a reachable chart repository. |

Images to preload into kind:

```text
calico/node:v3.30.2
calico/cni:v3.30.2
calico/kube-controllers:v3.30.2
registry.cn-hangzhou.aliyuncs.com/google_containers/metrics-server:v0.8.0
traefik:v3.8.0
nicolaka/netshoot:latest
```

Do not use these lab manifests in production. Production should use a managed
CNI or a supported operator, a production metrics pipeline, and a supported
ingress/Gateway API controller.
