# RustyLens

Cross-platform (Linux, macOS, Windows) Kubernetes IDE written 100% in Rust, inspired by [Freelens](https://github.com/freelensapp/freelens).

Built with [egui/eframe](https://github.com/emilk/egui) (UI) and [kube-rs](https://kube.rs) (Kubernetes client).

## Features (MVP)
- Contexts from your kubeconfig, namespace selector, text filter, auto-refresh
- Browse Nodes, Namespaces, Pods, Deployments, StatefulSets, DaemonSets, Jobs, CronJobs, Services, ConfigMaps, Secrets, Events
- YAML view (Secret values hidden), Pod logs, delete resources, scale Deployments

## Roadmap (Freelens parity)
Live watch streams, YAML editing/apply, pod shell (exec), port-forward, metrics (Prometheus), CRDs, RBAC, Helm releases, multi-cluster tabs, extensions, tray/theme settings.

## Build
```
cargo run --release
```
Linux needs: `libxkbcommon-dev libgtk-3-dev libwayland-dev libx11-dev`.
