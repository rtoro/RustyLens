//! Kubernetes backend: runs on a tokio runtime, talks to the UI through channels.
use anyhow::{Context, Result};
use k8s_openapi::api::apps::v1::{DaemonSet, Deployment, StatefulSet};
use k8s_openapi::api::batch::v1::{CronJob, Job};
use k8s_openapi::api::core::v1::{ConfigMap, Event, Namespace, Node, Pod, Secret, Service};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::api::{DeleteParams, ListParams, LogParams};
use kube::config::{Kubeconfig, KubeConfigOptions};
use kube::{Api, Client, Config, Resource, ResourceExt};
use serde::Serialize;
use std::fmt::Debug;
use std::sync::mpsc::Sender;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub enum Kind {
    Pods,
    Deployments,
    StatefulSets,
    DaemonSets,
    Jobs,
    CronJobs,
    Services,
    ConfigMaps,
    Secrets,
    Nodes,
    Namespaces,
    Events,
}

impl Kind {
    pub const ALL: &'static [Kind] = &[
        Kind::Nodes, Kind::Namespaces, Kind::Pods, Kind::Deployments, Kind::StatefulSets,
        Kind::DaemonSets, Kind::Jobs, Kind::CronJobs, Kind::Services, Kind::ConfigMaps,
        Kind::Secrets, Kind::Events,
    ];
    pub fn label(self) -> &'static str {
        match self {
            Kind::Pods => "Pods", Kind::Deployments => "Deployments",
            Kind::StatefulSets => "StatefulSets", Kind::DaemonSets => "DaemonSets",
            Kind::Jobs => "Jobs", Kind::CronJobs => "CronJobs", Kind::Services => "Services",
            Kind::ConfigMaps => "ConfigMaps", Kind::Secrets => "Secrets", Kind::Nodes => "Nodes",
            Kind::Namespaces => "Namespaces", Kind::Events => "Events",
        }
    }
    pub fn namespaced(self) -> bool {
        !matches!(self, Kind::Nodes | Kind::Namespaces)
    }
    pub fn columns(self) -> &'static [&'static str] {
        match self {
            Kind::Pods => &["Name", "Namespace", "Ready", "Status", "Restarts", "Node", "Age"],
            Kind::Deployments | Kind::StatefulSets => &["Name", "Namespace", "Ready", "Age"],
            Kind::DaemonSets => &["Name", "Namespace", "Ready", "Age"],
            Kind::Jobs => &["Name", "Namespace", "Completions", "Age"],
            Kind::CronJobs => &["Name", "Namespace", "Schedule", "Age"],
            Kind::Services => &["Name", "Namespace", "Type", "Cluster IP", "Age"],
            Kind::ConfigMaps | Kind::Secrets => &["Name", "Namespace", "Keys", "Age"],
            Kind::Nodes => &["Name", "Status", "Version", "Age"],
            Kind::Namespaces => &["Name", "Status", "Age"],
            Kind::Events => &["Name", "Namespace", "Type", "Reason", "Message", "Age"],
        }
    }
}

#[derive(Clone, Debug)]
pub struct Row {
    pub name: String,
    pub namespace: Option<String>,
    pub cells: Vec<String>,
}

pub enum Cmd {
    LoadContexts,
    Connect(String),
    List { kind: Kind, namespace: Option<String> },
    Yaml { kind: Kind, name: String, namespace: Option<String> },
    Logs { name: String, namespace: String, tail: i64 },
    Delete { kind: Kind, name: String, namespace: Option<String> },
    Scale { name: String, namespace: String, replicas: i32 },
}

pub enum Event_ {
    Contexts(Vec<String>, Option<String>),
    Connected(String),
    Namespaces(Vec<String>),
    Rows(Kind, Vec<Row>),
    Yaml(String),
    Logs(String),
    Info(String),
    Error(String),
}

pub fn age(t: Option<&Time>) -> String {
    let Some(t) = t else { return "-".into() };
    let s = (chrono::Utc::now() - t.0).num_seconds().max(0);
    match s {
        0..=119 => format!("{s}s"),
        120..=7199 => format!("{}m", s / 60),
        7200..=172799 => format!("{}h", s / 3600),
        _ => format!("{}d", s / 86400),
    }
}

fn api<K>(c: &Client, ns: &Option<String>, namespaced: bool) -> Api<K>
where
    K: Resource<Scope = k8s_openapi::NamespaceResourceScope>,
    K::DynamicType: Default,
{
    match (ns, namespaced) {
        (Some(n), true) => Api::namespaced(c.clone(), n),
        _ => Api::all(c.clone()),
    }
}

async fn list_rows<K>(
    api: Api<K>,
    f: impl Fn(&K) -> Vec<String>,
) -> Result<Vec<Row>>
where
    K: Resource + Clone + Debug + serde::de::DeserializeOwned,
    K::DynamicType: Default,
{
    let items = api.list(&ListParams::default()).await?.items;
    Ok(items
        .iter()
        .map(|o| Row { name: o.name_any(), namespace: o.namespace(), cells: f(o) })
        .collect())
}

fn pod_row(p: &Pod) -> Vec<String> {
    let st = p.status.as_ref();
    let cs = st.and_then(|s| s.container_statuses.clone()).unwrap_or_default();
    let ready = cs.iter().filter(|c| c.ready).count();
    let restarts: i32 = cs.iter().map(|c| c.restart_count).sum();
    let mut phase = st.and_then(|s| s.phase.clone()).unwrap_or_default();
    for c in &cs {
        if let Some(w) = c.state.as_ref().and_then(|s| s.waiting.as_ref()) {
            if let Some(r) = &w.reason { phase = r.clone(); }
        }
    }
    vec![
        p.name_any(), p.namespace().unwrap_or_default(), format!("{ready}/{}", cs.len()), phase,
        restarts.to_string(),
        p.spec.as_ref().and_then(|s| s.node_name.clone()).unwrap_or_default(),
        age(p.creation_timestamp().as_ref()),
    ]
}

async fn list(c: &Client, kind: Kind, ns: &Option<String>) -> Result<Vec<Row>> {
    match kind {
        Kind::Pods => list_rows(api::<Pod>(c, ns, true), pod_row).await,
        Kind::Deployments => list_rows(api::<Deployment>(c, ns, true), |d| {
            let s = d.status.clone().unwrap_or_default();
            let want = d.spec.as_ref().and_then(|s| s.replicas).unwrap_or(0);
            vec![d.name_any(), d.namespace().unwrap_or_default(),
                 format!("{}/{}", s.ready_replicas.unwrap_or(0), want), age(d.creation_timestamp().as_ref())]
        }).await,
        Kind::StatefulSets => list_rows(api::<StatefulSet>(c, ns, true), |d| {
            let s = d.status.clone().unwrap_or_default();
            let want = d.spec.as_ref().and_then(|s| s.replicas).unwrap_or(0);
            vec![d.name_any(), d.namespace().unwrap_or_default(),
                 format!("{}/{}", s.ready_replicas.unwrap_or(0), want), age(d.creation_timestamp().as_ref())]
        }).await,
        Kind::DaemonSets => list_rows(api::<DaemonSet>(c, ns, true), |d| {
            let s = d.status.clone().unwrap_or_default();
            vec![d.name_any(), d.namespace().unwrap_or_default(),
                 format!("{}/{}", s.number_ready, s.desired_number_scheduled), age(d.creation_timestamp().as_ref())]
        }).await,
        Kind::Jobs => list_rows(api::<Job>(c, ns, true), |j| {
            let want = j.spec.as_ref().and_then(|s| s.completions).unwrap_or(1);
            let ok = j.status.as_ref().and_then(|s| s.succeeded).unwrap_or(0);
            vec![j.name_any(), j.namespace().unwrap_or_default(), format!("{ok}/{want}"), age(j.creation_timestamp().as_ref())]
        }).await,
        Kind::CronJobs => list_rows(api::<CronJob>(c, ns, true), |j| {
            vec![j.name_any(), j.namespace().unwrap_or_default(),
                 j.spec.as_ref().map(|s| s.schedule.clone()).unwrap_or_default(), age(j.creation_timestamp().as_ref())]
        }).await,
        Kind::Services => list_rows(api::<Service>(c, ns, true), |s| {
            let sp = s.spec.clone().unwrap_or_default();
            vec![s.name_any(), s.namespace().unwrap_or_default(), sp.type_.unwrap_or_default(),
                 sp.cluster_ip.unwrap_or_default(), age(s.creation_timestamp().as_ref())]
        }).await,
        Kind::ConfigMaps => list_rows(api::<ConfigMap>(c, ns, true), |m| {
            vec![m.name_any(), m.namespace().unwrap_or_default(),
                 m.data.as_ref().map(|d| d.len()).unwrap_or(0).to_string(), age(m.creation_timestamp().as_ref())]
        }).await,
        Kind::Secrets => list_rows(api::<Secret>(c, ns, true), |m| {
            vec![m.name_any(), m.namespace().unwrap_or_default(),
                 m.data.as_ref().map(|d| d.len()).unwrap_or(0).to_string(), age(m.creation_timestamp().as_ref())]
        }).await,
        Kind::Events => list_rows(api::<Event>(c, ns, true), |e| {
            vec![e.name_any(), e.namespace().unwrap_or_default(), e.type_.clone().unwrap_or_default(),
                 e.reason.clone().unwrap_or_default(), e.message.clone().unwrap_or_default(),
                 age(e.creation_timestamp().as_ref())]
        }).await,
        Kind::Nodes => list_rows(Api::<Node>::all(c.clone()), |n| {
            let ready = n.status.as_ref().and_then(|s| s.conditions.as_ref())
                .and_then(|cs| cs.iter().find(|c| c.type_ == "Ready"))
                .map(|c| if c.status == "True" { "Ready" } else { "NotReady" }).unwrap_or("Unknown");
            vec![n.name_any(), ready.into(),
                 n.status.as_ref().and_then(|s| s.node_info.as_ref()).map(|i| i.kubelet_version.clone()).unwrap_or_default(),
                 age(n.creation_timestamp().as_ref())]
        }).await,
        Kind::Namespaces => list_rows(Api::<Namespace>::all(c.clone()), |n| {
            vec![n.name_any(), n.status.as_ref().and_then(|s| s.phase.clone()).unwrap_or_default(),
                 age(n.creation_timestamp().as_ref())]
        }).await,
    }
}


async fn get_yaml<K>(api: Api<K>, name: &str, hide: bool) -> Result<String>
where
    K: Resource + Clone + Debug + Serialize + serde::de::DeserializeOwned,
{
    let o = api.get(name).await?;
    let mut v = serde_json::to_value(&o)?;
    if let Some(m) = v.pointer_mut("/metadata/managedFields") { *m = serde_json::Value::Null; }
    if hide {
        if let Some(d) = v.get_mut("data").and_then(|d| d.as_object_mut()) {
            for (_, val) in d.iter_mut() { *val = "<hidden>".into(); }
        }
    }
    if let Some(m) = v.get_mut("metadata").and_then(|m| m.as_object_mut()) { m.remove("managedFields"); }
    Ok(serde_yaml::to_string(&v)?)
}

async fn yaml(c: &Client, kind: Kind, name: &str, ns: &Option<String>) -> Result<String> {
    macro_rules! y { ($t:ty, $hide:expr) => { get_yaml(api::<$t>(c, ns, true), name, $hide).await }; }
    match kind {
        Kind::Pods => y!(Pod, false),
        Kind::Deployments => y!(Deployment, false),
        Kind::StatefulSets => y!(StatefulSet, false),
        Kind::DaemonSets => y!(DaemonSet, false),
        Kind::Jobs => y!(Job, false),
        Kind::CronJobs => y!(CronJob, false),
        Kind::Services => y!(Service, false),
        Kind::ConfigMaps => y!(ConfigMap, false),
        Kind::Secrets => y!(Secret, true),
        Kind::Events => y!(Event, false),
        Kind::Nodes => get_yaml(Api::<Node>::all(c.clone()), name, false).await,
        Kind::Namespaces => get_yaml(Api::<Namespace>::all(c.clone()), name, false).await,
    }
}

async fn delete(c: &Client, kind: Kind, name: &str, ns: &Option<String>) -> Result<()> {
    let dp = DeleteParams::default();
    macro_rules! d { ($t:ty) => { { api::<$t>(c, ns, true).delete(name, &dp).await?; } }; }
    match kind {
        Kind::Pods => d!(Pod), Kind::Deployments => d!(Deployment), Kind::StatefulSets => d!(StatefulSet),
        Kind::DaemonSets => d!(DaemonSet), Kind::Jobs => d!(Job), Kind::CronJobs => d!(CronJob),
        Kind::Services => d!(Service), Kind::ConfigMaps => d!(ConfigMap), Kind::Secrets => d!(Secret),
        Kind::Events => d!(Event),
        Kind::Nodes => { Api::<Node>::all(c.clone()).delete(name, &dp).await?; }
        Kind::Namespaces => { Api::<Namespace>::all(c.clone()).delete(name, &dp).await?; }
    }
    Ok(())
}

async fn make_client(ctx: &str) -> Result<Client> {
    let kc = Kubeconfig::read().context("cannot read kubeconfig")?;
    let cfg = Config::from_custom_kubeconfig(
        kc,
        &KubeConfigOptions { context: Some(ctx.to_string()), ..Default::default() },
    ).await?;
    Ok(Client::try_from(cfg)?)
}

pub fn spawn(tx: Sender<Event_>, ctx: eframe::egui::Context) -> tokio::sync::mpsc::UnboundedSender<Cmd> {
    let (ctx_tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Cmd>();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let mut client: Option<Client> = None;
            while let Some(cmd) = rx.recv().await {
                let send = |e: Event_| { let _ = tx.send(e); ctx.request_repaint(); };
                let res: Result<()> = async {
                    match cmd {
                        Cmd::LoadContexts => {
                            let kc = Kubeconfig::read()?;
                            let names = kc.contexts.iter().map(|c| c.name.clone()).collect();
                            send(Event_::Contexts(names, kc.current_context));
                        }
                        Cmd::Connect(name) => {
                            let c = make_client(&name).await?;
                            let nss = Api::<Namespace>::all(c.clone()).list(&ListParams::default()).await?;
                            send(Event_::Namespaces(nss.items.iter().map(|n| n.name_any()).collect()));
                            client = Some(c);
                            send(Event_::Connected(name));
                        }
                        other => {
                            let c = client.as_ref().context("not connected to a cluster")?;
                            match other {
                                Cmd::List { kind, namespace } => {
                                    send(Event_::Rows(kind, list(c, kind, &namespace).await?));
                                }
                                Cmd::Yaml { kind, name, namespace } => {
                                    send(Event_::Yaml(yaml(c, kind, &name, &namespace).await?));
                                }
                                Cmd::Logs { name, namespace, tail } => {
                                    let lp = LogParams { tail_lines: Some(tail), timestamps: true, ..Default::default() };
                                    let logs = Api::<Pod>::namespaced(c.clone(), &namespace).logs(&name, &lp).await?;
                                    send(Event_::Logs(logs));
                                }
                                Cmd::Delete { kind, name, namespace } => {
                                    delete(c, kind, &name, &namespace).await?;
                                    send(Event_::Info(format!("Deleted {name}")));
                                }
                                Cmd::Scale { name, namespace, replicas } => {
                                    let api = Api::<Deployment>::namespaced(c.clone(), &namespace);
                                    let patch = serde_json::json!({"spec": {"replicas": replicas}});
                                    api.patch_scale(&name, &kube::api::PatchParams::default(), &kube::api::Patch::Merge(&patch)).await?;
                                    send(Event_::Info(format!("Scaled {name} to {replicas}")));
                                }
                                _ => {}
                            }
                        }
                    }
                    Ok(())
                }.await;
                if let Err(e) = res { send(Event_::Error(format!("{e:#}"))); }
            }
        });
    });
    ctx_tx
}
