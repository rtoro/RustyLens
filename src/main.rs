mod backend;

use backend::{Cmd, Event_, Kind, Row};
use eframe::egui;
use egui_extras::{Column, TableBuilder};
use std::collections::HashMap;
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

#[derive(PartialEq)]
enum Tab { List, Yaml, Logs }

struct App {
    tx: tokio::sync::mpsc::UnboundedSender<Cmd>,
    rx: Receiver<Event_>,
    contexts: Vec<String>,
    current: Option<String>,
    namespaces: Vec<String>,
    namespace: Option<String>,
    kind: Kind,
    rows: HashMap<Kind, Vec<Row>>,
    filter: String,
    selected: Option<Row>,
    tab: Tab,
    yaml: String,
    logs: String,
    status: String,
    error: Option<String>,
    confirm_delete: bool,
    scale_to: i32,
    auto_refresh: bool,
    last_refresh: Instant,
}

impl App {
    fn new(cc: &eframe::CreationContext) -> Self {
        let (etx, rx) = channel();
        let tx = backend::spawn(etx, cc.egui_ctx.clone());
        let _ = tx.send(Cmd::LoadContexts);
        Self {
            tx, rx, contexts: vec![], current: None, namespaces: vec![], namespace: None,
            kind: Kind::Pods, rows: HashMap::new(), filter: String::new(), selected: None,
            tab: Tab::List, yaml: String::new(), logs: String::new(), status: "Select a cluster".into(),
            error: None, confirm_delete: false, scale_to: 1, auto_refresh: true,
            last_refresh: Instant::now(),
        }
    }

    fn refresh(&mut self) {
        if self.current.is_some() {
            let ns = if self.kind.namespaced() { self.namespace.clone() } else { None };
            let _ = self.tx.send(Cmd::List { kind: self.kind, namespace: ns });
            self.last_refresh = Instant::now();
        }
    }

    fn poll(&mut self) {
        while let Ok(ev) = self.rx.try_recv() {
            match ev {
                Event_::Contexts(c, cur) => {
                    self.contexts = c;
                    if let Some(cur) = cur { self.connect(cur); }
                }
                Event_::Connected(n) => { self.status = format!("Connected to {n}"); self.current = Some(n); self.refresh(); }
                Event_::Namespaces(n) => self.namespaces = n,
                Event_::Rows(k, r) => { self.rows.insert(k, r); }
                Event_::Yaml(y) => self.yaml = y,
                Event_::Logs(l) => self.logs = l,
                Event_::Info(i) => { self.status = i; self.refresh(); }
                Event_::Error(e) => self.error = Some(e),
            }
        }
    }

    fn connect(&mut self, ctx: String) {
        self.status = format!("Connecting to {ctx}…");
        self.rows.clear();
        self.selected = None;
        let _ = self.tx.send(Cmd::Connect(ctx));
    }

    fn select(&mut self, row: Row) {
        self.selected = Some(row.clone());
        self.yaml.clear();
        self.logs.clear();
        let _ = self.tx.send(Cmd::Yaml { kind: self.kind, name: row.name.clone(), namespace: row.namespace.clone() });
        if self.kind == Kind::Pods {
            let _ = self.tx.send(Cmd::Logs { name: row.name, namespace: row.namespace.unwrap_or_default(), tail: 500 });
        }
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _: &mut eframe::Frame) {
        self.poll();
        if self.auto_refresh && self.last_refresh.elapsed() > Duration::from_secs(5) { self.refresh(); }
        ctx.request_repaint_after(Duration::from_secs(1));

        egui::TopBottomPanel::top("top").show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.heading("RustyLens");
                ui.separator();
                let mut chosen = None;
                egui::ComboBox::from_id_salt("ctx")
                    .selected_text(self.current.clone().unwrap_or_else(|| "Cluster…".into()))
                    .show_ui(ui, |ui| for c in &self.contexts {
                        if ui.selectable_label(self.current.as_ref() == Some(c), c).clicked() { chosen = Some(c.clone()); }
                    });
                if let Some(c) = chosen { self.connect(c); }
                let mut changed = false;
                egui::ComboBox::from_id_salt("ns")
                    .selected_text(self.namespace.clone().unwrap_or_else(|| "All namespaces".into()))
                    .show_ui(ui, |ui| {
                        changed |= ui.selectable_value(&mut self.namespace, None, "All namespaces").changed();
                        for n in &self.namespaces {
                            changed |= ui.selectable_value(&mut self.namespace, Some(n.clone()), n).changed();
                        }
                    });
                if changed { self.refresh(); }
                ui.add(egui::TextEdit::singleline(&mut self.filter).hint_text("Filter…"));
                if ui.button("⟳").clicked() { self.refresh(); }
                ui.checkbox(&mut self.auto_refresh, "Auto");
            });
        });
        egui::TopBottomPanel::bottom("status").show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.label(&self.status);
                if let Some(e) = self.error.clone() {
                    ui.colored_label(egui::Color32::LIGHT_RED, e);
                    if ui.small_button("✖").clicked() { self.error = None; }
                }
            });
        });
        egui::SidePanel::left("nav").resizable(false).show(ctx, |ui| {
            ui.add_space(4.0);
            for &k in Kind::ALL {
                if ui.selectable_label(self.kind == k, k.label()).clicked() && self.kind != k {
                    self.kind = k;
                    self.selected = None;
                    self.refresh();
                }
            }
        });

        if let Some(sel) = self.selected.clone() {
            egui::SidePanel::right("detail").default_width(520.0).resizable(true).show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.strong(&sel.name);
                    if ui.button("Close").clicked() { self.selected = None; }
                });
                ui.horizontal(|ui| {
                    ui.selectable_value(&mut self.tab, Tab::Yaml, "YAML");
                    if self.kind == Kind::Pods {
                        ui.selectable_value(&mut self.tab, Tab::Logs, "Logs");
                        if ui.button("Reload logs").clicked() {
                            let _ = self.tx.send(Cmd::Logs { name: sel.name.clone(), namespace: sel.namespace.clone().unwrap_or_default(), tail: 500 });
                        }
                    }
                });
                ui.horizontal(|ui| {
                    if self.kind == Kind::Deployments {
                        ui.add(egui::DragValue::new(&mut self.scale_to).range(0..=1000));
                        if ui.button("Scale").clicked() {
                            let _ = self.tx.send(Cmd::Scale { name: sel.name.clone(), namespace: sel.namespace.clone().unwrap_or_default(), replicas: self.scale_to });
                        }
                    }
                    if ui.button("🗑 Delete").clicked() { self.confirm_delete = true; }
                });
                ui.separator();
                egui::ScrollArea::both().show(ui, |ui| {
                    let text = if self.tab == Tab::Logs && self.kind == Kind::Pods { &self.logs } else { &self.yaml };
                    ui.add(egui::Label::new(egui::RichText::new(text).monospace()).selectable(true));
                });
            });
            if self.confirm_delete {
                egui::Window::new("Confirm delete").collapsible(false).show(ctx, |ui| {
                    ui.label(format!("Delete {} {}?", self.kind.label(), sel.name));
                    ui.horizontal(|ui| {
                        if ui.button("Delete").clicked() {
                            let _ = self.tx.send(Cmd::Delete { kind: self.kind, name: sel.name.clone(), namespace: sel.namespace.clone() });
                            self.confirm_delete = false;
                            self.selected = None;
                        }
                        if ui.button("Cancel").clicked() { self.confirm_delete = false; }
                    });
                });
            }
        }

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading(self.kind.label());
            let filter = self.filter.to_lowercase();
            let rows: Vec<Row> = self.rows.get(&self.kind).map(|r| {
                r.iter().filter(|r| filter.is_empty() || r.cells.iter().any(|c| c.to_lowercase().contains(&filter))).cloned().collect()
            }).unwrap_or_default();
            let cols = self.kind.columns();
            let mut clicked = None;
            TableBuilder::new(ui)
                .striped(true)
                .sense(egui::Sense::click())
                .columns(Column::auto().at_least(60.0).clip(true), cols.len().saturating_sub(1))
                .column(Column::remainder().clip(true))
                .header(22.0, |mut h| for c in cols { h.col(|ui| { ui.strong(*c); }); })
                .body(|body| {
                    body.rows(20.0, rows.len(), |mut row| {
                        let r = &rows[row.index()];
                        row.set_selected(self.selected.as_ref().map(|s| s.name == r.name && s.namespace == r.namespace).unwrap_or(false));
                        for c in &r.cells { row.col(|ui| { ui.label(c); }); }
                        if row.response().clicked() { clicked = Some(r.clone()); }
                    });
                });
            if let Some(r) = clicked { self.select(r); }
        });
    }
}

fn main() -> eframe::Result {
    eframe::run_native(
        "RustyLens",
        eframe::NativeOptions {
            viewport: egui::ViewportBuilder::default().with_inner_size([1300.0, 800.0]).with_title("RustyLens"),
            ..Default::default()
        },
        Box::new(|cc| Ok(Box::new(App::new(cc)))),
    )
}
