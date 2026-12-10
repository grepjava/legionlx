//! [`plan`] against a simulated cluster: actions are applied as the store
//! would (versions, uids, generations), and agents move assigned tasks to
//! running and stopping tasks to shutdown.

use std::collections::BTreeMap;
use std::time::Duration;

use legion_api::node::{Availability, Capacity, NodeSpec, NodeState, NodeStatus, Taint};
use legion_api::quantity::{Bytes, Cpu};
use legion_api::service::{ServiceSpec, ServiceStatus, TaintEffect};
use legion_api::task::{DesiredState, TaskState, TaskStatus};
use legion_api::{Kind, Object, Spec};
use tokio::time::Instant;

use super::plan::{Action, CronJob, HISTORY, Job, Memory, Node, Service, Task, Volume};
use super::simulate::Sim;

/// The simulated cluster ([`Sim`]), with the checks the tests hold the
/// planner to: none of its writes is one the store would refuse.
struct World(Sim);

impl std::ops::Deref for World {
    type Target = Sim;
    fn deref(&self) -> &Sim {
        &self.0
    }
}

impl std::ops::DerefMut for World {
    fn deref_mut(&mut self) -> &mut Sim {
        &mut self.0
    }
}

impl World {
    fn new() -> Self {
        let mut sim = Sim::new(Instant::now());
        sim.jobs.wall = legion_api::clock::parse("2026-10-28T09:31:00Z").unwrap();
        World(sim)
    }

    fn node(&mut self, name: &str, labels: &[(&str, &str)]) {
        let mut o = Object::new(Kind::Node, "", name, serde_json::json!({}));
        o.metadata.labels = labels
            .iter()
            .map(|(k, v)| ((*k).into(), (*v).into()))
            .collect();
        o.metadata.version = self.next();
        self.nodes.push(Node {
            object: o,
            spec: NodeSpec::default(),
            status: NodeStatus {
                state: NodeState::Ready,
                allocatable: Capacity {
                    cpu: Cpu(4000),
                    memory: Bytes(8 << 30),
                },
                ..Default::default()
            },
        });
    }

    /// Records `pins` as the resolver would, for the Service's pod as it is.
    fn resolve(&mut self, service: &str, pins: &[(&str, &str)]) {
        let version = self.next();
        let s = self
            .services
            .iter_mut()
            .find(|s| s.object.metadata.name == service)
            .unwrap();
        let images = legion_api::image::ImageStatus {
            pod: crate::images::pod_hash(&s.spec.pod),
            resolved: pins
                .iter()
                .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
                .collect(),
            ..Default::default()
        };
        if !s.object.status.is_object() {
            s.object.status = serde_json::json!({});
        }
        s.object.status["images"] = serde_json::to_value(images).unwrap();
        s.object.metadata.version = version;
    }

    fn node_mut(&mut self, name: &str) -> &mut Node {
        self.nodes
            .iter_mut()
            .find(|n| n.object.metadata.name == name)
            .unwrap()
    }

    /// Where `node`'s drain stands: its phase, its reason, and each thing
    /// left as `Kind name reason`.
    fn drain(&self, node: &str) -> Option<(String, String, Vec<String>)> {
        let n = self
            .nodes
            .iter()
            .find(|n| n.object.metadata.name == node)
            .unwrap();
        let d = n.status.drain.as_ref()?;
        let phase = serde_json::to_value(d.phase).unwrap();
        Some((
            phase.as_str().unwrap().to_owned(),
            d.reason.clone(),
            d.remaining
                .iter()
                .map(|r| format!("{} {} {}", r.kind, r.name, r.reason))
                .collect(),
        ))
    }

    fn availability(&mut self, name: &str, a: Availability) {
        self.node_mut(name).spec.availability = a;
    }

    fn state(&mut self, name: &str, state: NodeState) {
        self.node_mut(name).status.state = state;
    }

    fn taint(&mut self, name: &str, key: &str, effect: TaintEffect) {
        self.node_mut(name).spec.taints.push(Taint {
            key: key.into(),
            value: String::new(),
            effect,
        });
    }

    /// Nodes of the running tasks of `service`, sorted.
    fn placed(&self, service: &str) -> Vec<String> {
        let mut v: Vec<String> = self
            .tasks
            .iter()
            .filter(|t| t.spec.service == service && t.status.state == TaskState::Running)
            .map(|t| t.spec.node.clone())
            .collect();
        v.sort();
        v
    }

    /// Creates or updates a service from a YAML spec, as an apply would.
    fn service(&mut self, name: &str, spec: &str) {
        let value: serde_json::Value = serde_yaml_ng::from_str(spec).unwrap();
        let mut spec: ServiceSpec = legion_api::parse(&value).unwrap();
        spec.admit().unwrap();
        let index = self.next();
        match self
            .services
            .iter_mut()
            .find(|s| s.object.metadata.name == name)
        {
            Some(s) => {
                if s.spec != spec {
                    s.object.metadata.generation += 1;
                }
                s.object.spec = serde_json::to_value(&spec).unwrap();
                s.object.metadata.version = index;
                s.spec = spec;
            }
            None => {
                let mut o = Object::new(
                    Kind::Service,
                    "shop",
                    name,
                    serde_json::to_value(&spec).unwrap(),
                );
                o.metadata.uid = format!("{index:016x}");
                o.metadata.version = index;
                o.metadata.generation = 1;
                self.services.push(Service {
                    object: o,
                    spec,
                    refused: Default::default(),
                    covered: false,
                    data_digest: String::new(),
                });
            }
        }
    }

    /// A Volume whose data is on `node`.
    fn volume(&mut self, name: &str, node: &str) {
        let mut o = Object::new(Kind::Volume, "shop", name, serde_json::json!({}));
        o.metadata.version = self.next();
        let status = legion_api::volume::VolumeStatus {
            node: node.into(),
            dataset: format!("tank/legion/volumes/shop/{name}"),
            migration: None,
            leftovers: Vec::new(),
            lost: String::new(),
            ..Default::default()
        };
        o.status = serde_json::to_value(&status).unwrap();
        self.volumes.insert(
            ("shop".into(), name.into()),
            Volume {
                object: o,
                spec: Default::default(),
                status,
            },
        );
    }

    /// A Volume of `spec`, held by `node` if not empty.
    fn volume_of(&mut self, name: &str, spec: serde_json::Value, node: &str) {
        self.volume(name, node);
        let v = self
            .volumes
            .get_mut(&("shop".to_owned(), name.to_owned()))
            .unwrap();
        v.spec = legion_api::parse(&spec).unwrap();
        v.object.spec = spec;
        v.status.dataset.clear();
        v.object.status = serde_json::to_value(&v.status).unwrap();
    }

    /// The leader's migrator, done with each migration's current phase.
    fn migrate(&mut self) {
        self.0.migrate();
    }

    /// The migration of a Volume: its node and phase.
    fn migration(&self, name: &str) -> Option<(String, legion_api::volume::MigrationPhase)> {
        let v = &self.volumes[&("shop".to_owned(), name.to_owned())];
        v.status.migration.as_ref().map(|m| (m.to.clone(), m.phase))
    }

    /// One pass, and the agents acting on it.
    fn step(&mut self) {
        let p = self.plan();
        self.apply(p.actions);
        self.agents();
    }

    /// Names of the tasks of `service` that are told to run, sorted.
    fn wanted(&self, service: &str) -> Vec<String> {
        let mut v: Vec<String> = self
            .tasks
            .iter()
            .filter(|t| {
                t.spec.service == service
                    && t.spec.desired_state == DesiredState::Running
                    && !t.status.state.is_terminal()
            })
            .map(|t| t.object.metadata.name.clone())
            .collect();
        v.sort();
        v
    }

    fn placed_task_on(&self, service: &str, node: &str) -> String {
        self.tasks
            .iter()
            .find(|t| t.spec.service == service && t.spec.node == node)
            .unwrap()
            .object
            .metadata
            .name
            .clone()
    }

    fn placed_task(&self, name: &str) -> &Task {
        self.tasks
            .iter()
            .find(|t| t.object.metadata.name == name)
            .unwrap_or_else(|| panic!("no task {name}: {:?}", self.tasks()))
    }

    fn delete_service(&mut self, name: &str) {
        self.services.retain(|s| s.object.metadata.name != name);
    }

    fn apply(&mut self, actions: Vec<Action>) {
        self.0.apply(actions);
        assert!(self.faults.is_empty(), "{:?}", self.faults);
    }

    /// Agents: assigned tasks start; stopping tasks stop. A node that is
    /// down does neither, and pending tasks are not sent to agents.
    fn agents(&mut self) -> bool {
        self.0.run_agents()
    }

    /// Plans and applies until nothing changes; returns the passes taken.
    fn settle(&mut self) -> usize {
        for pass in 1..100 {
            let p = self.plan();
            let acted = !p.actions.is_empty();
            self.apply(p.actions);
            if !self.agents() && !acted {
                return pass;
            }
        }
        panic!("did not settle");
    }

    fn fail(&mut self, name: &str) {
        let version = self.next();
        let t = self
            .tasks
            .iter_mut()
            .find(|t| t.object.metadata.name == name)
            .unwrap();
        t.status = TaskStatus {
            state: TaskState::Failed,
            message: "container exited with 1".into(),
            ..Default::default()
        };
        t.object.status = serde_json::to_value(&t.status).unwrap();
        t.object.metadata.version = version;
    }

    fn wake(&mut self) -> Option<Instant> {
        self.plan().wake
    }

    /// `name state node` of every task, sorted.
    fn tasks(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .tasks
            .iter()
            .map(|t| {
                format!(
                    "{} {} {}",
                    t.object.metadata.name,
                    t.status.state.as_str(),
                    t.spec.node
                )
            })
            .collect();
        v.sort();
        v
    }

    fn running(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .tasks
            .iter()
            .filter(|t| t.status.state == TaskState::Running)
            .map(|t| t.object.metadata.name.clone())
            .collect();
        v.sort();
        v
    }

    fn status(&self, name: &str) -> ServiceStatus {
        let s = self
            .services
            .iter()
            .find(|s| s.object.metadata.name == name)
            .unwrap();
        serde_json::from_value(s.object.status.clone()).unwrap()
    }
}

impl World {
    /// The service's update state and message.
    fn update(&self, name: &str) -> (String, String) {
        let u = self.status(name).update.expect("an update");
        (u.state.as_str().to_owned(), u.message)
    }

    /// Images of the running tasks of `service`, sorted.
    fn images(&self, service: &str) -> Vec<String> {
        let mut v: Vec<String> = self
            .tasks
            .iter()
            .filter(|t| t.spec.service == service && t.status.state == TaskState::Running)
            .map(|t| t.spec.pod.containers[0].image.clone())
            .collect();
        v.sort();
        v
    }

    /// The running task of `service` with `image`.
    fn running_with(&self, service: &str, image: &str) -> String {
        self.tasks
            .iter()
            .find(|t| {
                t.spec.service == service
                    && t.status.state == TaskState::Running
                    && t.spec.pod.containers[0].image == image
            })
            .unwrap()
            .object
            .metadata
            .name
            .clone()
    }
}

fn web(image: &str, update: &str) -> String {
    format!(
        "replicas: 2\npod: {{ containers: [{{ name: web, image: \"{image}\" }}], restartPolicy: {{ delay: 0s }} }}\nupdate: {{ {update} }}"
    )
}

/// Tasks run their images by the digests resolved for their pod, and none is
/// made before: an update waits for its own, its old tasks running meanwhile,
/// and scaling keeps the pins. A node that can't run pins leaves every task
/// as named.
#[test]
fn tasks_run_the_digests_resolved_for_their_pod() {
    let mut w = World::new();
    for n in ["a", "b"] {
        w.node(n, &[]);
        w.node_mut(n).status.image_pins = true;
    }
    let spec = |image: &str, replicas: u32| {
        web(image, "").replace("replicas: 2", &format!("replicas: {replicas}"))
    };
    let running = |w: &World| -> Vec<(String, Option<String>)> {
        let mut v: Vec<_> = w
            .tasks
            .iter()
            .filter(|t| t.status.state == TaskState::Running)
            .map(|t| {
                let image = t.spec.pod.containers[0].image.clone();
                let pin = t.spec.images.get(&image).cloned();
                (image, pin)
            })
            .collect();
        v.sort();
        v
    };
    let one = "docker.io/library/web@sha256:11";
    let two = "docker.io/library/web@sha256:22";

    w.service("web", &spec("web:1", 2));
    w.settle();
    assert_eq!(running(&w), [], "made before its images were resolved");
    w.resolve("web", &[("web:1", one)]);
    w.settle();
    let pinned =
        |image: &str, pin: &str, n: usize| vec![(image.to_owned(), Some(pin.to_owned())); n];
    assert_eq!(running(&w), pinned("web:1", one, 2));

    w.service("web", &spec("web:1", 3));
    w.settle();
    assert_eq!(running(&w), pinned("web:1", one, 3), "scaled");

    w.service("web", &spec("web:2", 3));
    for _ in 0..5 {
        w.now += Duration::from_secs(60);
        w.settle();
    }
    assert_eq!(
        running(&w),
        pinned("web:1", one, 3),
        "updated before its images"
    );
    w.resolve("web", &[("web:2", two)]);
    for _ in 0..10 {
        w.now += Duration::from_secs(60);
        w.settle();
    }
    assert_eq!(running(&w), pinned("web:2", two, 3));

    // Rolled back: nothing until the resolver has run, and it takes the
    // digests from before the update, whatever web:1 names now.
    w.service("web", &spec("web:1", 3));
    let rolled = {
        let s = &w.services[0];
        crate::images::rolled_back_to(&s.object, &crate::images::pod_hash(&s.spec.pod))
    };
    assert_eq!(
        rolled,
        Some(BTreeMap::from([("web:1".to_owned(), one.to_owned())]))
    );
    w.resolve("web", &[("web:1", one)]);
    for _ in 0..10 {
        w.now += Duration::from_secs(60);
        w.settle();
    }
    assert_eq!(running(&w), pinned("web:1", one, 3), "rolled back");

    w.node_mut("b").status.image_pins = false;
    w.service("web", &spec("web:1", 4));
    w.settle();
    let unpinned = running(&w)
        .into_iter()
        .filter(|(_, pin)| pin.is_none())
        .count();
    assert_eq!(unpinned, 1, "{:?}", running(&w));
}

/// A pod an `ImagePolicy` covers waits for the resolver's check though it
/// has nothing to resolve (a local image here, or one by digest), and
/// though a node can't run pins: its signature is never skipped.
#[test]
fn a_covered_pod_waits_for_its_signatures_to_be_checked() {
    let mut w = World::new();
    w.node("a", &[]);
    w.node_mut("a").status.image_pins = false;
    let running = |w: &World| {
        w.tasks
            .iter()
            .filter(|t| t.status.state == TaskState::Running)
            .count()
    };
    w.service("app", &web("localhost/app:1", ""));
    w.services[0].covered = true;
    for _ in 0..3 {
        w.now += Duration::from_secs(60);
        w.settle();
    }
    assert_eq!(running(&w), 0, "made before its signatures were checked");
    // Checked: the resolver writes the pod's images, nothing to pin.
    w.resolve("app", &[]);
    w.settle();
    assert_eq!(running(&w), 2);

    // The same pod, no policy covering it, runs at once.
    let mut w = World::new();
    w.node("a", &[]);
    w.service("app", &web("localhost/app:1", ""));
    w.settle();
    assert_eq!(running(&w), 2);
}

#[test]
fn updates_complete_after_the_monitor_window() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &web("web:1", ""));
    w.settle();
    assert!(w.status("web").update.is_none(), "creating is no update");

    w.service("web", &web("web:2", ""));
    w.settle();
    assert_eq!(w.images("web"), ["web:2", "web:2"]);
    assert_eq!(
        w.update("web").0,
        "updating",
        "still watching the new tasks"
    );
    let u = w.status("web").update.unwrap();
    assert_eq!(u.previous.pod.containers[0].image, "web:1");
    assert_eq!(w.wake(), Some(w.now + Duration::from_secs(5)));

    w.now += Duration::from_secs(5);
    w.settle();
    assert_eq!(w.update("web").0, "completed");

    // Other changes are no update.
    w.service("web", &web("web:2", "parallelism: 2"));
    w.settle();
    assert_eq!(w.update("web").0, "completed");
}

#[test]
fn delay_spaces_the_slots() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &web("web:1", "delay: 10s"));
    w.settle();
    w.service("web", &web("web:2", "delay: 10s"));
    w.settle();
    assert_eq!(w.images("web"), ["web:1", "web:2"]);
    w.now += Duration::from_secs(5);
    w.settle();
    assert_eq!(w.images("web"), ["web:1", "web:2"]);
    w.now += Duration::from_secs(5);
    w.settle();
    assert_eq!(w.images("web"), ["web:2", "web:2"]);
}

#[test]
fn a_failing_update_pauses() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &web("web:1", "delay: 10s"));
    w.settle();
    w.service("web", &web("web:2", "delay: 10s"));
    w.settle();
    let new = w.running_with("web", "web:2");
    w.fail(&new);
    w.settle();
    assert_eq!(
        w.update("web"),
        (
            "paused".to_owned(),
            format!("update paused: task {new} failed: container exited with 1")
        )
    );
    // The old task is left alone; the failed slot is retried as usual.
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.images("web"), ["web:1", "web:2"]);

    // A new spec starts a new update.
    w.service("web", &web("web:3", "delay: 10s"));
    w.settle();
    assert_eq!(w.update("web").0, "updating");
}

/// A task of the update that failed after its monitor window does not
/// stop the update, also once another leader takes over, which never saw
/// it run.
#[test]
fn a_new_leader_takes_no_old_failure_for_news() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &web("web:1", "delay: 60s"));
    w.settle();
    w.service("web", &web("web:2", "delay: 60s"));
    w.settle();
    let new = w.running_with("web", "web:2");
    w.now += Duration::from_secs(10);
    w.settle();
    w.fail(&new);
    w.settle();
    assert_eq!(w.update("web").0, "updating");
    w.memory = Memory::default();
    w.settle();
    assert_eq!(w.update("web").0, "updating", "{:?}", w.update("web"));
}

#[test]
fn a_failing_update_rolls_back() {
    let mut w = World::new();
    w.node("n1", &[]);
    let update = "delay: 10s, failureAction: rollback";
    w.service("web", &web("web:1", update));
    w.settle();
    w.service("web", &web("web:2", update));
    w.settle();
    // web-1-2 runs web:2; web-2-1 still runs web:1, for the delay.
    w.now += Duration::from_secs(10);
    w.settle();
    // web-1-2 failing now, past the monitor window, does not count.
    w.fail("web-1-2");
    w.settle();
    assert_eq!(w.update("web").0, "updating");
    w.now += Duration::from_secs(1);
    w.settle();
    assert_eq!(w.running(), ["web-1-3", "web-2-2"]);

    // web-2-2 failing within it does: the spec goes back and the tasks
    // follow.
    w.fail("web-2-2");
    w.settle();
    let s = w
        .services
        .iter()
        .find(|s| s.object.metadata.name == "web")
        .unwrap();
    assert_eq!(s.spec.pod.containers[0].image, "web:1");
    assert_eq!(
        w.update("web"),
        (
            "rolling-back".to_owned(),
            "rolled back: task web-2-2 failed: container exited with 1".to_owned()
        )
    );
    // The spec rolled back to spaces its slots too.
    for _ in 0..12 {
        w.now += Duration::from_secs(1);
        w.settle();
    }
    assert_eq!(w.images("web"), ["web:1", "web:1"]);
    w.now += Duration::from_secs(5);
    w.settle();
    assert_eq!(w.update("web").0, "rolled-back");
    assert_eq!(
        w.status("web").update.unwrap().previous.pod.containers[0].image,
        "web:2"
    );
}

#[test]
fn a_rollback_replaces_a_failed_task_whatever_the_restart_policy() {
    let mut w = World::new();
    w.node("n1", &[]);
    let spec = |image: &str| {
        format!(
            "pod: {{ containers: [{{ name: web, image: \"{image}\" }}], restartPolicy: {{ condition: none }} }}
update: {{ failureAction: rollback }}"
        )
    };
    w.service("web", &spec("web:1"));
    w.settle();
    w.service("web", &spec("web:2"));
    w.settle();
    w.fail("web-1-2");
    for _ in 0..15 {
        w.now += Duration::from_secs(1);
        w.settle();
    }
    assert_eq!(w.images("web"), ["web:1"]);
    assert_eq!(w.update("web").0, "rolled-back");
    // A task of the pod as it is now that fails stays failed.
    w.fail("web-1-3");
    w.now += Duration::from_secs(60);
    w.settle();
    assert!(w.running().is_empty());
}

#[test]
fn rollback_by_hand() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &web("web:1", ""));
    w.settle();
    w.service("web", &web("web:2", ""));
    w.settle();
    w.now += Duration::from_secs(5);
    w.settle();
    // As `legion rollback` does: apply the spec the update came from.
    let previous = w.status("web").update.unwrap().previous;
    w.service("web", &serde_json::to_string(&previous).unwrap());
    w.settle();
    assert_eq!(w.update("web").0, "rolling-back");
    assert_eq!(w.images("web"), ["web:1", "web:1"]);
    w.now += Duration::from_secs(5);
    w.settle();
    assert_eq!(w.update("web").0, "rolled-back");
}

const POD: &str = "pod: { containers: [{ name: web, image: \"web:1\" }] }";

#[test]
fn replicated_scale_up_and_down() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &format!("replicas: 3\n{POD}"));
    w.settle();
    assert_eq!(
        w.tasks(),
        [
            "web-1-1 running n1",
            "web-2-1 running n1",
            "web-3-1 running n1"
        ]
    );
    let st = w.status("web");
    assert_eq!(
        (st.desired, st.running, st.ready, st.observed_generation),
        (3, 3, 3, 1)
    );

    w.service("web", &format!("replicas: 1\n{POD}"));
    w.settle();
    assert_eq!(
        w.tasks(),
        ["web-1-1 running n1"],
        "removed slots leave no history"
    );
    assert_eq!(w.status("web").desired, 1);
}

/// The Linux images a Service's running tasks say they run are on its
/// status, each with the native recipe in its stead; none once they stop.
#[test]
fn a_service_says_which_linux_images_it_runs() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &format!("replicas: 2\n{POD}"));
    w.settle();
    assert!(w.status("web").linux_images.is_empty());
    let version = w.next();
    let t = w
        .tasks
        .iter_mut()
        .find(|t| t.object.metadata.name == "web-1-1")
        .unwrap();
    t.status.linux_images = ["postgres:17-alpine".to_owned(), "alpine:3".to_owned()].into();
    t.object.status = serde_json::to_value(&t.status).unwrap();
    t.object.metadata.version = version;
    w.settle();
    assert_eq!(
        w.status("web").linux_images,
        [
            ("alpine:3".to_owned(), String::new()),
            ("postgres:17-alpine".to_owned(), "postgres".to_owned()),
        ]
        .into()
    );
    w.service("web", &format!("replicas: 1\n{POD}"));
    w.settle();
    let left = w.tasks();
    assert_eq!(left, ["web-1-1 running n1"]);
    w.service("web", &format!("replicas: 0\n{POD}"));
    w.settle();
    assert!(
        w.status("web").linux_images.is_empty(),
        "no running task, nothing said"
    );
}

#[test]
fn failed_tasks_are_replaced_after_a_backoff() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &format!("replicas: 1\n{POD}"));
    w.settle();

    w.fail("web-1-1");
    w.settle();
    assert!(w.running().is_empty(), "not replaced at once");
    let wake = w.wake().expect("a wake-up is planned");
    assert_eq!(wake - w.now, Duration::from_secs(5), "the restart delay");

    w.now = wake;
    w.settle();
    assert_eq!(w.tasks(), ["web-1-1 failed n1", "web-1-2 running n1"]);

    // A second failure in a row doubles the wait.
    w.fail("web-1-2");
    w.settle();
    assert_eq!(w.wake().unwrap() - w.now, Duration::from_secs(10));
}

#[test]
fn deleted_tasks_leave_their_names_unused() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &format!("replicas: 1\n{POD}"));
    w.settle();
    // An operator deletes the slot's only task.
    w.tasks.retain(|t| t.object.metadata.name != "web-1-1");
    w.settle();
    assert_eq!(w.tasks(), ["web-1-2 running n1"]);
    assert_eq!(w.status("web").last_tasks["1"], 2);
}

#[test]
fn history_is_bounded() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service(
        "web",
        "replicas: 1\npod: { containers: [{ name: web, image: \"web:1\" }], restartPolicy: { delay: 0s } }",
    );
    w.settle();
    for n in 1..=8 {
        w.fail(&format!("web-1-{n}"));
        w.settle();
        w.now += Duration::from_secs(120);
        w.settle();
    }
    let failed = w.tasks().iter().filter(|t| t.contains("failed")).count();
    assert_eq!(failed, HISTORY);
    assert_eq!(w.running(), ["web-1-9"]);
}

#[test]
fn no_replacement_when_the_policy_says_none() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("job", "replicas: 1\npod: { containers: [{ name: j, image: \"j:1\" }], restartPolicy: { condition: none } }");
    w.settle();
    w.fail("job-1-1");
    w.now += Duration::from_secs(600);
    w.settle();
    assert_eq!(w.tasks(), ["job-1-1 failed n1"]);
    assert!(w.wake().is_none());
}

/// A task that completed under a policy that keeps it so still runs a new
/// pod: an update is not a restart.
#[test]
fn an_update_reaches_a_slot_whose_task_completed() {
    for condition in ["on-failure", "none"] {
        let mut w = World::new();
        w.node("n1", &[]);
        let spec = |image: &str| {
            format!(
                "replicas: 2\npod: {{ containers: [{{ name: web, image: \"{image}\" }}], restartPolicy: {{ condition: {condition}, delay: 0s }} }}"
            )
        };
        w.service("web", &spec("web:1"));
        w.settle();
        w.end("web-1-1", TaskState::Complete);
        w.settle();
        assert_eq!(
            w.images("web"),
            ["web:1"],
            "{condition}: completed stays so"
        );

        w.service("web", &spec("web:2"));
        w.now += Duration::from_secs(60);
        w.settle();
        w.now += Duration::from_secs(60);
        w.settle();
        assert_eq!(w.images("web"), ["web:2", "web:2"], "{condition}");
    }
}

/// A new task that failed for good under `none` is not under way: with
/// `failureAction: continue` the update goes on to the other slots.
#[test]
fn a_new_task_failed_for_good_does_not_hold_the_update() {
    let mut w = World::new();
    w.node("n1", &[]);
    let spec = |image: &str| {
        format!(
            "replicas: 2\npod: {{ containers: [{{ name: web, image: \"{image}\" }}], restartPolicy: {{ condition: none }} }}\nupdate: {{ failureAction: continue, delay: 10s }}"
        )
    };
    w.service("web", &spec("web:1"));
    w.settle();
    w.service("web", &spec("web:2"));
    w.settle();
    assert_eq!(w.images("web"), ["web:1", "web:2"], "one slot at a time");
    let new = w.running_with("web", "web:2");
    w.fail(&new);
    for _ in 0..3 {
        w.now += Duration::from_secs(60);
        w.settle();
    }
    assert_eq!(w.images("web"), ["web:2"], "the other slot updated");
}

#[test]
fn rolling_update_stop_first() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &format!("replicas: 3\n{POD}"));
    w.settle();
    w.agents = false;
    w.service(
        "web",
        "replicas: 3\npod: { containers: [{ name: web, image: \"web:2\" }] }",
    );
    // One slot at a time: the first pass stops one old task only.
    let p = w.plan();
    let stops = p
        .actions
        .iter()
        .filter(|a| matches!(a, Action::Update(o, _) if o.kind == Kind::Task))
        .count();
    assert_eq!(stops, 1);
    w.agents = true;
    w.settle();
    assert_eq!(w.running(), ["web-1-2", "web-2-2", "web-3-2"]);
    assert!(
        w.tasks
            .iter()
            .filter(|t| t.status.state == TaskState::Running)
            .all(|t| {
                t.spec.service_generation == 2 && t.spec.pod.containers[0].image == "web:2"
            })
    );
    assert_eq!(w.status("web").observed_generation, 2);
}

#[test]
fn rolling_update_start_first() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service(
        "web",
        &format!("replicas: 1\n{POD}\nupdate: {{ order: start-first }}"),
    );
    w.settle();
    w.agents = false;
    w.service("web", "replicas: 1\npod: { containers: [{ name: web, image: \"web:2\" }] }\nupdate: { order: start-first }");
    let p = w.plan();
    w.apply(p.actions);
    // The new task exists while the old one still runs.
    assert_eq!(w.tasks(), ["web-1-1 running n1", "web-1-2 assigned n1"]);
    w.agents = true;
    w.settle();
    assert_eq!(w.tasks(), ["web-1-1 shutdown n1", "web-1-2 running n1"]);
}

#[test]
fn global_follows_nodes() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[("disk", "ssd")]);
    w.service(
        "agent",
        "mode: global\npod: { containers: [{ name: a, image: \"a:1\" }] }",
    );
    w.settle();
    assert_eq!(
        w.tasks(),
        ["agent-n1-1 running n1", "agent-n2-1 running n2"]
    );

    w.node("n3", &[]);
    w.settle();
    assert_eq!(w.running().len(), 3);

    // Paused keeps its task; drained loses it.
    w.availability("n1", Availability::Pause);
    w.availability("n3", Availability::Drain);
    w.settle();
    assert_eq!(w.running(), ["agent-n1-1", "agent-n2-1"]);
    assert_eq!(w.status("agent").desired, 1, "only n2 is eligible");

    // Constraints narrow the nodes.
    w.service(
        "ssd",
        "mode: global\npod: { containers: [{ name: a, image: \"a:1\" }] }\nplacement: { constraints: [\"node.labels.disk == ssd\"] }",
    );
    w.settle();
    assert!(w.tasks().contains(&"ssd-n2-1 running n2".to_owned()));
    assert!(!w.tasks().iter().any(|t| t.starts_with("ssd-n1")));

    // So does the Linux ABI.
    w.node_mut("n2").status.platform.linux = true;
    w.service(
        "linux",
        "mode: global
pod: { containers: [{ name: a, image: \"a:1\" }] }
placement: { constraints: [\"node.platform.linux == true\"] }",
    );
    w.settle();
    assert!(w.tasks().contains(&"linux-n2-1 running n2".to_owned()));
    assert!(
        !w.tasks()
            .iter()
            .any(|t| t.starts_with("linux-n1") || t.starts_with("linux-n3"))
    );
    w.service(
        "native",
        "mode: global
pod: { containers: [{ name: a, image: \"a:1\" }] }
placement: { constraints: [\"node.platform.linux == false\"] }",
    );
    w.settle();
    assert!(
        !w.tasks().iter().any(|t| t.starts_with("native-")),
        "n2 runs Linux"
    );
}

#[test]
fn spread_preferences_balance_over_label_values() {
    let mut w = World::new();
    w.node("n1", &[("zone", "a"), ("rack", "1")]);
    w.node("n2", &[("zone", "a"), ("rack", "1")]);
    w.node("n3", &[("zone", "a"), ("rack", "2")]);
    w.node("n4", &[("zone", "b"), ("rack", "1")]);
    w.node("n5", &[]);
    let spread = "placement: { preferences: [{ spread: node.labels.zone }] }";
    w.service("web", &format!("replicas: 3\n{POD}\n{spread}"));
    w.settle();
    let zones = |w: &World, service: &str| {
        let mut per: BTreeMap<&str, usize> = BTreeMap::new();
        for n in w.placed(service) {
            let zone = match n.as_str() {
                "n1" | "n2" | "n3" => "a",
                "n4" => "b",
                _ => "-",
            };
            *per.entry(zone).or_default() += 1;
        }
        per
    };
    // Nodes without the label are one more value: one task each.
    assert_eq!(zones(&w, "web"), [("-", 1), ("a", 1), ("b", 1)].into());

    // Scaled up, the zones stay even, though zone a has three nodes.
    w.service("web", &format!("replicas: 6\n{POD}\n{spread}"));
    w.settle();
    assert_eq!(zones(&w, "web"), [("-", 2), ("a", 2), ("b", 2)].into());
    let placed = w.placed("web");
    assert_eq!(
        placed.iter().filter(|n| *n == "n4").count(),
        2,
        "zone b is n4 alone: {placed:?}"
    );

    // A second preference spreads within each value of the first: zone a's
    // two tasks go to racks 1 and 2.
    let racks =
        "placement: { preferences: [{ spread: node.labels.zone }, { spread: node.labels.rack }] }";
    w.service("api", &format!("replicas: 6\n{POD}\n{racks}"));
    w.settle();
    assert_eq!(zones(&w, "api"), [("-", 2), ("a", 2), ("b", 2)].into());
    let placed = w.placed("api");
    assert_eq!(
        placed.iter().filter(|n| *n == "n3").count(),
        1,
        "rack 2 of zone a: {placed:?}"
    );

    // Without preferences, tasks spread over nodes.
    w.service("db", &format!("replicas: 5\n{POD}"));
    w.settle();
    assert_eq!(w.placed("db"), ["n1", "n2", "n3", "n4", "n5"]);
}

#[test]
fn draining_moves_replicated_tasks() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("web", &format!("replicas: 2\n{POD}"));
    w.settle();
    // Spread: one per node.
    let nodes: Vec<&str> = w.tasks.iter().map(|t| t.spec.node.as_str()).collect();
    assert!(nodes.contains(&"n1") && nodes.contains(&"n2"), "{nodes:?}");

    w.availability("n1", Availability::Drain);
    w.settle();
    let running: Vec<&Task> = w
        .tasks
        .iter()
        .filter(|t| t.status.state == TaskState::Running)
        .collect();
    assert_eq!(running.len(), 2);
    assert!(running.iter().all(|t| t.spec.node == "n2"));
}

/// A drain says where it stands (PLAN.md, phase 5): what still runs, what
/// is stopping, and completed only once nothing does; blocked while the
/// node can't be heard, or a task orphaned there isn't seen to stop.
#[test]
fn a_drain_says_what_is_left() {
    let mut w = World::new();
    for n in ["n1", "n2", "n3"] {
        w.node(n, &[]);
    }
    w.service(
        "web",
        &format!(
            "replicas: 3
{POD}"
        ),
    );
    w.settle();
    assert_eq!(w.drain("n2"), None);
    let on_n2 = w.placed_task_on("web", "n2");

    // Told to stop, the task is stopping until its agent says it stopped.
    w.availability("n2", Availability::Drain);
    w.agents = false;
    w.step();
    w.step();
    assert_eq!(
        w.drain("n2"),
        Some((
            "draining".into(),
            String::new(),
            vec![format!("Task {on_n2} stopping")]
        ))
    );
    w.agents = true;
    w.settle();
    assert_eq!(
        w.drain("n2"),
        Some(("completed".into(), String::new(), vec![]))
    );

    // Back to active, the drain is gone.
    w.availability("n2", Availability::Active);
    w.settle();
    assert_eq!(w.drain("n2"), None);

    // A node lost while draining blocks it: what it runs is unknown, and
    // stays so once back until it says its orphaned task stopped.
    w.settle();
    let on_n3 = w.placed_task_on("web", "n3");
    w.agents = false;
    w.state("n3", NodeState::Down);
    w.availability("n3", Availability::Drain);
    w.step();
    w.step();
    assert_eq!(
        w.drain("n3"),
        Some((
            "blocked".into(),
            "unreachable".into(),
            vec![format!("Task {on_n3} unconfirmed")]
        ))
    );
    w.state("n3", NodeState::Ready);
    w.step();
    assert_eq!(
        w.drain("n3"),
        Some((
            "blocked".into(),
            "unconfirmed".into(),
            vec![format!("Task {on_n3} unconfirmed")]
        ))
    );
    w.agents = true;
    w.end(&on_n3, TaskState::Shutdown);
    w.settle();
    assert_eq!(
        w.drain("n3"),
        Some(("completed".into(), String::new(), vec![]))
    );
}

#[test]
fn tasks_of_a_lost_node_move() {
    let mut w = World::new();
    for n in ["n1", "n2", "n3"] {
        w.node(n, &[]);
    }
    w.service("web", &format!("replicas: 3\n{POD}"));
    w.service(
        "agent",
        "mode: global\npod: { containers: [{ name: a, image: \"a:1\" }] }",
    );
    w.settle();
    assert_eq!(w.placed("web"), ["n1", "n2", "n3"]);
    let lost = w
        .tasks
        .iter()
        .find(|t| t.spec.service == "web" && t.spec.node == "n2")
        .unwrap()
        .object
        .metadata
        .name
        .clone();

    w.state("n2", NodeState::Down);
    w.settle();
    // The lost task is orphaned and told to stop, so the node removes its
    // pod if it comes back; its slot runs elsewhere at once.
    let old = w
        .tasks
        .iter()
        .find(|t| t.object.metadata.name == lost)
        .unwrap();
    assert_eq!(old.status.state, TaskState::Orphaned);
    assert_eq!(old.status.message, "node n2 is down");
    assert_eq!(old.spec.desired_state, DesiredState::Shutdown);
    assert_eq!(w.placed("web").len(), 3);
    assert!(!w.placed("web").contains(&"n2".to_owned()));
    assert_eq!(w.status("web").running, 3);
    // The global task goes with its node.
    assert_eq!(w.placed("agent"), ["n1", "n3"]);
    assert!(!w.tasks().iter().any(|t| t.starts_with("agent-n2")));

    // Back: the global task returns under a new name; web stays put.
    w.state("n2", NodeState::Ready);
    w.settle();
    assert_eq!(w.placed("agent"), ["n1", "n2", "n3"]);
    assert!(w.tasks().contains(&"agent-n2-2 running n2".to_owned()));
    assert!(!w.placed("web").contains(&"n2".to_owned()));
}

/// A node back from a split reports its orphaned task running until it has
/// stopped it (docs/PARTITIONS.md): the task stays told to stop, and its
/// replacement runs on, counted once.
#[test]
fn an_orphan_reported_running_by_its_returning_node_displaces_nothing() {
    let mut w = World::new();
    for n in ["n1", "n2", "n3"] {
        w.node(n, &[]);
    }
    w.service(
        "web",
        &format!(
            "replicas: 3
{POD}"
        ),
    );
    w.settle();
    let lost = w.placed_task_on("web", "n2");
    w.state("n2", NodeState::Down);
    w.settle();
    let replaced = w.running();
    assert!(!replaced.contains(&lost), "{replaced:?}");
    assert_eq!(replaced.len(), 3);

    w.state("n2", NodeState::Ready);
    w.end(&lost, TaskState::Running);
    w.agents = false;
    w.step();
    let old = w.placed_task(&lost);
    assert_eq!(old.spec.desired_state, DesiredState::Shutdown);
    let mut both = replaced.clone();
    both.push(lost.clone());
    both.sort();
    assert_eq!(w.running(), both);
    assert_eq!(w.status("web").running, 3);

    w.agents = true;
    w.settle();
    assert_eq!(w.running(), replaced);
    assert!(w.tasks().contains(&format!("{lost} shutdown n2")));
}

/// A pod that must not run twice is replaced only once its node's agent,
/// cut off, has surely stopped it: its stop grace period and a margin
/// after it was orphaned.
#[test]
fn a_task_that_must_not_run_twice_is_replaced_after_its_node_stopped_it() {
    let mut w = World::new();
    for n in ["n1", "n2", "n3"] {
        w.node(n, &[]);
    }
    w.service(
        "web",
        &format!(
            "replicas: 3
{}",
            POD.replace("pod: {", "pod: { onPartition: stop, stopGracePeriod: 3s,")
        ),
    );
    w.settle();
    let lost = w.placed_task_on("web", "n2");
    w.state("n2", NodeState::Down);
    w.settle();
    assert_eq!(w.placed_task(&lost).status.state, TaskState::Orphaned);
    assert_eq!(w.running().len(), 2);
    // 3 s of grace and 5 of margin.
    w.now += Duration::from_secs(7);
    w.settle();
    assert_eq!(w.running().len(), 2);
    w.now += Duration::from_secs(1);
    w.settle();
    assert_eq!(w.running().len(), 3);
    assert!(!w.placed("web").contains(&"n2".to_owned()));
}

#[test]
fn tasks_of_a_removed_node_move() {
    let mut w = World::new();
    for n in ["n1", "n2"] {
        w.node(n, &[]);
    }
    w.service("web", &format!("replicas: 2\n{POD}"));
    w.settle();
    assert_eq!(w.placed("web"), ["n1", "n2"]);

    // Ready when removed: nothing will hear from it again, so its task
    // is lost as on a node that is down.
    w.nodes.retain(|n| n.object.metadata.name != "n2");
    w.settle();
    let old = w.tasks.iter().find(|t| t.spec.node == "n2").unwrap();
    assert_eq!(old.status.state, TaskState::Orphaned);
    assert_eq!(old.status.message, "node n2 was removed");
    assert_eq!(w.placed("web"), ["n1", "n1"]);
}

#[test]
fn lost_tasks_are_replaced_whatever_the_restart_policy() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("job", "replicas: 1\npod: { containers: [{ name: j, image: \"j:1\" }], restartPolicy: { condition: none } }");
    w.settle();
    let first = w.placed("job")[0].clone();
    w.state(&first, NodeState::Down);
    w.settle();
    assert_eq!(w.placed("job").len(), 1);
    assert_ne!(w.placed("job")[0], first);
    assert!(w.wake().is_none(), "no backoff");
}

#[test]
fn taints_keep_tasks_off() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.taint("n2", "dedicated", TaintEffect::NoSchedule);
    w.service("web", &format!("replicas: 2\n{POD}"));
    w.service(
        "db",
        &format!("replicas: 2\n{POD}\nplacement: {{ tolerations: [{{ key: dedicated }}] }}"),
    );
    w.settle();
    assert_eq!(w.placed("web"), ["n1", "n1"]);
    assert_eq!(w.placed("db"), ["n1", "n2"]);

    // PreferNoSchedule: a last choice, yet used when nothing else fits.
    w.node("n3", &[]);
    w.taint("n3", "spare", TaintEffect::PreferNoSchedule);
    w.service("cache", &format!("replicas: 1\n{POD}"));
    w.settle();
    assert_eq!(w.placed("cache"), ["n1"]);
    w.availability("n1", Availability::Drain);
    w.settle();
    assert_eq!(w.placed("cache"), ["n3"]);
    assert_eq!(w.placed("web"), ["n3", "n3"]);

    // NoExecute moves running tasks that do not tolerate it.
    w.availability("n1", Availability::Active);
    w.taint("n3", "broken", TaintEffect::NoExecute);
    w.settle();
    assert_eq!(w.placed("web"), ["n1", "n1"]);
    assert_eq!(w.placed("cache"), ["n1"]);
    let db = w.tasks.iter().find(|t| t.spec.service == "db").unwrap();
    assert_eq!(db.status.message, "");

    // An untolerated taint of any effect but PreferNoSchedule is reported.
    w.service(
        "only",
        &format!("replicas: 1\n{POD}\nplacement: {{ constraints: [\"node.name == n3\"] }}"),
    );
    w.settle();
    let only = w.tasks.iter().find(|t| t.spec.service == "only").unwrap();
    assert_eq!(
        only.status.message,
        "no node can run it: 1 constraints, 2 taints"
    );
}

#[test]
fn limited_pods_go_where_limits_hold() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node_mut("n1").status.platform.no_limits = true;
    w.service(
        "capped",
        "mode: global\npod: { containers: [{ name: a, image: \"a:1\", resources: { limits: { memory: 64Mi } } }] }",
    );
    w.service("free", &format!("mode: global\n{POD}"));
    w.settle();
    assert_eq!(w.placed("capped"), ["n2"]);
    assert_eq!(w.placed("free"), ["n1", "n2"]);

    // With no node where they hold, it waits and says why.
    w.service(
        "one",
        "replicas: 1\npod: { containers: [{ name: a, image: \"a:1\", resources: { limits: { cpu: 500m } } }] }",
    );
    w.availability("n2", Availability::Pause);
    w.settle();
    assert!(w.placed("one").is_empty());
    let pending = w
        .tasks
        .iter()
        .find(|t| t.status.state == TaskState::Pending)
        .unwrap();
    assert_eq!(
        pending.status.message,
        "no node can run it: 1 no limits (cgroups v2), 1 not active"
    );
}

#[test]
fn a_host_lacking_what_it_requires_takes_no_new_tasks() {
    use legion_api::node::HostLack;
    let lack = |id: &str, need: &str| HostLack {
        id: id.to_owned(),
        need: need.to_owned(),
        state: "unmet".to_owned(),
        detail: "wanting".to_owned(),
        remedy: None,
    };
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("web", &format!("replicas: 2\n{POD}"));
    w.settle();
    assert_eq!(w.placed("web"), ["n1", "n2"]);

    // What runs there stays; new tasks go elsewhere.
    w.node_mut("n1").status.lacks = vec![lack("pf.anchors", "required")];
    w.service("api", &format!("mode: global\n{POD}"));
    w.settle();
    assert_eq!(w.placed("web"), ["n1", "n2"]);
    assert_eq!(w.placed("api"), ["n2"]);

    // An advised check warns, unless the node's spec requires it.
    w.node_mut("n1").status.lacks = vec![lack("forwarding", "advised")];
    w.settle();
    assert_eq!(w.placed("api"), ["n1", "n2"]);
    w.node_mut("n2").status.lacks = vec![lack("forwarding", "advised")];
    w.node_mut("n2").spec.require = vec!["forwarding".to_owned()];
    w.service(
        "one",
        &format!("replicas: 1\nplacement: {{ constraints: [\"node.name == n2\"] }}\n{POD}"),
    );
    w.settle();
    assert!(w.placed("one").is_empty());
    let pending = w.tasks.iter().find(|t| t.spec.service == "one").unwrap();
    assert_eq!(
        pending.status.message,
        "no node can run it: 1 constraints, 1 the host lacks what it requires (legion doctor)"
    );

    // Put right, it takes them.
    w.node_mut("n2").status.lacks.clear();
    w.settle();
    assert_eq!(w.placed("one"), ["n2"]);
}

#[test]
fn tasks_go_where_their_volume_is() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.volume("pgdata", "n2");
    w.service(
        "db",
        "replicas: 1\npod: { containers: [{ name: db, image: \"pg:17\" }], volumes: [{ name: data, volume: { name: pgdata } }] }",
    );
    w.settle();
    assert_eq!(w.placed("db"), ["n2"]);
    let old = w.placed_task_on("db", "n2");

    // Its node lost, it waits for it.
    w.state("n2", NodeState::Down);
    w.settle();
    assert!(w.placed("db").is_empty());
    let pending = w
        .tasks
        .iter()
        .find(|t| t.status.state == TaskState::Pending)
        .unwrap();
    assert_eq!(
        pending.status.message,
        "no node can run it: 1 not ready, 1 volume on another node"
    );
    // Back, the node may still run the old pod on the volume: the next
    // waits until the node says it stopped.
    w.state("n2", NodeState::Ready);
    w.settle();
    assert!(w.placed("db").is_empty());
    let pending = w
        .tasks
        .iter()
        .find(|t| t.status.state == TaskState::Pending)
        .unwrap();
    assert_eq!(
        pending.status.message,
        "no node can run it: 1 volume held by an orphaned task, 1 volume on another node"
    );
    w.end(&old, TaskState::Shutdown);
    w.settle();
    assert_eq!(w.placed("db"), ["n2"]);
}

#[test]
fn network_volumes_place_by_their_access() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    // NFS: anywhere, held by no node.
    w.volume_of(
        "files",
        serde_json::json!({ "driver": "nfs", "nfs": { "server": "files.lan", "path": "/x" } }),
        "",
    );
    w.service(
        "web",
        "replicas: 2
pod: { containers: [{ name: web, image: \"web:1\" }], volumes: [{ name: f, volume: { name: files } }] }",
    );
    // iSCSI: where it is held, while it is.
    w.volume_of(
        "block",
        serde_json::json!({ "driver": "iscsi", "iscsi": { "portal": "a", "target": "iqn.x" } }),
        "n2",
    );
    w.service(
        "db",
        "replicas: 1
pod: { containers: [{ name: db, image: \"pg:17\" }], volumes: [{ name: data, volume: { name: block } }] }",
    );
    w.settle();
    let mut web = w.placed("web");
    web.sort();
    assert_eq!(web, ["n1", "n2"]);
    assert_eq!(w.placed("db"), ["n2"]);
    // A drain neither waits for a copy nor moves it: the task stops, and
    // its next one waits for n2 to let go.
    w.availability("n2", Availability::Drain);
    w.settle();
    assert!(w.placed("db").is_empty());
    assert_eq!(w.volume_node("block"), "n2");
    assert!(
        w.volumes[&("shop".to_owned(), "block".to_owned())]
            .status
            .migration
            .is_none()
    );
    // Once it has, the task goes to n1.
    w.volume_of(
        "block",
        serde_json::json!({ "driver": "iscsi", "iscsi": { "portal": "a", "target": "iqn.x" } }),
        "",
    );
    w.settle();
    assert_eq!(w.placed("db"), ["n1"]);
    // A removed node lets go of what it held.
    w.volume_of(
        "held",
        serde_json::json!({ "driver": "iscsi", "iscsi": { "portal": "a", "target": "iqn.y" } }),
        "n3",
    );
    w.settle();
    assert_eq!(w.volume_node("held"), "");
}

#[test]
fn requests_past_any_sum_fit_nowhere() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service(
        "small",
        "replicas: 1
pod: { containers: [{ name: s, image: \"s:1\", resources: { requests: { memory: \"1\" } } }] }",
    );
    w.settle();
    w.service(
        "huge",
        "replicas: 1
pod: { containers: [{ name: h, image: \"h:1\", resources: { requests: { memory: \"18446744073709551615\" } } }] }",
    );
    w.settle();
    let huge = w.tasks.iter().find(|t| t.spec.service == "huge").unwrap();
    assert_eq!(huge.status.state, TaskState::Pending);
    assert_eq!(
        huge.status.message,
        "no node can run it: 1 insufficient resources"
    );
}

#[test]
fn placement_reports_why_a_task_cannot_run() {
    let mut w = World::new();
    w.node("n1", &[("disk", "hdd")]);
    w.service(
        "db",
        "replicas: 1\npod: { containers: [{ name: db, image: \"pg:17\" }] }\nplacement: { constraints: [\"node.labels.disk == ssd\"] }",
    );
    w.settle();
    let t = &w.tasks[0];
    assert_eq!(t.status.state, TaskState::Pending);
    assert_eq!(t.status.message, "no node can run it: 1 constraints");

    // Requests must fit what the node can give.
    w.service(
        "big",
        "replicas: 1\npod: { containers: [{ name: b, image: \"b:1\", resources: { requests: { memory: 16Gi } } }] }",
    );
    w.settle();
    let big = w.tasks.iter().find(|t| t.spec.service == "big").unwrap();
    assert_eq!(
        big.status.message,
        "no node can run it: 1 insufficient resources"
    );

    // A suitable node appears: the pending task is placed on it.
    w.node("n2", &[("disk", "ssd")]);
    w.settle();
    let db = w.tasks.iter().find(|t| t.spec.service == "db").unwrap();
    assert_eq!(
        (db.status.state, db.spec.node.as_str()),
        (TaskState::Running, "n2")
    );
}

#[test]
fn deleting_a_service_removes_its_tasks() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &format!("replicas: 2\n{POD}"));
    w.settle();
    w.delete_service("web");
    w.settle();
    assert!(w.tasks.is_empty());
}

/// A service deleted and created again while its old tasks still stop
/// waits for them: their names stay taken, and a stateful one's data is
/// theirs until they let go.
#[test]
fn a_service_created_again_waits_for_its_old_tasks() {
    for spec in [
        STATEFUL.replace("replicas: 3", "replicas: 1"),
        format!("replicas: 1\n{POD}"),
    ] {
        let mut w = World::new();
        w.node("n1", &[]);
        w.service("db", &spec);
        w.settle();
        let old = w.running();
        assert_eq!(old.len(), 1);
        w.agents = false;
        w.delete_service("db");
        w.settle();
        w.service("db", &spec);
        w.settle();
        assert_eq!(w.tasks(), [format!("{} running n1", old[0])], "{spec}");
        w.agents = true;
        w.settle();
        let new = w.running();
        assert_eq!(new.len(), 1, "{:?}", w.tasks());
        assert_ne!(new, old, "a name of its own");
        let uid = &w.services[0].object.metadata.uid;
        assert!(w.tasks.iter().all(|t| &t.spec.service_uid == uid));
    }
}

/// A Service and a Job of one name share no task names, and spread
/// without counting each other's tasks.
#[test]
fn a_service_and_a_job_of_one_name_keep_apart() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.job("web", &job(""));
    w.settle();
    assert_eq!(w.tasks(), ["web-1-1 running n1"]);
    // The Job's task on n1 is no task of the service's there.
    w.service("web", &format!("replicas: 1\n{POD}"));
    w.settle();
    assert_eq!(
        w.tasks(),
        ["web-1-1 running n1", "web-1-2 running n1"],
        "a name of its own, and placed as if alone"
    );
}

#[test]
fn unscheduled_tasks_stop_without_an_agent() {
    let mut w = World::new();
    w.service("web", &format!("replicas: 2\n{POD}"));
    w.settle();
    assert!(w.tasks.iter().all(|t| t.status.state == TaskState::Pending));
    w.delete_service("web");
    w.settle();
    assert!(w.tasks.is_empty(), "{:?}", w.tasks());
}

fn status(w: &World, name: &str) -> ServiceStatus {
    let s = w
        .services
        .iter()
        .find(|s| s.object.metadata.name == name)
        .unwrap();
    serde_json::from_value(s.object.status.clone()).unwrap()
}

fn vip(w: &World, name: &str) -> Option<String> {
    status(w, name).virtual_ip
}

fn published(w: &World, name: &str) -> Vec<(u16, u16)> {
    status(w, name)
        .published_ports
        .iter()
        .map(|p| (p.port, p.published_port))
        .collect()
}

const PORTS: &str = r#"
pod:
  containers: [{ name: app, image: "app:1", ports: [{ containerPort: 8080 }] }]
endpoint:
  ports: [{ port: 80, targetPort: 8080 }, { port: 81, targetPort: 8080, publish: ingress }]
"#;

#[test]
fn services_get_vips_and_published_ports() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("a", PORTS);
    w.service("b", PORTS);
    // No ports, or dnsrr: no VIP.
    w.service(
        "c",
        r#"pod: { containers: [{ name: app, image: "app:1" }] }"#,
    );
    w.service(
        "d",
        r#"
pod: { containers: [{ name: app, image: "app:1", ports: [{ containerPort: 80 }] }] }
endpoint: { mode: dnsrr, ports: [{ port: 80, publish: host, publishedPort: 8080 }] }
"#,
    );
    w.settle();
    assert_eq!(vip(&w, "a").as_deref(), Some("10.201.0.1"));
    assert_eq!(vip(&w, "b").as_deref(), Some("10.201.0.2"));
    assert_eq!(vip(&w, "c"), None);
    assert_eq!(vip(&w, "d"), None);
    assert_eq!(published(&w, "a"), [(81, 30000)]);
    assert_eq!(published(&w, "b"), [(81, 30001)]);
    assert_eq!(published(&w, "d"), [(80, 8080)]);

    // Addresses stay put; freed ones are reused.
    w.delete_service("a");
    w.service("e", PORTS);
    w.settle();
    assert_eq!(vip(&w, "b").as_deref(), Some("10.201.0.2"));
    assert_eq!(vip(&w, "e").as_deref(), Some("10.201.0.1"));
    assert_eq!(published(&w, "b"), [(81, 30001)]);
    assert_eq!(published(&w, "e"), [(81, 30000)]);

    // Dropping the ports releases the VIP.
    w.service(
        "b",
        r#"pod: { containers: [{ name: app, image: "app:1", ports: [{ containerPort: 8080 }] }] }"#,
    );
    w.settle();
    assert_eq!(vip(&w, "b"), None);
    assert!(published(&w, "b").is_empty());
}

#[test]
fn a_published_port_belongs_to_one_service() {
    let fixed = r#"
pod:
  containers: [{ name: app, image: "app:1", ports: [{ containerPort: 8080 }] }]
endpoint:
  ports: [{ port: 80, targetPort: 8080, publish: ingress, publishedPort: 30080 }]
"#;
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("old", fixed);
    w.settle();
    w.service("new", fixed);
    w.settle();
    // The older one keeps it; the newer goes without, and says why.
    assert_eq!(published(&w, "old"), [(80, 30080)]);
    assert!(published(&w, "new").is_empty());
    assert!(status(&w, "old").conflicts.is_empty());
    assert_eq!(
        status(&w, "new").conflicts,
        ["published port 30080/tcp is taken by shop/old"]
    );
    // Released, it moves.
    w.delete_service("old");
    w.settle();
    assert_eq!(published(&w, "new"), [(80, 30080)]);
    assert!(status(&w, "new").conflicts.is_empty());
}

#[test]
fn a_namespace_quota_holds_tasks() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    let quota = |y: &str| serde_yaml_ng::from_str(y).unwrap();
    w.namespaces
        .quotas
        .insert("shop".into(), quota("{ cpu: 1, tasks: 3 }"));
    w.service(
        "web",
        "replicas: 3
pod: { containers: [{ name: web, image: \"web:1\", resources: { requests: { cpu: 400m } } }] }",
    );
    w.service(
        "agent",
        "mode: global
pod: { containers: [{ name: a, image: \"a:1\", resources: { requests: { cpu: 100m } } }] }",
    );
    w.settle();
    // Two of web fit the CPU, one of agent the task count; the rest wait,
    // agent's on the node it names, unstarted.
    assert_eq!(
        w.tasks(),
        [
            "agent-n1-1 running n1",
            "agent-n2-1 pending n2",
            "web-1-1 running n1",
            "web-2-1 running n2",
            "web-3-1 pending ",
        ]
    );
    let message = |w: &World, name: &str| {
        let t = w.tasks.iter().find(|t| t.object.metadata.name == name);
        t.unwrap().status.message.clone()
    };
    assert_eq!(
        message(&w, "web-3-1"),
        "over the quota of namespace shop: cpu 1300m of 1, tasks 4 of 3"
    );
    assert_eq!(
        message(&w, "agent-n2-1"),
        "over the quota of namespace shop: tasks 4 of 3"
    );

    // A larger quota lets them run.
    w.namespaces
        .quotas
        .insert("shop".into(), quota("{ cpu: 2, tasks: 5 }"));
    w.settle();
    assert_eq!(w.running().len(), 5);

    // A smaller one stops nothing, but a replacement waits for room.
    w.namespaces
        .quotas
        .insert("shop".into(), quota("{ tasks: 4 }"));
    w.settle();
    assert_eq!(w.running().len(), 5);
    w.fail("web-1-1");
    w.settle();
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.running().len(), 4);
    assert_eq!(
        message(&w, "web-1-2"),
        "over the quota of namespace shop: tasks 5 of 4"
    );
}

impl World {
    /// Creates or replaces a Job, as an apply would.
    fn job(&mut self, name: &str, spec: &str) {
        let value: serde_json::Value = serde_yaml_ng::from_str(spec).unwrap();
        let mut o = Object::new(Kind::Job, "shop", name, value);
        legion_api::admit(&mut o).unwrap();
        let index = self.next();
        o.metadata.uid = format!("{index:016x}");
        o.metadata.version = index;
        o.metadata.generation = 1;
        self.jobs.jobs.retain(|j| j.object.metadata.name != name);
        self.jobs.jobs.push(Job {
            spec: legion_api::parse(&o.spec).unwrap(),
            status: Default::default(),
            covered: false,
            object: o,
        });
    }

    /// Creates or updates a CronJob, as an apply would: an update keeps
    /// the status.
    fn cron_job(&mut self, name: &str, spec: &str) {
        let value: serde_json::Value = serde_yaml_ng::from_str(spec).unwrap();
        let mut o = Object::new(Kind::CronJob, "shop", name, value);
        legion_api::admit(&mut o).unwrap();
        let index = self.next();
        o.metadata.version = index;
        let spec = legion_api::parse(&o.spec).unwrap();
        match self
            .jobs
            .cron_jobs
            .iter_mut()
            .find(|c| c.object.metadata.name == name)
        {
            Some(c) => {
                o.metadata.uid = c.object.metadata.uid.clone();
                o.metadata.generation = c.object.metadata.generation + 1;
                o.status = c.object.status.clone();
                c.object = o;
                c.spec = spec;
            }
            None => {
                o.metadata.uid = format!("{index:016x}");
                o.metadata.generation = 1;
                self.jobs.cron_jobs.push(CronJob {
                    object: o,
                    spec,
                    status: Default::default(),
                });
            }
        }
    }

    fn advance(&mut self, secs: u64) {
        self.now += Duration::from_secs(secs);
        self.jobs.wall += secs as i64;
    }

    /// The task `name` ends in `state`, as its agent would report.
    fn end(&mut self, name: &str, state: TaskState) {
        let version = self.next();
        let t = self
            .tasks
            .iter_mut()
            .find(|t| t.object.metadata.name == name)
            .unwrap();
        t.status = TaskStatus {
            state,
            ..Default::default()
        };
        t.object.status = serde_json::to_value(&t.status).unwrap();
        t.object.metadata.version = version;
    }

    fn job_status(&self, name: &str) -> legion_api::job::JobStatus {
        let j = self
            .jobs
            .jobs
            .iter()
            .find(|j| j.object.metadata.name == name)
            .unwrap();
        serde_json::from_value(j.object.status.clone()).unwrap()
    }

    fn cron_status(&self, name: &str) -> legion_api::job::CronJobStatus {
        let c = self
            .jobs
            .cron_jobs
            .iter()
            .find(|c| c.object.metadata.name == name)
            .unwrap();
        serde_json::from_value(c.object.status.clone()).unwrap()
    }

    fn job_names(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .jobs
            .jobs
            .iter()
            .map(|j| j.object.metadata.name.clone())
            .collect();
        v.sort();
        v
    }
}

fn job(extra: &str) -> String {
    format!("{extra}\npod: {{ containers: [{{ name: dump, image: \"tools:1\" }}] }}")
}

fn at(time: &str) -> i64 {
    legion_api::clock::parse(time).unwrap()
}

#[test]
fn a_job_runs_its_completions() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.job("backup", &job("completions: 3\nparallelism: 2"));
    w.settle();
    assert_eq!(w.running(), ["backup-1-1", "backup-2-1"]);
    let t = w
        .tasks
        .iter()
        .find(|t| t.object.metadata.name == "backup-1-1")
        .unwrap();
    assert!(t.spec.job);
    assert_eq!(
        t.object.metadata.labels.get("legion.job").unwrap(),
        "backup"
    );
    assert!(!t.object.metadata.labels.contains_key("legion.service"));
    let st = w.job_status("backup");
    assert_eq!(
        (st.state.as_str(), st.active, st.succeeded),
        ("running", 2, 0)
    );
    assert_eq!(st.started.as_deref(), Some("2026-10-28T09:31:00Z"));

    // As one completes, the next starts.
    w.end("backup-1-1", TaskState::Complete);
    w.settle();
    assert_eq!(w.running(), ["backup-2-1", "backup-3-1"]);
    w.advance(30);
    w.end("backup-2-1", TaskState::Complete);
    w.end("backup-3-1", TaskState::Complete);
    w.settle();
    let st = w.job_status("backup");
    assert_eq!(
        (st.state.as_str(), st.active, st.succeeded, st.failed),
        ("complete", 0, 3, 0)
    );
    assert_eq!(st.finished.as_deref(), Some("2026-10-28T09:31:30Z"));
    // Its tasks stay, for the record, until the Job goes.
    assert_eq!(
        w.tasks(),
        [
            "backup-1-1 complete n1",
            "backup-2-1 complete n1",
            "backup-3-1 complete n1"
        ]
    );
    w.jobs.jobs.clear();
    w.settle();
    assert!(w.tasks.is_empty());
}

#[test]
fn a_job_retries_until_its_backoff_limit() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.job("flaky", &job("backoffLimit: 1"));
    w.settle();
    w.fail("flaky-1-1");
    w.settle();
    assert!(w.running().is_empty(), "the retry waits");
    assert_eq!(w.wake(), Some(w.now + Duration::from_secs(10)));
    w.advance(10);
    w.settle();
    assert_eq!(w.running(), ["flaky-1-2"]);
    let st = w.job_status("flaky");
    assert_eq!((st.state.as_str(), st.failed), ("running", 1));

    w.fail("flaky-1-2");
    w.settle();
    let st = w.job_status("flaky");
    assert_eq!(st.state.as_str(), "failed");
    assert_eq!(
        st.message,
        "2 tasks failed, more than its backoffLimit of 1; the last: container exited with 1"
    );
    w.advance(600);
    w.settle();
    assert!(w.running().is_empty(), "a failed Job runs no more");
}

#[test]
fn a_jobs_deleted_tasks_leave_their_names_unused() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.job("flaky", &job("backoffLimit: 3"));
    w.settle();
    w.fail("flaky-1-1");
    w.settle();
    // An operator deletes the failed task before its retry.
    w.tasks.retain(|t| t.object.metadata.name != "flaky-1-1");
    w.advance(10);
    w.settle();
    assert_eq!(w.running(), ["flaky-1-2"]);
    assert_eq!(w.job_status("flaky").last_tasks["1"], 2);
}

#[test]
fn a_job_stops_at_its_deadline() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.job("slow", &job("activeDeadline: 1m"));
    w.settle();
    assert_eq!(w.running(), ["slow-1-1"]);
    assert_eq!(w.wake(), Some(w.now + Duration::from_secs(60)));
    w.advance(60);
    w.settle();
    let st = w.job_status("slow");
    assert_eq!(st.state.as_str(), "failed");
    assert_eq!(st.message, "ran longer than its activeDeadline of 1m");
    assert_eq!(w.tasks(), ["slow-1-1 shutdown n1"]);
}

#[test]
fn a_global_task_stays_on_a_node_taking_no_new_ones() {
    let mut w = World::new();
    for n in ["n1", "n2", "n3", "n4"] {
        w.node(n, &[]);
    }
    w.service(
        "agent",
        "mode: global\npod: { containers: [{ name: a, image: \"a:1\" }] }",
    );
    w.settle();
    assert_eq!(w.running().len(), 4);

    // Suspect, tainted NoSchedule, paused: no new task, the one there
    // stays, and so does its history.
    w.state("n1", NodeState::Suspect);
    w.taint("n2", "dedicated", TaintEffect::NoSchedule);
    w.availability("n3", Availability::Pause);
    w.end("agent-n3-1", TaskState::Failed);
    w.settle();
    assert_eq!(w.running(), ["agent-n1-1", "agent-n2-1", "agent-n4-1"]);
    assert!(w.tasks().contains(&"agent-n3-1 failed n3".to_owned()));
    assert_eq!(w.status("agent").desired, 1, "only n4 takes new tasks");

    // Down, or tainted NoExecute: it goes.
    w.state("n1", NodeState::Down);
    w.taint("n2", "evict", TaintEffect::NoExecute);
    w.settle();
    assert_eq!(w.running(), ["agent-n4-1"]);
}

#[test]
fn a_global_task_on_a_node_taking_no_new_ones_still_updates_and_moves() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    const GLOBAL: &str = "mode: global\nupdate: { order: start-first }\npod: { containers: [{ name: a, image: \"a:1\" }] }";
    w.service("agent", GLOBAL);
    w.settle();

    // An update started first: once the new task is ready the old goes,
    // though the node was paused in between.
    w.service("agent", &GLOBAL.replace("a:1", "a:2"));
    w.step();
    w.availability("n1", Availability::Pause);
    w.settle();
    let on_n1: Vec<String> = w
        .tasks()
        .into_iter()
        .filter(|t| t.starts_with("agent-n1") && t.contains(" running "))
        .collect();
    assert_eq!(on_n1.len(), 1, "{:?}", w.tasks());
    assert_eq!(
        w.running_with("agent", "a:2"),
        on_n1[0].split(' ').next().unwrap()
    );

    // Data moving off the paused node: the task there stays while it is
    // copied, then goes, so the move can finish.
    w.volume("pgdata", "");
    w.ask("pgdata", Some("n2"));
    w.service(
        "mounts",
        "mode: global\npod: { containers: [{ name: a, image: \"a:1\" }], volumes: [{ name: d, volume: { name: pgdata } }] }",
    );
    w.availability("n1", Availability::Active);
    w.settle();
    assert_eq!(w.placed("mounts"), ["n2"]);
    w.availability("n2", Availability::Pause);
    w.ask("pgdata", Some("n1"));
    w.settle();
    assert_eq!(w.placed("mounts"), ["n2"], "runs on while copied");
    for _ in 0..2 {
        w.migrate();
        w.settle();
    }
    assert_eq!(w.volume_node("pgdata"), "n1");
    assert_eq!(w.placed("mounts"), ["n1"]);
}

#[test]
fn a_global_job_keeps_its_task_on_a_node_taking_no_new_ones() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.job("scan", &job("mode: global"));
    w.settle();
    w.end("scan-n1-1", TaskState::Complete);
    // n2's task runs on, and the Job is not done without it.
    w.state("n2", NodeState::Suspect);
    w.settle();
    assert_eq!(w.running(), ["scan-n2-1"]);
    assert_eq!(w.job_status("scan").state.as_str(), "running");
    w.state("n2", NodeState::Ready);
    w.taint("n2", "dedicated", TaintEffect::NoSchedule);
    w.settle();
    assert_eq!(w.running(), ["scan-n2-1"]);
    w.end("scan-n2-1", TaskState::Complete);
    w.settle();
    let st = w.job_status("scan");
    assert_eq!((st.state.as_str(), st.succeeded), ("complete", 2));
}

#[test]
fn a_global_job_runs_once_per_node() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.job("scan", &job("mode: global"));
    w.settle();
    assert_eq!(w.running(), ["scan-n1-1", "scan-n2-1"]);
    w.end("scan-n1-1", TaskState::Complete);
    w.settle();
    assert_eq!(w.job_status("scan").state.as_str(), "running");
    w.end("scan-n2-1", TaskState::Complete);
    w.settle();
    let st = w.job_status("scan");
    assert_eq!((st.state.as_str(), st.succeeded), ("complete", 2));
    // A node that comes later finds the Job done.
    w.node("n3", &[]);
    w.settle();
    assert!(w.running().is_empty());
}

/// A drained node leaves a global Job's nodes, whether or not its task
/// there failed before: the Job ends with the others.
#[test]
fn a_global_job_leaves_a_drained_node_whatever_its_history() {
    for failed_first in [false, true] {
        let mut w = World::new();
        w.node("n1", &[]);
        w.node("n2", &[]);
        w.job("scan", &job("mode: global"));
        w.settle();
        let mut on_n1 = "scan-n1-1";
        if failed_first {
            w.fail("scan-n1-1");
            w.settle();
            w.advance(60);
            w.settle();
            on_n1 = "scan-n1-2";
        }
        assert!(w.running().contains(&on_n1.to_owned()), "{:?}", w.tasks());
        w.availability("n1", Availability::Drain);
        w.settle();
        w.end("scan-n2-1", TaskState::Complete);
        w.settle();
        let st = w.job_status("scan");
        assert_eq!(
            (st.state.as_str(), st.succeeded),
            ("complete", 1),
            "failed first: {failed_first}"
        );
    }
}

#[test]
fn a_drained_node_moves_a_job_task_without_a_failure() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.job("backup", &job(""));
    w.settle();
    assert_eq!(w.tasks(), ["backup-1-1 running n1"]);
    w.node("n2", &[]);
    w.availability("n1", Availability::Drain);
    w.settle();
    assert_eq!(
        w.tasks(),
        ["backup-1-1 shutdown n1", "backup-1-2 running n2"]
    );
    assert_eq!(w.job_status("backup").failed, 0);
}

#[test]
fn a_stopping_job_task_holds_its_slot() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.job("backup", &job(""));
    w.settle();
    w.node("n2", &[]);
    w.availability("n1", Availability::Drain);
    // Its agent takes its time to stop it: no second task meanwhile.
    w.agents = false;
    w.settle();
    assert_eq!(w.tasks(), ["backup-1-1 running n1"]);
    assert_eq!(w.tasks[0].spec.desired_state, DesiredState::Shutdown);
    w.agents = true;
    w.settle();
    assert_eq!(
        w.tasks(),
        ["backup-1-1 shutdown n1", "backup-1-2 running n2"]
    );
}

#[test]
fn a_job_task_lets_its_data_move_without_a_failure() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.volume("scratch", "");
    w.ask("scratch", Some("n1"));
    w.job(
        "backup",
        "pod: { containers: [{ name: dump, image: \"tools:1\" }], volumes: [{ name: s, volume: { name: scratch } }] }",
    );
    w.settle();
    assert_eq!(w.tasks(), ["backup-1-1 running n1"]);
    // Moved: the task runs on while the data is copied, then makes way,
    // and its next runs where the data went.
    w.ask("scratch", Some("n2"));
    w.settle();
    assert_eq!(w.tasks(), ["backup-1-1 running n1"]);
    for _ in 0..2 {
        w.migrate();
        w.settle();
    }
    assert_eq!(w.volume_node("scratch"), "n2");
    assert_eq!(
        w.tasks(),
        ["backup-1-1 shutdown n1", "backup-1-2 running n2"]
    );
    assert_eq!(w.job_status("backup").failed, 0);
}

/// A drain stops a job task bound to data on its node only once the data
/// has been copied away, as it does a service's.
#[test]
fn a_drained_job_task_waits_for_its_data_to_be_copied() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.volume("scratch", "");
    w.ask("scratch", Some("n1"));
    w.job(
        "backup",
        "pod: { containers: [{ name: dump, image: \"tools:1\" }], volumes: [{ name: s, volume: { name: scratch } }] }",
    );
    w.settle();
    assert_eq!(w.tasks(), ["backup-1-1 running n1"]);
    // Its data stays on n1: nowhere else could run it.
    w.availability("n1", Availability::Drain);
    w.settle();
    assert_eq!(w.tasks(), ["backup-1-1 running n1"]);
    // Moved: it runs on while the data is copied, then makes way.
    w.ask("scratch", Some("n2"));
    w.settle();
    assert_eq!(w.tasks(), ["backup-1-1 running n1"]);
    for _ in 0..2 {
        w.migrate();
        w.settle();
    }
    assert_eq!(w.volume_node("scratch"), "n2");
    assert_eq!(
        w.tasks(),
        ["backup-1-1 shutdown n1", "backup-1-2 running n2"]
    );
    assert_eq!(w.job_status("backup").failed, 0);
}

fn report(extra: &str) -> String {
    format!(
        "schedule: \"*/5 * * * *\"\n{extra}\njob:\n  pod: {{ containers: [{{ name: r, image: \"tools:1\" }}] }}"
    )
}

/// The name of the run of `report` due at `time`.
fn run(time: &str) -> String {
    format!("report-{}", at(time) / 60)
}

/// Completes the running tasks of the Job `job`.
fn complete_job(w: &mut World, job: &str) {
    let names: Vec<String> = w
        .tasks
        .iter()
        .filter(|t| t.spec.service == job && t.status.state == TaskState::Running)
        .map(|t| t.object.metadata.name.clone())
        .collect();
    for n in names {
        w.end(&n, TaskState::Complete);
    }
    w.settle();
}

#[test]
fn a_cron_job_runs_on_schedule() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.cron_job("report", &report("successfulJobsHistoryLimit: 1"));
    w.settle();
    // Runs before it was made are not owed.
    assert!(w.job_names().is_empty());
    let st = w.cron_status("report");
    assert_eq!(st.last_schedule.as_deref(), Some("2026-10-28T09:31:00Z"));
    assert_eq!(w.wake(), Some(w.now + Duration::from_secs(4 * 60)));

    w.advance(4 * 60);
    w.settle();
    let first = run("2026-10-28T09:35:00Z");
    assert_eq!(w.job_names(), std::slice::from_ref(&first));
    let j = &w.jobs.jobs[0];
    assert_eq!(
        j.object.metadata.labels.get("legion.cronjob").unwrap(),
        "report"
    );
    assert_eq!(w.running(), [format!("{first}-1-1")]);
    let st = w.cron_status("report");
    assert_eq!(st.last_schedule.as_deref(), Some("2026-10-28T09:35:00Z"));
    assert_eq!(st.last_job, first);
    complete_job(&mut w, &first);
    assert_eq!(w.job_status(&first).state.as_str(), "complete");

    // The next run; history keeps one finished Job, so the first goes,
    // its tasks with it.
    w.advance(5 * 60);
    w.settle();
    let second = run("2026-10-28T09:40:00Z");
    complete_job(&mut w, &second);
    assert_eq!(w.job_names(), std::slice::from_ref(&second));
    assert_eq!(w.tasks(), [format!("{second}-1-1 complete n1")]);

    // A controller away for long owes only the latest run.
    w.advance(23 * 60);
    w.settle();
    let late = run("2026-10-28T10:00:00Z");
    assert_eq!(w.job_names(), [second.clone(), late.clone()]);

    // Deleting the CronJob deletes its Jobs.
    w.jobs.cron_jobs.clear();
    w.settle();
    assert!(w.job_names().is_empty());
    assert!(w.tasks.is_empty());
}

#[test]
fn concurrency_policies() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.cron_job("report", &report("concurrencyPolicy: forbid"));
    w.settle();
    w.advance(4 * 60);
    w.settle();
    let first = run("2026-10-28T09:35:00Z");
    assert_eq!(w.job_names(), std::slice::from_ref(&first));

    // Still running: forbid skips the run.
    w.advance(5 * 60);
    w.settle();
    assert_eq!(w.job_names(), std::slice::from_ref(&first));
    let st = w.cron_status("report");
    assert_eq!(
        st.message,
        format!("skipped the run due at 2026-10-28T09:40:00Z: {first} still running")
    );
    assert_eq!(st.last_schedule.as_deref(), Some("2026-10-28T09:40:00Z"));

    // Replace: the running Job goes, its task stopped, and the new run
    // takes its place.
    w.cron_job("report", &report("concurrencyPolicy: replace"));
    w.advance(5 * 60);
    w.settle();
    let third = run("2026-10-28T09:45:00Z");
    assert_eq!(w.job_names(), std::slice::from_ref(&third));
    assert_eq!(w.running(), [format!("{third}-1-1")]);
    assert!(w.cron_status("report").message.is_empty());

    // Allow: runs side by side.
    w.cron_job("report", &report("concurrencyPolicy: allow"));
    w.advance(5 * 60);
    w.settle();
    let fourth = run("2026-10-28T09:50:00Z");
    assert_eq!(w.job_names(), [third.clone(), fourth.clone()]);
    assert_eq!(w.running().len(), 2);
}

#[test]
fn suspended_and_late_runs_are_skipped() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.cron_job("report", &report("suspend: true\nstartingDeadline: 30s"));
    w.settle();
    w.advance(4 * 60);
    w.settle();
    assert!(w.job_names().is_empty());
    assert_eq!(
        w.cron_status("report").message,
        "suspended: skipped the run due at 2026-10-28T09:35:00Z"
    );

    // Resumed, but the next pass comes 40s after the run was due.
    w.cron_job("report", &report("startingDeadline: 30s"));
    w.advance(5 * 60 + 40);
    w.settle();
    assert!(w.job_names().is_empty());
    assert_eq!(
        w.cron_status("report").message,
        "skipped the run due at 2026-10-28T09:40:00Z: more than its startingDeadline of 30s late"
    );
    // On time again.
    w.advance(5 * 60 - 40);
    w.settle();
    assert_eq!(w.job_names(), [run("2026-10-28T09:45:00Z")]);
}

impl World {
    /// Settles, returning how many of `service`'s tasks are ready after each
    /// pass's writes, before the agents act on them.
    fn ready_per_pass(&mut self, service: &str) -> Vec<usize> {
        let mut seen = Vec::new();
        for _ in 1..100 {
            let p = self.plan();
            let acted = !p.actions.is_empty();
            self.apply(p.actions);
            seen.push(
                self.tasks
                    .iter()
                    .filter(|t| {
                        t.spec.service == service && t.spec.desired_state == DesiredState::Running
                    })
                    .filter(|t| t.status.state == TaskState::Running && t.status.ready)
                    .count(),
            );
            if !self.agents() && !acted {
                return seen;
            }
        }
        panic!("did not settle");
    }

    fn nodes_of(&self, service: &str) -> Vec<String> {
        let mut v: Vec<String> = self
            .tasks
            .iter()
            .filter(|t| t.spec.service == service && t.status.state == TaskState::Running)
            .map(|t| t.spec.node.clone())
            .collect();
        v.sort();
        v
    }
}

#[test]
fn a_disruption_budget_paces_drains() {
    for (budget, least) in [("", 2), ("maxUnavailable: 1", 3), ("maxUnavailable: 0", 4)] {
        let mut w = World::new();
        w.node("n1", &[]);
        w.node("n2", &[]);
        w.service("web", &format!("replicas: 4\n{POD}\n{budget}"));
        w.settle();
        assert_eq!(w.nodes_of("web"), ["n1", "n1", "n2", "n2"]);

        w.availability("n1", Availability::Drain);
        let ready = w.ready_per_pass("web");
        assert_eq!(ready.iter().min(), Some(&least), "{budget:?}: {ready:?}");
        assert_eq!(w.nodes_of("web"), ["n2", "n2", "n2", "n2"], "{budget:?}");
    }
}

/// A drain says why a task stays: the disruption budget spent on the other
/// task leaving the node, it is replaced first.
#[test]
fn a_drain_says_a_task_waits_for_its_replacement() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service(
        "web",
        &format!(
            "replicas: 4
{POD}
maxUnavailable: 1"
        ),
    );
    w.settle();
    w.availability("n1", Availability::Drain);
    w.agents = false;
    w.step();
    w.step();
    let (phase, _, left) = w.drain("n1").unwrap();
    assert_eq!(phase, "draining");
    let mut reasons: Vec<&str> = left.iter().map(|l| l.rsplit(' ').next().unwrap()).collect();
    reasons.sort();
    assert_eq!(reasons, ["replacement", "stopping"], "{left:?}");
}

#[test]
fn a_budget_spent_elsewhere_drains_start_first() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("web", &format!("replicas: 2\n{POD}\nmaxUnavailable: 1"));
    w.settle();
    // One slot is already down: draining the other must not stop it first.
    let on_n2 = w.tasks.iter().find(|t| t.spec.node == "n2").unwrap();
    let name = on_n2.object.metadata.name.clone();
    w.agents = false;
    w.fail(&name);
    w.availability("n1", Availability::Drain);
    let p = w.plan();
    w.apply(p.actions);
    let on_n1: Vec<String> = w
        .tasks
        .iter()
        .filter(|t| t.spec.node == "n1")
        .map(|t| format!("{} {:?}", t.status.state.as_str(), t.spec.desired_state))
        .collect();
    assert_eq!(on_n1, ["running Running"]);
    w.agents = true;
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.nodes_of("web"), ["n2", "n2"]);
}

#[test]
fn a_disruption_budget_paces_updates() {
    // Parallelism 0 replaces every slot at once; the budget holds it back.
    for (budget, least) in [("", 0), ("maxUnavailable: 1", 2), ("maxUnavailable: 0", 3)] {
        let mut w = World::new();
        w.node("n1", &[]);
        let spec = |image: &str| {
            format!(
                "replicas: 3\npod: {{ containers: [{{ name: web, image: \"{image}\" }}] }}\nupdate: {{ parallelism: 0, monitor: 0s }}\n{budget}"
            )
        };
        w.service("web", &spec("web:1"));
        w.settle();
        w.service("web", &spec("web:2"));
        let ready = w.ready_per_pass("web");
        assert_eq!(ready.iter().min(), Some(&least), "{budget:?}: {ready:?}");
        assert_eq!(w.images("web"), ["web:2", "web:2", "web:2"], "{budget:?}");
        assert_eq!(w.update("web").0, "completed", "{budget:?}");
    }
}

const STATEFUL: &str = "mode: stateful\nreplicas: 3\npod: { containers: [{ name: db, image: \"pg:17\" }], volumes: [{ name: data, claim: { size: 1G } }] }";

#[test]
fn stateful_tasks_start_in_order_with_their_own_volumes() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node("n3", &[]);
    w.agents = false;
    w.service("db", STATEFUL);
    w.step();
    // Every ordinal's Volume is made at once; only ordinal 0 starts.
    let mut names: Vec<&String> = w.volumes.keys().map(|(_, n)| n).collect();
    names.sort();
    assert_eq!(names, ["data-db-0", "data-db-1", "data-db-2"]);
    let v = &w.volumes[&("shop".to_owned(), "data-db-1".to_owned())];
    assert_eq!(v.spec.size, Some(Bytes(1_000_000_000)));
    assert_eq!(v.object.metadata.labels["legion.service"], "db");
    assert_eq!(w.wanted("db"), ["db-0-1"]);
    // Not before it is ready.
    w.step();
    assert_eq!(w.wanted("db"), ["db-0-1"]);
    w.agents = true;
    w.agents();
    w.step();
    assert_eq!(w.wanted("db"), ["db-0-1", "db-1-1"]);
    w.settle();
    assert_eq!(w.wanted("db"), ["db-0-1", "db-1-1", "db-2-1"]);

    // Each task knows its ordinal and claims its own Volume.
    let t = w
        .tasks
        .iter()
        .find(|t| t.object.metadata.name == "db-1-1")
        .unwrap();
    assert!(t.spec.stateful);
    assert_eq!(t.spec.slot, Some(1));
    assert_eq!(t.spec.hostname().as_deref(), Some("db-1"));
    assert_eq!(t.spec.volumes(), ["data-db-1"]);
    let home = &w.volumes[&("shop".to_owned(), "data-db-1".to_owned())]
        .status
        .node;
    assert_eq!(*home, t.spec.node);
    // Spread over the nodes, as replicas are.
    assert_eq!(w.placed("db"), ["n1", "n2", "n3"]);

    // A replacement goes where its Volume is.
    let node = t.spec.node.clone();
    w.fail("db-1-1");
    w.settle();
    w.now += Duration::from_secs(5);
    w.settle();
    let t = w
        .tasks
        .iter()
        .find(|t| t.object.metadata.name == "db-1-2")
        .unwrap();
    assert_eq!(t.spec.node, node);
}

#[test]
fn a_failed_ordinal_holds_back_the_ones_above() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.agents = false;
    w.service("db", STATEFUL);
    w.step();
    w.fail("db-0-1");
    w.step();
    w.now += Duration::from_secs(5);
    w.step();
    assert_eq!(w.wanted("db"), ["db-0-2"]);
    w.fail("db-0-2");
    w.step();
    w.now += Duration::from_secs(10);
    w.step();
    assert_eq!(w.wanted("db"), ["db-0-3"]);
}

#[test]
fn stateful_services_shrink_from_the_top_one_at_a_time() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("db", STATEFUL);
    w.settle();
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 1"));
    w.agents = false;
    w.step();
    assert_eq!(w.wanted("db"), ["db-0-1", "db-1-1"]);
    w.step();
    assert_eq!(
        w.wanted("db"),
        ["db-0-1", "db-1-1"],
        "waits for db-2 to stop"
    );
    w.agents = true;
    w.agents();
    w.agents = false;
    w.step();
    assert_eq!(w.wanted("db"), ["db-0-1"]);
    w.agents = true;
    w.settle();
    assert_eq!(w.wanted("db"), ["db-0-1"]);
    // The Volumes stay, for the data in them; growing again finds them.
    assert_eq!(w.volumes.len(), 3);
    // Under names their ordinals' tasks have not had.
    w.service("db", STATEFUL);
    w.settle();
    assert_eq!(w.wanted("db"), ["db-0-1", "db-1-2", "db-2-2"]);
    assert_eq!(w.volumes.len(), 3);

    // Gone, the service leaves them too; a resized claim resizes them.
    w.service("db", &STATEFUL.replace("1G", "2G"));
    w.settle();
    assert!(
        w.volumes
            .values()
            .all(|v| v.spec.size == Some(Bytes(2_000_000_000)))
    );
    w.delete_service("db");
    w.settle();
    assert!(w.wanted("db").is_empty());
    assert_eq!(w.volumes.len(), 3);
}

#[test]
fn stateful_updates_go_from_the_highest_ordinal_down() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("db", STATEFUL);
    w.settle();
    w.service("db", &STATEFUL.replace("pg:17", "pg:18"));
    // Stop-first, one slot at a time, highest first.
    let mut order = vec![];
    for _ in 0..30 {
        w.step();
        for t in &w.tasks {
            let name = &t.object.metadata.name;
            if t.spec.pod.containers[0].image == "pg:18"
                && t.status.state == TaskState::Running
                && !order.contains(name)
            {
                order.push(name.clone());
            }
        }
        let active = |slot| {
            w.tasks
                .iter()
                .filter(|t| t.spec.slot == Some(slot) && !t.status.state.is_terminal())
                .count()
        };
        assert!((0..3).all(|s| active(s) <= 1), "two tasks share a slot");
    }
    assert_eq!(order, ["db-2-2", "db-1-2", "db-0-2"]);
}

#[test]
fn a_stateful_update_reaches_an_unready_ordinal_the_budget_holds_back_above() {
    let mut w = World::new();
    w.node("n1", &[]);
    let spec = format!(
        "{STATEFUL}
maxUnavailable: 1"
    );
    w.service("db", &spec);
    w.settle();
    // Ordinal 0 runs but is not ready: the budget is spent, so nothing up
    // may stop, but it may be replaced, and then the rest follows.
    let version = w.next();
    let t = w
        .tasks
        .iter_mut()
        .find(|t| t.object.metadata.name == "db-0-1")
        .unwrap();
    t.status.ready = false;
    t.object.status = serde_json::to_value(&t.status).unwrap();
    t.object.metadata.version = version;
    w.service("db", &spec.replace("pg:17", "pg:18"));
    w.settle();
    let mut images: Vec<(String, String)> = w
        .tasks
        .iter()
        .filter(|t| t.status.state == TaskState::Running)
        .map(|t| {
            (
                t.object.metadata.name.clone(),
                t.spec.pod.containers[0].image.clone(),
            )
        })
        .collect();
    images.sort();
    assert_eq!(
        images,
        [
            ("db-0-2".to_owned(), "pg:18".to_owned()),
            ("db-1-2".to_owned(), "pg:18".to_owned()),
            ("db-2-2".to_owned(), "pg:18".to_owned()),
        ]
    );
}

#[test]
fn stateful_updates_snapshot_and_their_rollbacks_restore() {
    let mut w = World::new();
    w.node("n1", &[]);
    let spec = format!("{STATEFUL}\nupdate: {{ snapshot: true, failureAction: rollback }}");
    w.service("db", &spec);
    w.settle();
    let steps = |w: &World| -> Vec<String> {
        let mut v: Vec<String> = w
            .tasks
            .iter()
            .filter(|t| !t.status.state.is_terminal())
            .map(|t| {
                let step = match &t.spec.snapshot {
                    None => "-".to_owned(),
                    Some(s) if s.restore => format!("restore {}", s.name),
                    Some(s) => format!("take {}", s.name),
                };
                format!("{} {step}", t.object.metadata.name)
            })
            .collect();
        v.sort();
        v
    };
    assert_eq!(steps(&w), ["db-0-1 -", "db-1-1 -", "db-2-1 -"]);

    // The update's tasks snapshot their Volumes first.
    w.service("db", &spec.replace("pg:17", "pg:18"));
    w.settle();
    assert_eq!(
        w.status("db").update.unwrap().snapshot.as_deref(),
        Some("legion-update-2")
    );
    assert_eq!(
        steps(&w),
        [
            "db-0-2 take legion-update-2",
            "db-1-2 take legion-update-2",
            "db-2-2 take legion-update-2"
        ]
    );

    // One failing within the monitor window rolls back, and the rollback's
    // tasks return to the snapshot.
    w.fail("db-0-2");
    for _ in 0..12 {
        w.now += Duration::from_secs(1);
        w.settle();
    }
    assert_eq!(w.update("db").0, "rolled-back");
    assert_eq!(
        steps(&w),
        [
            "db-0-3 restore legion-update-2",
            "db-1-3 restore legion-update-2",
            "db-2-3 restore legion-update-2"
        ]
    );
    // Tasks after the rollback leave the Volumes be.
    w.fail("db-2-3");
    w.settle();
    w.now += Duration::from_secs(10);
    w.settle();
    assert_eq!(steps(&w)[2], "db-2-4 -");

    // Without `snapshot`, an update takes none.
    w.service("db", &STATEFUL.replace("pg:17", "pg:19"));
    w.settle();
    assert_eq!(w.status("db").update.unwrap().snapshot, None);
    assert!(steps(&w).iter().all(|s| s.ends_with(" -")));
}

#[test]
fn stateful_admission() {
    let admit = |spec: &str| -> Result<(), String> {
        let value: serde_json::Value = serde_yaml_ng::from_str(spec).unwrap();
        let mut s: ServiceSpec = legion_api::parse(&value).unwrap();
        s.admit().map_err(|e| e.to_string())
    };
    assert_eq!(
        admit(&format!("{STATEFUL}\nupdate: {{ order: start-first }}")).unwrap_err(),
        "spec.update.order: a stateful task's volumes are its own: its replacement starts after it stops"
    );
    assert_eq!(
        admit(&STATEFUL.replace("mode: stateful", "mode: replicated")).unwrap_err(),
        "spec.pod.volumes: volume \"data\": only a stateful service's tasks claim volumes"
    );
    assert_eq!(
        admit(&format!("{POD}\nupdate: {{ snapshot: true }}")).unwrap_err(),
        "spec.update.snapshot: only a stateful service's tasks have volumes of their own to snapshot"
    );
    assert!(admit(STATEFUL).is_ok());
}

#[test]
fn stateful_tasks_move_with_their_data_off_a_draining_node() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node("n3", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 2"));
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let busy = w.placed_task("db-1-1").spec.node.clone();
    let free = ["n1", "n2", "n3"]
        .into_iter()
        .find(|n| *n != from && *n != busy)
        .unwrap();

    // Draining its node starts a copy to the node with fewest of its
    // tasks, while the task runs on.
    w.availability(&from, Availability::Drain);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((free.to_owned(), Copying)));
    assert_eq!(w.wanted("db"), ["db-0-1", "db-1-1"]);
    assert_eq!(
        w.drain(&from),
        Some((
            "draining".into(),
            String::new(),
            vec![
                "Task db-0-1 data".to_owned(),
                "Volume data-db-0 copying".to_owned()
            ]
        ))
    );

    // Copied, the task stops; with nothing using the Volume the last part
    // goes, and its next task waits for it.
    w.migrate();
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((free.to_owned(), Finishing)));
    let next = w.placed_task("db-0-2");
    assert_eq!(next.status.state, TaskState::Pending);
    assert_eq!(
        next.status.message,
        "no node can run it: 1 not active, 2 volume moving"
    );

    // Moved, the task runs where its data is.
    w.migrate();
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(
        w.volumes[&("shop".to_owned(), "data-db-0".to_owned())]
            .status
            .node,
        free
    );
    assert_eq!(w.placed_task("db-0-2").spec.node, free);
    assert_eq!(w.placed_task("db-0-2").status.state, TaskState::Running);
    assert_eq!(
        w.drain(&from),
        Some(("completed".into(), String::new(), vec![]))
    );
}

/// A stateful task whose data is copied waits for its service's disruption
/// budget, and its drain says so until the budget allows the stop.
#[test]
fn a_drain_says_a_task_waits_for_its_budget() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    let spec = |budget: u32| {
        format!(
            "{}\nmaxUnavailable: {budget}",
            STATEFUL.replace("replicas: 3", "replicas: 1")
        )
    };
    w.service("db", &spec(0));
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let to = if from == "n1" { "n2" } else { "n1" };

    w.availability(&from, Availability::Drain);
    w.settle();
    w.migrate();
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Copied)));
    assert_eq!(w.placed_task("db-0-1").status.state, TaskState::Running);
    assert_eq!(
        w.drain(&from),
        Some((
            "draining".into(),
            String::new(),
            vec![
                "Task db-0-1 budget".to_owned(),
                "Volume data-db-0 copying".to_owned()
            ]
        ))
    );

    // The budget raised, the task stops and its data follows.
    w.service("db", &spec(1));
    w.settle();
    w.migrate();
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(w.placed_task("db-0-2").spec.node, to);
    assert_eq!(
        w.drain(&from),
        Some(("completed".into(), String::new(), vec![]))
    );
}

/// A move's target only suspect, a few heartbeats late, keeps the move:
/// its full copy is not sent again elsewhere. Called off as it finished,
/// its target down, the data stays on the draining node with its task
/// gone: the drain waits for it still, and is not completed with the data
/// behind.
#[test]
fn a_drain_waits_for_data_whose_move_was_called_off() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service(
        "db",
        &format!(
            "{}\nmaxUnavailable: 1",
            STATEFUL.replace("replicas: 3", "replicas: 1")
        ),
    );
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let to = if from == "n1" { "n2" } else { "n1" };

    w.availability(&from, Availability::Drain);
    w.settle();
    w.migrate();
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Finishing)));

    // Its target late with heartbeats before the last of the data is sent:
    // the move waits for it.
    w.state(to, NodeState::Suspect);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Finishing)));
    // Down: called off.
    w.state(to, NodeState::Down);
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(w.volume_node("data-db-0"), from);
    let (phase, _, remaining) = w.drain(&from).unwrap();
    assert_eq!(phase, "draining", "{remaining:?}");
    assert_eq!(remaining, ["Volume data-db-0 waiting"]);

    // Back, the data moves and the drain ends.
    w.state(to, NodeState::Ready);
    w.settle();
    w.migrate();
    w.settle();
    w.migrate();
    w.settle();
    assert_eq!(w.volume_node("data-db-0"), to);
    assert_eq!(
        w.drain(&from),
        Some(("completed".into(), String::new(), vec![]))
    );
}

#[test]
fn ordinals_drained_from_one_node_spread_over_the_others() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 2"));
    w.settle();
    assert_eq!(w.placed_task("db-0-1").spec.node, "n1");
    assert_eq!(w.placed_task("db-1-1").spec.node, "n1");
    w.node("n2", &[]);
    w.node("n3", &[]);
    w.settle();

    w.availability("n1", Availability::Drain);
    w.settle();
    let to = |v| {
        w.migration(v)
            .map(|(to, phase)| (phase == Copying).then_some(to))
    };
    let (zero, one) = (to("data-db-0").flatten(), to("data-db-1").flatten());
    assert!(zero.is_some() && one.is_some(), "{zero:?} {one:?}");
    assert_ne!(zero, one);
}

#[test]
fn an_ordinal_whose_data_arrived_counts_before_its_task_starts() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 2"));
    w.settle();
    w.node("n2", &[]);
    w.node("n3", &[]);
    w.settle();
    // Ordinal 1's data is on n2, its task not placed yet; ordinal 0's
    // drains off n1.
    w.tasks.retain(|t| t.object.metadata.name != "db-1-1");
    w.volumes
        .get_mut(&("shop".to_owned(), "data-db-1".to_owned()))
        .unwrap()
        .status
        .node = "n2".into();
    w.availability("n1", Availability::Drain);
    w.step();
    assert_eq!(w.migration("data-db-0"), Some(("n3".to_owned(), Copying)));
}

#[test]
fn migrations_stop_when_no_longer_needed_or_possible() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 1"));
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let to = if from == "n1" { "n2" } else { "n1" };

    // The drain called off, the copy is dropped and the task stays.
    w.availability(&from, Availability::Drain);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Copying)));
    w.availability(&from, Availability::Active);
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(w.wanted("db"), ["db-0-1"]);
    // What the new node received is left over, for the migrator to drop
    // whichever manager leads.
    let leftovers = |w: &World| {
        w.volumes[&("shop".to_owned(), "data-db-0".to_owned())]
            .status
            .leftovers
            .clone()
    };
    assert_eq!(leftovers(&w), [to]);
    w.volumes
        .get_mut(&("shop".to_owned(), "data-db-0".to_owned()))
        .unwrap()
        .status
        .leftovers
        .clear();

    // The new node lost, the copy is dropped; with no other node, none
    // starts, and the task runs on.
    w.availability(&from, Availability::Drain);
    w.settle();
    w.state(to, NodeState::Down);
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(w.placed_task("db-0-1").status.state, TaskState::Running);
    assert_eq!(leftovers(&w), [to]);
}

#[test]
fn tasks_asking_nothing_a_quota_limits_wait() {
    let mut w = World::new();
    w.node("n1", &[]);
    // Applied before the namespace had a quota.
    w.service(
        "web",
        "replicas: 2
pod: { containers: [{ name: web, image: \"web:1\", resources: { requests: { cpu: 100m } } }] }",
    );
    w.settle();
    assert_eq!(w.running().len(), 2);
    let quota = |y: &str| serde_yaml_ng::from_str(y).unwrap();
    w.namespaces
        .quotas
        .insert("shop".into(), quota("{ memory: 1Gi }"));
    // What runs stays; a replacement asks no memory, so waits.
    w.fail("web-1-1");
    w.settle();
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.running(), ["web-2-1"]);
    let t = w.tasks.iter().find(|t| t.object.metadata.name == "web-1-2");
    assert_eq!(
        t.unwrap().status.message,
        "namespace shop has a memory quota: container web must request memory"
    );
}

impl World {
    /// Every running task of `service` reports this use (percent of a CPU,
    /// bytes) from its node.
    fn report(&mut self, service: &str, cpu: f64, memory: u64) {
        self.memory.usage = self
            .tasks
            .iter()
            .filter(|t| t.spec.service == service && t.status.state == TaskState::Running)
            .map(|t| {
                (
                    format!("shop/{}", t.object.metadata.name),
                    (
                        t.spec.node.clone(),
                        legion_api::dispatch::TaskUsage { cpu, memory },
                    ),
                )
            })
            .collect();
    }

    fn scaled(&self, service: &str) -> legion_api::service::AutoscaleStatus {
        self.status(service).autoscale.expect("autoscaled")
    }
}

const SCALED: &str = "autoscale: { min: 1, max: 5, cpu: 50, downDelay: 60s }
pod:
  containers:
    - { name: web, image: web, resources: { requests: { cpu: 500m, memory: 64Mi } } }";

#[test]
fn autoscaling_grows_at_once_and_shrinks_after_the_delay() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", SCALED);
    w.settle();
    assert_eq!(w.running().len(), 1, "starts at min");
    let st = w.scaled("web");
    assert_eq!(st.replicas, 1);
    assert!(st.message.contains("no use reported"), "{st:?}");

    // One task at a whole CPU: 200% of its request, four times the target.
    w.report("web", 100.0, 32 << 20);
    w.settle();
    assert_eq!(w.running().len(), 4, "{:?}", w.tasks());
    let st = w.scaled("web");
    assert_eq!(
        (st.replicas, st.cpu, st.message.as_str()),
        (4, Some(200), "")
    );
    assert_eq!(w.status("web").desired, 4);
    // More passes on the same reports change nothing.
    w.now += Duration::from_secs(5);
    w.settle();
    assert_eq!(w.running().len(), 4);

    // Within a tenth of the target: stays.
    w.report("web", 27.0, 32 << 20);
    w.settle();
    assert_eq!(w.scaled("web").replicas, 4);

    // Idle: shrinks only once low for the whole delay.
    w.report("web", 5.0, 32 << 20);
    for _ in 0..11 {
        w.now += Duration::from_secs(5);
        w.settle();
        assert_eq!(w.running().len(), 4, "too soon");
    }
    w.now += Duration::from_secs(10);
    w.settle();
    // 4 tasks at 10% of their request, a fifth of the target: one.
    assert_eq!(w.running().len(), 1, "{:?}", w.tasks());
    assert_eq!(w.scaled("web").cpu, Some(10));

    // Far over the target: up to max, no further.
    w.report("web", 1000.0, 32 << 20);
    w.settle();
    assert_eq!(w.running().len(), 5);
}

#[test]
fn a_deleted_service_leaves_no_autoscaling_history() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", SCALED);
    w.settle();
    assert!(!w.memory.recommended.is_empty());
    w.services.clear();
    w.settle();
    assert!(w.memory.recommended.is_empty());
}

#[test]
fn autoscaling_counts_only_reports_it_can_believe() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("web", &SCALED.replace("min: 1", "min: 2"));
    w.settle();
    assert_eq!(w.running().len(), 2);

    // A report from another node than the task's is ignored.
    w.report("web", 100.0, 0);
    for (node, _) in w.memory.usage.values_mut() {
        *node = "elsewhere".into();
    }
    w.settle();
    assert_eq!(w.running().len(), 2);
    assert!(w.scaled("web").message.contains("no use reported"));

    // One busy task reports, the other does not: grows by the busy one
    // alone (the silent one counts as idle).
    w.report("web", 100.0, 0);
    let first = w.memory.usage.keys().next().unwrap().clone();
    w.memory.usage.retain(|k, _| *k == first);
    w.settle();
    assert_eq!(w.running().len(), 4);

    // Idle, but the other tasks silent: they count as on target, so it
    // keeps three of the four, and a delay later two of the three.
    w.report("web", 0.0, 0);
    let first = w.memory.usage.keys().next().unwrap().clone();
    w.memory.usage.retain(|k, _| *k == first);
    w.now += Duration::from_secs(120);
    w.settle();
    assert_eq!(w.running().len(), 3, "{:?}", w.tasks());
    w.now += Duration::from_secs(61);
    w.settle();
    assert_eq!(w.running().len(), 2, "{:?}", w.tasks());

    // A new leader waits the delay before shrinking.
    w.report("web", 100.0, 0);
    w.settle();
    assert_eq!(w.running().len(), 5, "8 wanted, 5 at most");
    w.memory = Memory::default();
    w.report("web", 0.0, 0);
    w.settle();
    w.now += Duration::from_secs(30);
    w.settle();
    assert_eq!(w.running().len(), 5, "too soon for a new leader");
    w.now += Duration::from_secs(31);
    w.settle();
    assert_eq!(w.running().len(), 2, "down to min");

    // Without autoscale, replicas rules again.
    w.service("web", &format!("replicas: 3\n{POD}"));
    w.settle();
    assert_eq!(w.running().len(), 3);
    assert!(w.status("web").autoscale.is_none());
}

#[test]
fn autoscale_admission() {
    let admit = |spec: &str| {
        let value: serde_json::Value = serde_yaml_ng::from_str(spec).unwrap();
        let mut spec: ServiceSpec = legion_api::parse(&value).unwrap();
        spec.admit().map(|()| spec).map_err(|e| e.to_string())
    };
    let ok = admit(SCALED).unwrap();
    assert_eq!(ok.replicas, Some(1), "starts at min");
    for (bad, why) in [
        (SCALED.replace("min: 1", "min: 0"), "scale-to-zero"),
        (SCALED.replace("max: 5", "max: 0"), "min at most max"),
        (SCALED.replace("cpu: 50, ", ""), "at least one target"),
        (
            SCALED
                .replace("cpu: 50, ", "memory: 80, ")
                .replace("memory: 64Mi", ""),
            "requests no memory",
        ),
        (SCALED.replace("cpu: 500m, ", ""), "requests no cpu"),
        (format!("mode: global\n{SCALED}"), "only a replicated"),
    ] {
        let err = admit(&bad).unwrap_err();
        assert!(err.contains(why), "{bad}: {err}");
    }
}

/// Mid-update, tasks of the old pod that requested no memory are not
/// counted against what the new pod requests.
#[test]
fn autoscaling_counts_use_only_against_tasks_requesting_it() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service(
        "web",
        "autoscale: { min: 4, max: 8, memory: 70, downDelay: 60s }
pod:
  containers:
    - { name: web, image: web, resources: { requests: { cpu: 500m, memory: 100Mi } } }",
    );
    w.settle();
    assert_eq!(w.running().len(), 4);
    // Three still run the old pod, which asked no memory.
    for t in w.tasks.iter_mut().take(3) {
        t.spec.pod.containers[0].resources.requests.memory = None;
        t.object.spec = serde_json::to_value(&t.spec).unwrap();
    }
    w.report("web", 10.0, 50 << 20);
    let p = w.plan();
    w.apply(p.actions);
    let a = w.scaled("web");
    assert_eq!(a.memory, Some(50));
    assert_eq!(a.replicas, 4);
}

impl World {
    /// Asks for a Volume's data to be on `node`, as an apply would.
    fn ask(&mut self, volume: &str, node: Option<&str>) {
        let index = self.next();
        let v = self
            .volumes
            .get_mut(&("shop".to_owned(), volume.to_owned()))
            .unwrap();
        v.spec.node = node.map(str::to_owned);
        v.object.spec = serde_json::to_value(&v.spec).unwrap();
        v.object.metadata.version = index;
    }

    fn volume_node(&self, volume: &str) -> String {
        self.volumes[&("shop".to_owned(), volume.to_owned())]
            .status
            .node
            .clone()
    }
}

#[test]
fn a_volume_moves_where_it_is_asked_to_be_with_its_task() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 1"));
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let to = if from == "n1" { "n2" } else { "n1" };

    // Asked to be where it is: nothing.
    w.ask("data-db-0", Some(&from));
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);

    // Asked elsewhere: copied while the task runs, then the task stops and
    // its next one waits for the rest, and runs there.
    w.ask("data-db-0", Some(to));
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Copying)));
    assert_eq!(w.wanted("db"), ["db-0-1"]);
    w.migrate();
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Finishing)));
    assert_eq!(
        w.placed_task("db-0-2").status.message,
        "no node can run it: 2 volume moving"
    );
    w.migrate();
    w.settle();
    assert_eq!(w.volume_node("data-db-0"), to);
    assert_eq!(w.placed_task("db-0-2").spec.node, to);
    assert_eq!(w.placed_task("db-0-2").status.state, TaskState::Running);

    // Asked back, then not before the copy is done: dropped, nothing moves.
    w.ask("data-db-0", Some(&from));
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((from.clone(), Copying)));
    w.ask("data-db-0", None);
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(w.wanted("db"), ["db-0-2"]);

    // Asked to a node that cannot take it: waits for it.
    w.ask("data-db-0", Some(&from));
    w.availability(&from, Availability::Pause);
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    w.availability(&from, Availability::Active);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((from.clone(), Copying)));
}

#[test]
fn a_service_moves_with_its_volume_whatever_its_update_order() {
    use legion_api::volume::MigrationPhase::*;
    for order in ["stop-first", "start-first"] {
        let mut w = World::new();
        w.node("n1", &[]);
        w.node("n2", &[]);
        w.volume("files", "n1");
        w.service(
            "web",
            &format!(
                "replicas: 1
pod: {{ containers: [{{ name: w, image: \"w:1\" }}], volumes: [{{ name: f, volume: {{ name: files }} }}] }}
update: {{ order: {order} }}"
            ),
        );
        w.settle();
        assert_eq!(w.placed("web"), ["n1"]);

        // It runs while its data is copied, and no replacement waits for it.
        w.ask("files", Some("n2"));
        w.settle();
        assert_eq!(
            w.migration("files"),
            Some(("n2".to_owned(), Copying)),
            "{order}"
        );
        assert_eq!(w.wanted("web"), ["web-1-1"], "{order}");
        assert_eq!(w.placed("web"), ["n1"], "{order}");
        // Copied: it stops, the rest follows, and its next task runs there.
        w.migrate();
        w.settle();
        assert_eq!(
            w.migration("files"),
            Some(("n2".to_owned(), Finishing)),
            "{order}"
        );
        w.migrate();
        w.settle();
        assert_eq!(w.volume_node("files"), "n2", "{order}");
        assert_eq!(w.placed("web"), ["n2"], "{order}");
    }
}

#[test]
fn an_ordinals_volumes_move_to_the_same_node() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    for n in ["n1", "n2", "n3"] {
        w.node(n, &[]);
    }
    let two = STATEFUL.replace("replicas: 3", "replicas: 1").replace(
        "volumes: [{ name: data, claim: { size: 1G } }]",
        "volumes: [{ name: data, claim: { size: 1G } }, { name: wal, claim: { size: 1G } }]",
    );
    w.service("db", &two);
    w.settle();
    let home = w.placed_task("db-0-1").spec.node.clone();
    let to = if home == "n3" { "n2" } else { "n3" };
    // One asked elsewhere, then its node drains: the other follows it,
    // not to the node with the fewest ordinals.
    w.ask("data-db-0", Some(to));
    w.settle();
    w.availability(&home, Availability::Drain);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Copying)));
    assert_eq!(w.migration("wal-db-0"), Some((to.to_owned(), Copying)));
}

#[test]
fn a_drain_moves_a_volume_asked_to_be_there_and_it_comes_back() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 1"));
    w.settle();
    let home = w.placed_task("db-0-1").spec.node.clone();
    let other = if home == "n1" { "n2" } else { "n1" };
    w.ask("data-db-0", Some(&home));
    w.availability(&home, Availability::Drain);
    for _ in 0..2 {
        w.settle();
        w.migrate();
    }
    w.settle();
    assert_eq!(w.volume_node("data-db-0"), other);
    assert_eq!(
        w.migration("data-db-0"),
        None,
        "stays while its node drains"
    );
    w.availability(&home, Availability::Active);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((home.clone(), Copying)));
    for _ in 0..2 {
        w.migrate();
        w.settle();
    }
    assert_eq!(w.volume_node("data-db-0"), home);
    assert_eq!(w.running(), ["db-0-3"]);
}

#[test]
fn a_new_volume_asked_to_be_on_a_node_takes_its_first_task_there() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.volume("pgdata", "");
    w.ask("pgdata", Some("n2"));
    w.service(
        "db",
        "replicas: 1\npod: { containers: [{ name: db, image: \"pg:17\" }], volumes: [{ name: data, volume: { name: pgdata } }] }",
    );
    w.settle();
    assert_eq!(w.placed("db"), ["n2"]);
    assert_eq!(w.volume_node("pgdata"), "n2", "bound by its first task");
}

/// A task rejected because its image offers nothing for its node's
/// platform keeps the service's tasks off nodes of that platform, until
/// the service runs other images.
#[test]
fn images_for_another_platform_stay_off_its_nodes() {
    let mut w = World::new();
    for (name, arch) in [("amd", "amd64"), ("arm", "arm64")] {
        w.node(name, &[]);
        w.node_mut(name).status.platform.os = "freebsd".into();
        w.node_mut(name).status.platform.arch = arch.into();
    }
    w.service("web", &web("web:1", ""));
    w.settle();
    assert_eq!(w.placed("web"), ["amd", "arm"]);

    let on_arm = w
        .tasks
        .iter()
        .find(|t| t.spec.node == "arm")
        .map(|t| t.object.metadata.name.clone())
        .unwrap();
    let version = w.next();
    let t = w
        .tasks
        .iter_mut()
        .find(|t| t.object.metadata.name == on_arm)
        .unwrap();
    t.status = TaskStatus {
        state: TaskState::Rejected,
        message: "pulling web:1: no image for freebsd/arm64".into(),
        wrong_platform: Some(legion_api::node::Platform {
            os: "freebsd".into(),
            arch: "arm64".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    t.object.status = serde_json::to_value(&t.status).unwrap();
    t.object.metadata.version = version;
    w.settle();
    w.now += Duration::from_secs(10);
    w.settle();
    assert_eq!(w.placed("web"), ["amd", "amd"]);
    let scaled = |n: u32| web("web:1", "").replace("replicas: 2", &format!("replicas: {n}"));
    w.service("web", &scaled(3));
    w.settle();
    assert_eq!(w.placed("web"), ["amd", "amd", "amd"]);
    // The platform as it was: a node that runs Linux images now may try.
    w.node_mut("arm").status.platform.linux = true;
    w.service("web", &scaled(4));
    w.settle();
    assert_eq!(w.placed("web"), ["amd", "amd", "amd", "arm"]);
    w.node_mut("arm").status.platform.linux = false;
    w.service("web", &web("web:1", ""));
    w.settle();

    // Other images may run there.
    w.service("web", &web("web:2", ""));
    w.now += Duration::from_secs(60);
    w.settle();
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.images("web"), ["web:2", "web:2"]);
    assert!(
        w.placed("web").contains(&"arm".to_owned()),
        "{:?}",
        w.placed("web")
    );
}

#[test]
fn a_stateful_update_does_not_wait_on_an_unready_ordinal_below() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("db", STATEFUL);
    w.settle();
    // Ordinal 1 runs but is not ready: ordinal 2's new task could not
    // start, so ordinal 2 keeps its old one, and ordinal 1 goes first.
    let version = w.next();
    let t = w
        .tasks
        .iter_mut()
        .find(|t| t.object.metadata.name == "db-1-1")
        .unwrap();
    t.status.ready = false;
    t.object.status = serde_json::to_value(&t.status).unwrap();
    t.object.metadata.version = version;
    w.service("db", &STATEFUL.replace("pg:17", "pg:18"));
    w.agents = false;
    w.step();
    assert_eq!(w.wanted("db"), ["db-0-1", "db-2-1"], "db-1-1 stops");
    w.agents = true;
    w.settle();
    assert_eq!(w.images("db"), ["pg:18", "pg:18", "pg:18"]);
    assert_eq!(w.running(), ["db-0-2", "db-1-2", "db-2-2"]);
}

#[test]
fn a_drain_waits_for_data_held_on_the_node() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    let iscsi =
        serde_json::json!({ "driver": "iscsi", "iscsi": { "portal": "a", "target": "iqn.x" } });
    w.volume_of("block", iscsi.clone(), "n2");
    // Started first, the replacement could never have the volume n2
    // holds: the task stops first all the same.
    w.service(
        "db",
        "replicas: 1
update: { order: start-first }
pod: { containers: [{ name: db, image: \"pg:17\" }], volumes: [{ name: data, volume: { name: block } }] }",
    );
    w.settle();
    assert_eq!(w.placed("db"), ["n2"]);
    w.availability("n2", Availability::Drain);
    w.settle();
    assert!(w.placed("db").is_empty());
    w.volume_of("block", iscsi, "");
    w.settle();
    assert_eq!(w.placed("db"), ["n1"]);

    // Data that stays on its node keeps its task there until moved.
    w.volume("files", "n1");
    w.service(
        "web",
        "replicas: 1
pod: { containers: [{ name: web, image: \"web:1\" }], volumes: [{ name: f, volume: { name: files } }] }",
    );
    w.settle();
    assert_eq!(w.placed("web"), ["n1"]);
    w.availability("n2", Availability::Active);
    w.availability("n1", Availability::Drain);
    w.settle();
    assert_eq!(w.placed("web"), ["n1"]);
    assert_eq!(w.wanted("web"), ["web-1-1"]);
}

#[test]
fn an_overtaken_update_leaves_room_for_the_next() {
    let mut w = World::new();
    w.node("n1", &[]);
    let spec = |image: &str| {
        format!(
            "replicas: 1
update: {{ order: start-first }}
pod: {{ containers: [{{ name: web, image: \"{image}\", resources: {{ requests: {{ cpu: \"2\" }} }} }}] }}"
        )
    };
    w.service("web", &spec("web:1"));
    w.settle();
    // n1 has room for two: the old task and one new one.
    w.agents = false;
    w.service("web", &spec("web:2"));
    w.step();
    w.service("web", &spec("web:3"));
    w.step();
    w.agents = true;
    w.settle();
    assert_eq!(w.running(), ["web-1-3"]);
    assert_eq!(w.images("web"), ["web:3"]);
}

#[test]
fn going_back_to_a_rolled_back_spec_is_a_new_update() {
    let mut w = World::new();
    w.node("n1", &[]);
    let spec = format!("{STATEFUL}\nupdate: {{ snapshot: true, failureAction: rollback }}");
    w.service("db", &spec);
    w.settle();
    w.service("db", &spec.replace("pg:17", "pg:18"));
    w.settle();
    w.fail("db-0-2");
    for _ in 0..12 {
        w.now += Duration::from_secs(1);
        w.settle();
    }
    assert_eq!(w.update("db").0, "rolled-back");
    // pg:18 again: an update, with a snapshot of its own, not a rollback
    // to the one the rollback dropped.
    w.now += Duration::from_secs(60);
    w.service("db", &spec.replace("pg:17", "pg:18"));
    w.settle();
    let u = w.status("db").update.unwrap();
    assert_eq!(u.state.as_str(), "updating");
    let snapshot = u.snapshot.unwrap();
    assert_ne!(snapshot, "legion-update-2");
    let steps: Vec<_> = w
        .tasks
        .iter()
        .filter(|t| t.status.state == TaskState::Running)
        .map(|t| t.spec.snapshot.clone().unwrap())
        .collect();
    assert!(!steps.is_empty());
    assert!(steps.iter().all(|s| !s.restore && s.name == snapshot));
}

#[test]
fn a_replaced_run_goes_though_its_status_changed() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.cron_job("report", &report("concurrencyPolicy: replace"));
    w.settle();
    w.advance(4 * 60);
    w.settle();
    let first = run("2026-10-28T09:35:00Z");
    assert_eq!(w.job_names(), std::slice::from_ref(&first));
    // Its task fails as the next run comes due: the pass that replaces
    // the Job also has its status to write.
    w.fail(&format!("{first}-1-1"));
    w.advance(5 * 60);
    w.settle();
    assert_eq!(w.job_names(), [run("2026-10-28T09:40:00Z")]);
}

#[test]
fn a_global_job_finishes_without_a_node_that_never_ran_it() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node_mut("n1").status.allocatable.cpu = Cpu(1000);
    w.job(
        "scan",
        "mode: global\npod: { containers: [{ name: s, image: \"s:1\", resources: { requests: { cpu: \"2\" } } }] }",
    );
    w.settle();
    assert_eq!(w.running(), ["scan-n2-1"]);
    // n1 takes no new task now: its task, never placed, is not kept.
    w.availability("n1", Availability::Pause);
    w.end("scan-n2-1", TaskState::Complete);
    w.settle();
    assert_eq!(w.job_status("scan").state.as_str(), "complete");
}

#[test]
fn stateful_data_leaves_a_node_whose_taints_evict_its_tasks() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 1"));
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let to = if from == "n1" { "n2" } else { "n1" };
    w.taint(&from, "broken", TaintEffect::NoExecute);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Copying)));
    w.migrate();
    w.settle();
    w.migrate();
    w.settle();
    assert_eq!(w.volume_node("data-db-0"), to);
    assert_eq!(w.placed("db"), [to]);
}

#[test]
fn stateful_data_moves_where_its_task_has_room() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node("n3", &[]);
    w.node_mut("n2").status.allocatable.cpu = Cpu(1000);
    let spec = STATEFUL.replace("replicas: 3", "replicas: 1").replace(
        "image: \"pg:17\"",
        "image: \"pg:17\", resources: { requests: { cpu: \"3\" } }",
    );
    w.service("db", &spec);
    w.settle();
    assert_eq!(w.placed("db"), ["n1"]);
    // n2 comes first, but has no room for the task: n3 has.
    w.availability("n1", Availability::Drain);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some(("n3".to_owned(), Copying)));
}

#[test]
fn tasks_sharing_a_volume_new_to_any_node_go_to_one_node() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.volume("files", "");
    w.agents = false;
    w.service(
        "web",
        "replicas: 2
pod: { containers: [{ name: web, image: \"web:1\" }], volumes: [{ name: f, volume: { name: files } }] }",
    );
    w.step();
    let nodes: Vec<&str> = w.tasks.iter().map(|t| t.spec.node.as_str()).collect();
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[0], nodes[1], "{:?}", w.tasks());
}

#[test]
fn a_task_joins_one_placed_before_its_volume_was_claimed() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.volume("files", "");
    w.agents = false;
    let pod = "pod: { containers: [{ name: web, image: \"web:1\" }], volumes: [{ name: f, volume: { name: files } }] }";
    w.service(
        "web",
        &format!(
            "replicas: 1
{pod}"
        ),
    );
    w.step();
    // The first task's node has not claimed the Volume yet.
    w.service(
        "web",
        &format!(
            "replicas: 2
{pod}"
        ),
    );
    w.step();
    let nodes: Vec<&str> = w.tasks.iter().map(|t| t.spec.node.as_str()).collect();
    assert_eq!(nodes.len(), 2);
    assert_eq!(nodes[0], nodes[1], "{:?}", w.tasks());
}

#[test]
fn replicas_scaled_away_and_back_have_new_names() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service("web", &format!("replicas: 3\n{POD}"));
    w.settle();
    w.service("web", &format!("replicas: 1\n{POD}"));
    w.settle();
    assert_eq!(w.running(), ["web-1-1"]);
    w.service("web", &format!("replicas: 3\n{POD}"));
    w.settle();
    assert_eq!(w.running(), ["web-1-1", "web-2-2", "web-3-2"]);
}

#[test]
fn going_forward_again_during_a_rollback_is_a_new_update() {
    let mut w = World::new();
    w.node("n1", &[]);
    let spec = format!("{STATEFUL}\nupdate: {{ snapshot: true, failureAction: rollback }}");
    w.service("db", &spec);
    w.settle();
    w.service("db", &spec.replace("pg:17", "pg:18"));
    w.settle();
    w.fail("db-0-2");
    w.settle();
    w.settle();
    assert_eq!(w.update("db").0, "rolling-back");
    // pg:18 again before the rollback is over: an update with a snapshot
    // of its own, not a rollback that restores the old one.
    w.service("db", &spec.replace("pg:17", "pg:18"));
    w.settle();
    let u = w.status("db").update.unwrap();
    assert_eq!(u.state.as_str(), "updating");
    let snapshot = u.snapshot.unwrap();
    assert_ne!(snapshot, "legion-update-2");
    for _ in 0..12 {
        w.now += Duration::from_secs(1);
        w.settle();
    }
    let steps: Vec<_> = w
        .tasks
        .iter()
        .filter(|t| {
            t.status.state == TaskState::Running && t.spec.pod.containers[0].image == "pg:18"
        })
        .map(|t| t.spec.snapshot.clone().unwrap())
        .collect();
    // Those the rollback had not reached yet stay; none restores.
    assert_eq!(steps.len(), 3, "{steps:?}");
    assert!(steps.iter().all(|s| !s.restore), "{steps:?}");
    assert!(steps.iter().any(|s| s.name == snapshot), "{steps:?}");
    assert_eq!(w.update("db").0, "completed");
}

/// One pass whose write of the CronJob's status is lost, as a version
/// conflict loses it; the rest goes in.
fn pass_losing_cron_status(w: &mut World) {
    let p = w.plan();
    let actions = p
        .actions
        .into_iter()
        .filter(|a| !matches!(a, Action::Update(o, _) if o.kind == Kind::CronJob))
        .collect();
    w.apply(actions);
}

#[test]
fn a_run_made_by_a_pass_whose_status_was_lost_goes_on() {
    for policy in ["replace", "forbid", "allow"] {
        let mut w = World::new();
        w.node("n1", &[]);
        w.cron_job("report", &report(&format!("concurrencyPolicy: {policy}")));
        w.settle();
        w.advance(4 * 60);
        pass_losing_cron_status(&mut w);
        let first = run("2026-10-28T09:35:00Z");
        assert_eq!(w.job_names(), std::slice::from_ref(&first), "{policy}");
        let uid = w.jobs.jobs[0].object.metadata.uid.clone();
        w.settle();
        // The same Job, neither replaced nor called skipped.
        assert_eq!(w.job_names(), std::slice::from_ref(&first), "{policy}");
        assert_eq!(w.jobs.jobs[0].object.metadata.uid, uid, "{policy}");
        let st = w.cron_status("report");
        assert_eq!(st.message, "", "{policy}");
        assert_eq!(st.last_job, first, "{policy}");
        assert_eq!(st.last_schedule.as_deref(), Some("2026-10-28T09:35:00Z"));
    }
}

#[test]
fn a_run_due_as_the_last_one_finishes_is_not_skipped() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.cron_job("report", &report("concurrencyPolicy: forbid"));
    w.settle();
    w.advance(4 * 60);
    w.settle();
    let first = run("2026-10-28T09:35:00Z");
    // Its task completes, and the pass that sees it is also the one the
    // next run is due in.
    w.end(&format!("{first}-1-1"), TaskState::Complete);
    w.advance(5 * 60);
    w.settle();
    let second = run("2026-10-28T09:40:00Z");
    assert!(
        w.job_names().contains(&second),
        "{:?}",
        w.cron_status("report")
    );
    assert_eq!(w.cron_status("report").message, "");
}

#[test]
fn a_global_job_waits_for_a_closed_node_whose_task_failed() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.job("scan", &job("mode: global\nbackoffLimit: 3"));
    w.settle();
    assert_eq!(w.running(), ["scan-n1-1", "scan-n2-1"]);
    // n1 takes no new task as its task fails with retries left, and n2's
    // completes: the Job is not done on n1.
    w.availability("n1", Availability::Pause);
    w.fail("scan-n1-1");
    w.end("scan-n2-1", TaskState::Complete);
    w.settle();
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.job_status("scan").state.as_str(), "running");
    // Open again, n1 runs it again, and the Job completes.
    w.availability("n1", Availability::Active);
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.running(), ["scan-n1-2"]);
    w.end("scan-n1-2", TaskState::Complete);
    w.settle();
    assert_eq!(w.job_status("scan").state.as_str(), "complete");
}

impl World {
    /// The task `name` runs but is not ready, as its agent would report.
    fn unready(&mut self, name: &str) {
        let version = self.next();
        let t = self
            .tasks
            .iter_mut()
            .find(|t| t.object.metadata.name == name)
            .unwrap();
        t.status.ready = false;
        t.object.status = serde_json::to_value(&t.status).unwrap();
        t.object.metadata.version = version;
    }

    /// The tasks told to run, with their nodes, sorted.
    fn told_to_run(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .tasks
            .iter()
            .filter(|t| {
                t.spec.desired_state == DesiredState::Running && !t.status.state.is_terminal()
            })
            .map(|t| format!("{} {}", t.object.metadata.name, t.spec.node))
            .collect();
        v.sort();
        v
    }
}

#[test]
fn a_start_first_drain_stops_an_unready_task_first() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.availability("n2", Availability::Pause);
    w.service(
        "web",
        &format!("replicas: 1\nupdate: {{ order: start-first }}\n{POD}"),
    );
    w.settle();
    w.availability("n2", Availability::Active);
    assert_eq!(w.told_to_run(), ["web-1-1 n1"]);
    // Not ready, it keeps nothing available: it stops as a stop-first
    // drain would stop it, and its replacement takes over.
    w.unready("web-1-1");
    w.availability("n1", Availability::Drain);
    w.agents = false;
    w.step();
    assert!(w.told_to_run().is_empty(), "{:?}", w.told_to_run());
    w.agents = true;
    w.settle();
    assert_eq!(w.told_to_run(), ["web-1-2 n2"]);
}

#[test]
fn an_unready_replacement_on_a_draining_node_is_not_joined_by_a_third() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.availability("n2", Availability::Pause);
    let spec = |image: &str| {
        format!(
            "replicas: 1\nupdate: {{ order: start-first }}\npod: {{ containers: [{{ name: web, image: \"{image}\" }}] }}"
        )
    };
    w.service("web", &spec("web:1"));
    w.settle();
    // The update's task goes to n2, and runs there unready.
    w.availability("n2", Availability::Active);
    w.availability("n1", Availability::Pause);
    w.agents = false;
    w.service("web", &spec("web:2"));
    w.step();
    w.agents = true;
    w.agents();
    w.agents = false;
    w.unready("web-1-2");
    assert_eq!(w.told_to_run(), ["web-1-1 n1", "web-1-2 n2"]);
    // n2 drains: the unready one goes, and the old one stays ready.
    w.availability("n1", Availability::Active);
    w.availability("n2", Availability::Drain);
    w.step();
    assert_eq!(w.told_to_run(), ["web-1-1 n1"]);
    w.agents = true;
    w.settle();
    assert_eq!(w.images("web"), ["web:2"]);
}

#[test]
fn stateful_data_asked_onto_a_node_that_evicts_it_stays_away() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 1"));
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let to = if from == "n1" { "n2" } else { "n1" };
    // Asked to be where it is, whose taints then evict its task: it
    // leaves, and does not come back while they do.
    w.ask("data-db-0", Some(&from));
    w.taint(&from, "broken", TaintEffect::NoExecute);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Copying)));
    w.migrate();
    w.settle();
    w.migrate();
    w.settle();
    assert_eq!(w.volume_node("data-db-0"), to);
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(w.placed("db"), [to]);
}

#[test]
fn stateful_data_moving_to_a_node_that_starts_to_evict_it_stays() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 1"));
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let to = if from == "n1" { "n2" } else { "n1" };
    w.ask("data-db-0", Some(to));
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Copying)));
    // Its task could not run there: the copy is dropped, and none starts.
    w.taint(to, "broken", TaintEffect::NoExecute);
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(w.volume_node("data-db-0"), from);
    assert_eq!(w.placed("db"), [from]);
}

#[test]
fn a_volume_on_a_draining_node_follows_a_new_ask() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node("n3", &[]);
    w.volume("logs", "n1");
    w.availability("n1", Availability::Drain);
    w.ask("logs", Some("n2"));
    w.settle();
    assert_eq!(w.migration("logs"), Some(("n2".to_owned(), Copying)));
    // Not a stateful service's: the drain does not hold it to n2.
    w.ask("logs", Some("n3"));
    w.settle();
    assert_eq!(w.migration("logs"), Some(("n3".to_owned(), Copying)));
}

#[test]
fn a_global_job_waits_for_a_closed_node_whose_task_was_rejected() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.job("scan", &job("mode: global\nbackoffLimit: 3"));
    w.settle();
    assert_eq!(w.running(), ["scan-n1-1", "scan-n2-1"]);
    // Rejected (a pull that failed, say) as n1 closes: retried once n1
    // opens, and not before.
    w.availability("n1", Availability::Pause);
    w.end("scan-n1-1", TaskState::Rejected);
    w.end("scan-n2-1", TaskState::Complete);
    w.settle();
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.job_status("scan").state.as_str(), "running");
    assert!(
        !w.tasks().iter().any(|t| t.starts_with("scan-n1-2")),
        "{:?}",
        w.tasks()
    );
    w.availability("n1", Availability::Active);
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.running(), ["scan-n1-2"]);
    w.end("scan-n1-2", TaskState::Complete);
    w.settle();
    assert_eq!(w.job_status("scan").state.as_str(), "complete");
}

#[test]
fn a_global_job_does_not_wait_for_a_closed_node_without_its_platform() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.job("scan", &job("mode: global\nbackoffLimit: 3"));
    w.settle();
    w.availability("n1", Availability::Pause);
    let platform = w.node_mut("n1").status.platform.clone();
    let version = w.next();
    let t = w
        .tasks
        .iter_mut()
        .find(|t| t.object.metadata.name == "scan-n1-1")
        .unwrap();
    t.status = TaskStatus {
        state: TaskState::Rejected,
        message: "no image for its platform".into(),
        wrong_platform: Some(platform),
        ..Default::default()
    };
    t.object.status = serde_json::to_value(&t.status).unwrap();
    t.object.metadata.version = version;
    w.end("scan-n2-1", TaskState::Complete);
    w.settle();
    assert_eq!(w.job_status("scan").state.as_str(), "complete");
}

#[test]
fn a_global_task_never_placed_on_a_node_that_closes_goes() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node_mut("n1").status.allocatable.cpu = Cpu(1000);
    w.service(
        "agent",
        "mode: global\npod: { containers: [{ name: a, image: \"a:1\", resources: { requests: { cpu: \"2\" } } }] }",
    );
    w.settle();
    assert_eq!(w.placed("agent"), ["n2"]);
    assert!(
        w.tasks()
            .iter()
            .any(|t| t.starts_with("agent-n1-1 pending"))
    );
    w.availability("n1", Availability::Pause);
    w.settle();
    assert!(
        w.tasks().contains(&"agent-n1-1 shutdown n1".to_owned()),
        "{:?}",
        w.tasks()
    );
    assert_eq!(w.placed("agent"), ["n2"]);
}

#[test]
fn stateful_data_leaving_a_draining_node_follows_a_new_ask() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node("n3", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 1"));
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    w.availability(&from, Availability::Drain);
    w.settle();
    let (chosen, _) = w.migration("data-db-0").unwrap();
    let other = ["n1", "n2", "n3"]
        .into_iter()
        .find(|n| *n != from && *n != chosen)
        .unwrap();
    // The drain chose a node; asked for another that can take it, the
    // Volume goes there instead.
    w.ask("data-db-0", Some(other));
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((other.to_owned(), Copying)));
}

#[test]
fn stateful_data_goes_only_where_its_task_may_run() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[("disk", "ssd")]);
    w.node("n2", &[]);
    w.node("n3", &[("disk", "ssd")]);
    w.availability("n3", Availability::Pause);
    let spec = format!(
        "{}\nplacement: {{ constraints: [\"node.labels.disk == ssd\"] }}",
        STATEFUL.replace("replicas: 3", "replicas: 1")
    );
    w.service("db", &spec);
    w.settle();
    assert_eq!(w.placed("db"), ["n1"]);
    // Asked onto a node its constraints keep it off: nothing moves.
    w.ask("data-db-0", Some("n2"));
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(w.placed("db"), ["n1"]);
    // Moving to one that then takes no new tasks: the copy is dropped.
    w.availability("n3", Availability::Active);
    w.ask("data-db-0", Some("n3"));
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some(("n3".to_owned(), Copying)));
    w.taint("n3", "full", TaintEffect::NoSchedule);
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(w.volume_node("data-db-0"), "n1");
    assert_eq!(w.placed("db"), ["n1"]);
}

/// A move copied while its task ran, whose node is lost before the task
/// was seen to stop: the pod may still write there, so the move doesn't
/// finish until the node is back and says the task stopped.
#[test]
fn a_move_waits_for_a_task_orphaned_before_it_was_seen_to_stop() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 1"));
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let to = if from == "n1" { "n2" } else { "n1" };
    w.ask("data-db-0", Some(to));
    w.settle();
    w.migrate();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Copied)));
    // Cut off before its agent stops the task.
    w.agents = false;
    w.state(&from, NodeState::Down);
    w.step();
    w.step();
    assert_eq!(w.placed_task("db-0-1").status.state, TaskState::Orphaned);
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Copied)));
    w.state(&from, NodeState::Ready);
    w.step();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Copied)));
    // The node says it stopped: the move finishes.
    w.agents = true;
    w.end("db-0-1", TaskState::Shutdown);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Finishing)));
}

#[test]
fn a_move_whose_old_node_is_removed_keeps_the_copy() {
    use legion_api::volume::MigrationPhase::*;
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.service("db", &STATEFUL.replace("replicas: 3", "replicas: 1"));
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let to = if from == "n1" { "n2" } else { "n1" };
    w.ask("data-db-0", Some(to));
    w.settle();
    w.migrate();
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Finishing)));
    // Down, it may come back with the latest data: the move waits.
    w.state(&from, NodeState::Down);
    w.settle();
    assert_eq!(w.migration("data-db-0"), Some((to.to_owned(), Finishing)));
    // Removed, its data went with it: the full copy is the Volume.
    w.nodes.retain(|n| n.object.metadata.name != from);
    w.settle();
    assert_eq!(w.migration("data-db-0"), None);
    assert_eq!(w.volume_node("data-db-0"), to);
    assert_eq!(w.placed("db"), [to]);
}

/// What `security.allow` of namespace shop lets its containers loosen.
fn allow(w: &mut World, yaml: &str) {
    w.namespaces
        .security
        .insert("shop".into(), serde_yaml_ng::from_str(yaml).unwrap());
}

const NO_RAW_SOCKETS: &str = "namespace shop does not allow its containers' jails rawSockets";

/// Admitted while its namespace allowed raw sockets: once it no longer
/// does, nothing new of it starts, while what runs is left.
#[test]
fn a_namespace_tightened_since_admission_starts_nothing_new_it_refuses() {
    let mut w = World::new();
    w.node("n1", &[]);
    allow(&mut w, "allow: [rawSockets]");
    let ping = |n: u32| {
        format!(
            "replicas: {n}\npod: {{ containers: [{{ name: p, image: \"ping:1\", \
             security: {{ allow: [rawSockets] }} }}] }}"
        )
    };
    w.service("ping", &ping(2));
    w.settle();
    assert_eq!(w.running().len(), 2);

    allow(&mut w, "{}");
    w.settle();
    assert_eq!(w.running().len(), 2, "what runs is left");
    w.service("ping", &ping(3));
    w.job(
        "probe",
        "pod: { containers: [{ name: p, image: \"ping:1\", security: { allow: [rawSockets] } }] }",
    );
    w.settle();
    assert_eq!(w.running().len(), 2);
    let pending: Vec<(&str, &str)> = w
        .tasks
        .iter()
        .filter(|t| t.status.state == TaskState::Pending)
        .map(|t| (t.object.metadata.name.as_str(), t.status.message.as_str()))
        .collect();
    assert_eq!(
        pending,
        [("ping-3-1", NO_RAW_SOCKETS), ("probe-1-1", NO_RAW_SOCKETS)]
    );

    // Allowed again, they start.
    allow(&mut w, "allow: [rawSockets]");
    w.settle();
    assert_eq!(w.running().len(), 4);
}

/// A run due while its namespace no longer allows what its Job loosens is
/// skipped, as a late one is, and not tried again before the next.
#[test]
fn a_cron_job_skips_runs_its_namespace_no_longer_allows() {
    let mut w = World::new();
    w.node("n1", &[]);
    allow(&mut w, "allow: [rawSockets]");
    w.cron_job(
        "report",
        "schedule: \"*/5 * * * *\"\njob:\n  pod: { containers: [{ name: r, image: \"tools:1\", \
         security: { allow: [rawSockets] } }] }",
    );
    w.settle();
    w.advance(4 * 60);
    w.settle();
    let first = run("2026-10-28T09:35:00Z");
    assert_eq!(w.job_names(), std::slice::from_ref(&first));
    complete_job(&mut w, &first);

    allow(&mut w, "{}");
    w.advance(5 * 60);
    w.settle();
    assert_eq!(w.job_names(), std::slice::from_ref(&first), "no new run");
    let st = w.cron_status("report");
    assert_eq!(st.last_schedule.as_deref(), Some("2026-10-28T09:40:00Z"));
    assert_eq!(
        st.message,
        format!("skipped the run due at 2026-10-28T09:40:00Z: {NO_RAW_SOCKETS}")
    );
    assert_eq!(w.wake(), Some(w.now + Duration::from_secs(5 * 60)));

    // Allowed again, the next run is made.
    allow(&mut w, "allow: [rawSockets]");
    w.advance(5 * 60);
    w.settle();
    assert_eq!(w.job_names(), [first.clone(), run("2026-10-28T09:45:00Z")]);
}

/// Placed but not started when its namespace stops allowing what it
/// loosens: it is stopped, and its replacement waits. One already starting
/// (its init containers run) is left, as a running one is.
#[test]
fn a_task_not_yet_started_when_its_namespace_tightens_does_not_start() {
    let mut w = World::new();
    w.node("n1", &[]);
    allow(&mut w, "allow: [rawSockets]");
    w.agents = false;
    w.service(
        "ping",
        "replicas: 2\npod: { containers: [{ name: p, image: \"ping:1\", \
         security: { allow: [rawSockets] } }] }",
    );
    w.settle();
    assert_eq!(w.tasks(), ["ping-1-1 assigned n1", "ping-2-1 assigned n1"]);
    let t = w
        .tasks
        .iter_mut()
        .find(|t| t.object.metadata.name == "ping-2-1")
        .unwrap();
    t.status.state = TaskState::Starting;
    t.object.status = serde_json::to_value(&t.status).unwrap();

    allow(&mut w, "{}");
    w.settle();
    let desired = |w: &World, name: &str| {
        let t = w.tasks.iter().find(|t| t.object.metadata.name == name);
        t.unwrap().spec.desired_state
    };
    assert_eq!(desired(&w, "ping-1-1"), DesiredState::Shutdown);
    assert_eq!(desired(&w, "ping-2-1"), DesiredState::Running);

    w.agents = true;
    w.settle();
    assert_eq!(
        w.tasks(),
        [
            "ping-1-1 shutdown n1",
            "ping-1-2 pending ",
            "ping-2-1 running n1"
        ]
    );
    let t = w
        .tasks
        .iter()
        .find(|t| t.object.metadata.name == "ping-1-2");
    assert_eq!(t.unwrap().status.message, NO_RAW_SOCKETS);
}

#[test]
fn a_stopped_service_runs_nothing_and_starts_again_as_it_was() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    let web = "replicas: 3
pod: { containers: [{ name: a, image: \"a:1\" }] }";
    let agent = "mode: global
pod: { containers: [{ name: a, image: \"a:1\" }] }";
    w.service("web", web);
    w.service("agent", agent);
    w.settle();
    assert_eq!(w.running().len(), 5);

    // A paused node keeps a global task, but not one of a stopped service.
    w.availability("n1", Availability::Pause);
    w.service(
        "web",
        &format!(
            "{web}
stopped: true"
        ),
    );
    w.service(
        "agent",
        &format!(
            "{agent}
stopped: true"
        ),
    );
    w.settle();
    assert!(w.running().is_empty(), "{:?}", w.tasks());
    assert_eq!(w.status("web").desired, 0);
    assert_eq!(w.status("agent").desired, 0);

    // Started, it runs as many as before, on the nodes that take them.
    w.availability("n1", Availability::Active);
    w.service("web", web);
    w.service("agent", agent);
    w.settle();
    assert_eq!(w.status("web").desired, 3);
    assert_eq!(w.status("agent").desired, 2);
    assert_eq!(w.running().len(), 5);
}

/// A paused service's tasks are told to pause where their node's agent
/// reads it (protocol 3), and run on elsewhere; none is replaced, and
/// resumed, they are told to go on.
#[test]
fn a_paused_service_pauses_its_tasks_on_nodes_that_can() {
    let mut w = World::new();
    w.node("new", &[]);
    w.node("old", &[]);
    w.nodes[0].status.protocol = legion_api::protocol::Protocol::current();
    let agent = "mode: global
pod: { containers: [{ name: a, image: \"a:1\" }] }";
    w.service("agent", agent);
    w.settle();
    assert_eq!(w.running().len(), 2);
    let before = w.tasks();

    w.service(
        "agent",
        &format!(
            "{agent}
paused: true"
        ),
    );
    w.settle();
    let paused = |w: &World, node: &str| {
        w.tasks
            .iter()
            .find(|t| t.spec.node == node && t.spec.desired_state == DesiredState::Running)
            .map(|t| t.spec.paused)
    };
    assert_eq!(paused(&w, "new"), Some(true));
    assert_eq!(
        paused(&w, "old"),
        Some(false),
        "an older agent would refuse it"
    );
    assert_eq!(w.tasks(), before, "the same tasks, none replaced");

    w.service("agent", agent);
    w.settle();
    assert_eq!(paused(&w, "new"), Some(false));
    assert_eq!(w.tasks(), before);
}

impl World {
    /// One pass of the planner over the world as it is, timed: how long it
    /// took and how many actions it planned.
    fn timed_pass(&mut self) -> (std::time::Duration, usize) {
        let started = std::time::Instant::now();
        let p = self.plan();
        (started.elapsed(), p.actions.len())
    }
}

/// PLAN.md phase 9: how long one planner pass takes as the cluster grows,
/// settled and after one Service's update. A measurement, not a check:
/// run it built for release, and read what it prints.
///
/// ```sh
/// cargo test -p legion-manager --release --lib reconciliation_time -- --ignored --nocapture
/// ```
#[test]
#[ignore = "a measurement: run with --release --ignored --nocapture"]
fn reconciliation_time_by_cluster_size() {
    eprintln!("nodes services tasks | settled pass (ms) | after an update (ms, actions)");
    for (nodes, services, replicas) in [(10, 50, 3), (50, 200, 3), (100, 500, 4), (200, 1000, 5)] {
        let mut w = World::new();
        for n in 0..nodes {
            w.node(&format!("n{n}"), &[]);
        }
        for s in 0..services {
            w.service(
                &format!("svc{s}"),
                &format!(
                    "replicas: {replicas}\npod: {{ containers: [{{ name: app, image: \"app:1\", \
                     resources: {{ requests: {{ cpu: 10m, memory: 16Mi }} }} }}] }}"
                ),
            );
        }
        w.settle();
        let tasks = w.running().len();
        assert_eq!(tasks, services * replicas, "all running");
        // The best of five, as the first warms caches.
        let settled = (0..5).map(|_| w.timed_pass()).min().unwrap();
        assert_eq!(settled.1, 0, "a settled world plans nothing");
        w.service(
            "svc0",
            &format!(
                "replicas: {replicas}\npod: {{ containers: [{{ name: app, image: \"app:2\", \
                 resources: {{ requests: {{ cpu: 10m, memory: 16Mi }} }} }}] }}"
            ),
        );
        let updated = w.timed_pass();
        eprintln!(
            "{nodes:5} {services:8} {tasks:5} | {:17.2} | {:.2}, {}",
            settled.0.as_secs_f64() * 1e3,
            updated.0.as_secs_f64() * 1e3,
            updated.1
        );
    }
}

/// The pending tasks of `service` and why they wait.
fn waiting(w: &World, service: &str) -> Vec<String> {
    w.tasks
        .iter()
        .filter(|t| {
            t.spec.service == service
                && t.status.state == TaskState::Pending
                && t.spec.desired_state == DesiredState::Running
        })
        .map(|t| t.status.message.clone())
        .collect()
}

/// Affinity keeps a service's tasks on nodes running another's, and
/// anti-affinity away from them, or from its own: one task per node.
/// Preferred, they only weigh in.
#[test]
fn affinity_keeps_tasks_near_or_away() {
    let mut w = World::new();
    for n in ["n1", "n2", "n3"] {
        w.node(n, &[]);
    }
    w.service(
        "db",
        "replicas: 1\npod: { containers: [{ name: d, image: \"d:1\" }] }",
    );
    w.settle();
    let db = w.placed("db");
    w.service(
        "cache",
        "replicas: 2\npod: { containers: [{ name: c, image: \"c:1\" }] }\n\
         placement: { affinity: [{ service: db, required: true }] }",
    );
    w.service(
        "web",
        "replicas: 4\npod: { containers: [{ name: w, image: \"w:1\" }] }\n\
         placement: { antiAffinity: [{ service: web, required: true }] }",
    );
    w.service(
        "batch",
        "replicas: 1\npod: { containers: [{ name: b, image: \"b:1\" }] }\n\
         placement: { antiAffinity: [{ service: db }] }",
    );
    w.settle();
    assert_eq!(w.placed("cache"), [db[0].clone(), db[0].clone()]);
    assert_eq!(w.placed("web"), ["n1", "n2", "n3"], "one per node");
    assert_eq!(waiting(&w, "web"), ["no node can run it: 3 anti-affinity"]);
    assert_ne!(w.placed("batch"), db, "preferred away from db");
    // Near a service that runs nowhere: waits, saying why.
    w.service(
        "lonely",
        "replicas: 1\npod: { containers: [{ name: l, image: \"l:1\" }] }\n\
         placement: { affinity: [{ service: nothing, required: true }] }",
    );
    w.settle();
    assert_eq!(waiting(&w, "lonely"), ["no node can run it: 3 affinity"]);
}

/// Higher priority is placed first, and with nowhere to run for want of
/// room it stops tasks of lower priority on one node; never those of the
/// same priority or higher.
#[test]
fn priority_places_first_and_preempts_lower() {
    let mut w = World::new();
    for n in ["n1", "n2"] {
        w.node(n, &[]);
        w.node_mut(n).status.allocatable.cpu = Cpu(1000);
    }
    let pod = |name: &str| {
        format!(
            "pod: {{ containers: [{{ name: {name}, image: \"{name}:1\", resources: {{ requests: {{ cpu: 800m }} }} }}] }}"
        )
    };
    w.service("low", &format!("replicas: 2\n{}", pod("low")));
    w.settle();
    assert_eq!(w.placed("low"), ["n1", "n2"]);
    // The same priority makes no room.
    w.service("peer", &format!("replicas: 1\n{}", pod("peer")));
    w.settle();
    assert_eq!(
        waiting(&w, "peer"),
        ["no node can run it: 2 insufficient resources"]
    );
    w.service(
        "high",
        &format!("replicas: 1\npriority: 10\n{}", pod("high")),
    );
    w.settle();
    assert_eq!(w.placed("high").len(), 1, "room made");
    assert_eq!(w.placed("low").len(), 1, "one task of low stopped for it");
    let low_waits = waiting(&w, "low");
    assert_eq!(low_waits.len(), 1);
    assert!(
        low_waits[0].starts_with("no node can run it"),
        "{low_waits:?}"
    );
    // A lower priority never takes it back.
    assert!(waiting(&w, "peer").len() == 1);
    assert_eq!(w.placed("high").len(), 1);
    // Placed first: given room for one, the higher of two waiting takes it.
    w.service(
        "high",
        &format!("replicas: 1\npriority: 10\n{}", pod("high")),
    );
    w.service(
        "peer",
        "replicas: 0\npod: { containers: [{ name: peer, image: \"peer:1\" }] }",
    );
    w.service("low", &format!("replicas: 0\n{}", pod("low")));
    w.settle();
    w.service(
        "urgent",
        &format!("replicas: 1\npriority: 5\n{}", pod("urgent")),
    );
    w.service("later", &format!("replicas: 1\n{}", pod("later")));
    w.settle();
    assert_eq!(w.placed("urgent").len(), 1);
    assert_eq!(w.placed("later"), Vec::<String>::new());
}

/// A stateful service whose ordinal must not run twice, its Volume with a
/// replica the leader may hand it to on its own.
const FAILOVER: &str = "mode: stateful\nreplicas: 1\npod: { onPartition: stop, stopGracePeriod: 3s, containers: [{ name: db, image: \"pg:17\" }], volumes: [{ name: data, claim: { size: 1G, replica: { failover: automatic } } }] }";

impl World {
    /// The leader's replicator, done: a copy of `volume`'s data, from the
    /// node holding it, on `on`.
    fn replicated(&mut self, volume: &str, on: &str) {
        let v = self
            .volumes
            .get_mut(&("shop".to_owned(), volume.to_owned()))
            .unwrap();
        v.status.replica = Some(legion_api::volume::ReplicaStatus {
            node: on.to_owned(),
            snapshot: "legion-replica-1000".into(),
            from: v.status.node.clone(),
            taken_ms: Some(1_000_000),
            ..Default::default()
        });
        v.object.status = serde_json::to_value(&v.status).unwrap();
    }

    fn volume_status(&self, volume: &str) -> legion_api::volume::VolumeStatus {
        self.volumes[&("shop".to_owned(), volume.to_owned())]
            .status
            .clone()
    }
}

#[test]
fn a_volume_fails_over_to_its_replica_once_its_node_has_stopped_writing() {
    let mut w = World::new();
    for n in ["n1", "n2", "n3"] {
        w.node(n, &[]);
    }
    w.service("db", FAILOVER);
    w.settle();
    let from = w.placed_task("db-0-1").spec.node.clone();
    let keeper = ["n1", "n2", "n3"].into_iter().find(|n| *n != from).unwrap();
    w.replicated("data-db-0", keeper);

    // Down, its task orphaned: its agent stops it within its stop grace
    // period of being cut off, so the Volume waits that and the margin.
    w.state(&from, NodeState::Down);
    w.settle();
    assert_eq!(w.placed_task("db-0-1").status.state, TaskState::Orphaned);
    assert_eq!(w.volume_status("data-db-0").node, from);
    assert!(w.wake().is_some(), "woken when the wait ends");
    w.now += Duration::from_secs(7);
    w.settle();
    assert_eq!(w.volume_status("data-db-0").node, from, "3 s and 5 more");
    w.now += Duration::from_secs(1);
    w.settle();
    let s = w.volume_status("data-db-0");
    assert_eq!(s.node, keeper, "carries on from the replica");
    assert!(
        s.promoted
            .starts_with(&format!("automatically, {from} being down")),
        "{}",
        s.promoted
    );
    assert_eq!(
        s.leftovers,
        std::slice::from_ref(&from),
        "the old copy to drop once it is back"
    );
    assert!(s.replica.is_none(), "a new one is made");
    assert!(s.lost.is_empty());

    // Its slot's next task runs where the data now is: the orphan, stopped
    // on a node it no longer has the data of, holds nothing.
    let next = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(0) && t.status.state == TaskState::Running)
        .expect("db-0 running again");
    assert_eq!(next.spec.node, keeper);
}

#[test]
fn a_volume_does_not_fail_over_while_anything_may_write_to_it() {
    let lost = |w: &mut World| {
        let from = w.placed_task("db-0-1").spec.node.clone();
        let keeper = ["n1", "n2", "n3"].into_iter().find(|n| *n != from).unwrap();
        w.replicated("data-db-0", keeper);
        (from, keeper)
    };
    let world = |spec: &str| {
        let mut w = World::new();
        for n in ["n1", "n2", "n3"] {
            w.node(n, &[]);
        }
        w.service("db", spec);
        w.settle();
        w
    };

    // Manual: only removing the node hands it over.
    let mut w = world(&FAILOVER.replace(", replica: { failover: automatic }", ", replica: {}"));
    let (from, _) = lost(&mut w);
    w.state(&from, NodeState::Down);
    w.settle();
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.volume_status("data-db-0").node, from, "manual");

    // Only suspect: the node may be back in a moment.
    let mut w = world(FAILOVER);
    let (from, _) = lost(&mut w);
    w.state(&from, NodeState::Suspect);
    w.settle();
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.volume_status("data-db-0").node, from, "suspect");

    // A Volume of its own asking for it, used by a task that runs on when
    // cut off: still writing, for all the leader knows (admission refuses
    // this for a claim, not for a Volume a service mounts).
    let mut w = World::new();
    for n in ["n1", "n2", "n3"] {
        w.node(n, &[]);
    }
    w.volume_of(
        "files",
        serde_json::json!({ "replica": { "failover": "automatic" } }),
        "n1",
    );
    w.service(
        "web",
        "replicas: 1\npod: { containers: [{ name: web, image: \"web:1\", volumeMounts: [{ name: f, path: /srv }] }], volumes: [{ name: f, volume: { name: files } }] }",
    );
    w.settle();
    assert_eq!(w.placed("web"), ["n1"], "where its Volume is");
    w.replicated("files", "n2");
    w.state("n1", NodeState::Down);
    w.settle();
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.volume_status("files").node, "n1", "onPartition: run");

    // A replica of data that moved since, or none yet: nothing to go on.
    let mut w = world(FAILOVER);
    let (from, keeper) = lost(&mut w);
    let v = w
        .volumes
        .get_mut(&("shop".to_owned(), "data-db-0".to_owned()))
        .unwrap();
    v.status.replica.as_mut().unwrap().from = keeper.to_owned();
    v.object.status = serde_json::to_value(&v.status).unwrap();
    w.state(&from, NodeState::Down);
    w.settle();
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(w.volume_status("data-db-0").node, from, "a stale replica");

    // The replica's node down too: nowhere to carry on.
    let mut w = world(FAILOVER);
    let (from, keeper) = lost(&mut w);
    w.state(&from, NodeState::Down);
    w.state(keeper, NodeState::Down);
    w.settle();
    w.now += Duration::from_secs(60);
    w.settle();
    assert_eq!(
        w.volume_status("data-db-0").node,
        from,
        "replica's node down"
    );
}

#[test]
fn automatic_failover_needs_pods_that_stop_when_cut_off() {
    let mut spec: ServiceSpec = legion_api::parse(
        &serde_yaml_ng::from_str::<serde_json::Value>(&FAILOVER.replace("onPartition: stop, ", ""))
            .unwrap(),
    )
    .unwrap();
    let e = spec.admit().unwrap_err();
    assert_eq!(e.path, "pod.onPartition", "{e:?}");
    let mut spec: ServiceSpec =
        legion_api::parse(&serde_yaml_ng::from_str::<serde_json::Value>(FAILOVER).unwrap())
            .unwrap();
    spec.admit().unwrap();
}

#[path = "dryrun_tests.rs"]
mod dryrun_tests;

impl World {
    /// Every running member of a replicated database says what an agent
    /// running its plugin would: the role its spec names (promoted when
    /// named primary), healthy, at `position(ordinal)` on `term`; or
    /// nothing, for the ordinals `silent` names.
    fn members_say(&mut self, term: u64, position: impl Fn(u32) -> u64, silent: &[u32]) {
        use legion_api::replication::{MemberReport, spi};
        self.memory.members = self
            .tasks
            .iter()
            .filter(|t| t.status.state == TaskState::Running)
            .filter_map(|t| {
                let r = t.spec.replication.as_ref()?;
                let i = t.spec.slot?;
                if silent.contains(&i) {
                    return None;
                }
                Some((
                    format!("shop/{}", t.object.metadata.name),
                    (
                        t.spec.node.clone(),
                        Duration::ZERO,
                        MemberReport {
                            task: format!("shop/{}", t.object.metadata.name),
                            member: format!("{}-{i}", t.spec.service),
                            applied: r.epoch,
                            status: Some(spi::Status {
                                role: r.role,
                                healthy: true,
                                streaming: r.role == spi::Role::Replica,
                                position: Some(spi::Position {
                                    term,
                                    offset: position(i),
                                }),
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                    ),
                ))
            })
            .collect();
    }

    fn replication(&self, service: &str) -> legion_api::replication::ReplicationStatus {
        self.status(service).replication.expect("replicated")
    }

    /// The role each running member's task is told, by ordinal.
    fn roles(&self, service: &str) -> BTreeMap<u32, String> {
        self.tasks
            .iter()
            .filter(|t| t.spec.service == service && active_running(t))
            .filter_map(|t| {
                Some((
                    t.spec.slot?,
                    t.spec.replication.as_ref()?.role.as_str().to_owned(),
                ))
            })
            .collect()
    }

    /// The node of ordinal `i`'s running task.
    fn node_of(&self, i: u32) -> String {
        self.tasks
            .iter()
            .find(|t| t.spec.slot == Some(i) && active_running(t))
            .unwrap()
            .spec
            .node
            .clone()
    }
}

fn active_running(t: &Task) -> bool {
    t.spec.desired_state == DesiredState::Running && t.status.state == TaskState::Running
}

const DATABASE: &str = "mode: stateful
replicas: 3
replication: { plugin: postgres, failoverAfter: 10s }
pod:
  onPartition: stop
  stopGracePeriod: 30s
  containers: [{ name: pg, image: \"pg:17\" }]
  volumes: [{ name: data, claim: { size: 1Gi } }]";

fn database(w: &mut World, spec: &str) {
    for n in ["n1", "n2", "n3"] {
        w.node(n, &[]);
    }
    for n in w.nodes.iter_mut() {
        n.status.protocol = legion_api::protocol::Protocol::current();
    }
    w.service("pg", spec);
    w.settle();
}

/// Forming: ordinal 0 is named primary, every member's task is told its
/// role and the topology, and once the primary serves it is healthy.
#[test]
fn a_replicated_database_names_its_first_primary_and_tells_each_member() {
    use legion_api::replication::Phase;
    let mut w = World::new();
    database(&mut w, DATABASE);
    assert_eq!(w.running().len(), 3);
    let st = w.replication("pg");
    assert_eq!((st.primary.as_deref(), st.epoch), (Some("pg-0"), 1));
    assert_eq!(st.phase, Phase::Forming);
    assert_eq!(
        w.roles("pg"),
        BTreeMap::from([
            (0, "primary".into()),
            (1, "replica".into()),
            (2, "replica".into())
        ])
    );
    let t = w.tasks.iter().find(|t| t.spec.slot == Some(1)).unwrap();
    let r = t.spec.replication.as_ref().unwrap();
    assert_eq!(r.topology.primary.as_ref().unwrap().member, "pg-0");
    assert_eq!(r.topology.members.len(), 3);
    assert_eq!(
        r.topology.primary.as_ref().unwrap().dns,
        "pg-0.pg.shop.legion"
    );

    w.members_say(1, |_| 100, &[]);
    w.settle();
    let st = w.replication("pg");
    assert_eq!(st.phase, Phase::Healthy, "{}", st.message);
    assert_eq!(st.members.len(), 3);
    assert!(st.primary_position.is_some());
    assert!(w.faults.is_empty(), "{:?}", w.faults);
}

/// The primary's node goes down: once it has been unhealthy for
/// `failoverAfter` and its task surely stopped (its stop grace period of
/// 30 s and 5 s), the replica furthest ahead is promoted, the epoch goes up, and
/// every member is told; once the new primary serves, the change is done.
#[test]
fn a_lost_primary_is_fenced_then_the_replica_furthest_ahead_promoted() {
    use legion_api::replication::Phase;
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.members_say(1, |_| 100, &[]);
    w.settle();
    let n0 = w.node_of(0);
    w.state(&n0, NodeState::Down);
    // pg-2 is further ahead than pg-1.
    let ahead = |i: u32| if i == 2 { 150 } else { 120 };
    w.members_say(1, ahead, &[0]);
    w.settle();
    assert_eq!(
        w.replication("pg").primary.as_deref(),
        Some("pg-0"),
        "not yet: failoverAfter"
    );

    w.advance(11);
    w.members_say(1, ahead, &[0]);
    w.settle();
    let st = w.replication("pg");
    assert_eq!(st.phase, Phase::FailingOver);
    let c = st.change.as_ref().expect("a change");
    assert!(c.to.is_none(), "fencing first: {}", st.message);
    assert!(st.message.contains("cut off"), "{}", st.message);
    assert!(
        !w.roles("pg").values().any(|r| r == "primary"),
        "no member is told it is primary while the old one is fenced"
    );

    // Its stop grace period and 5 s after it was cut off: promoted.
    w.advance(25);
    w.members_say(1, ahead, &[0]);
    w.settle();
    let st = w.replication("pg");
    assert_eq!(st.primary.as_deref(), Some("pg-2"));
    assert_eq!(st.epoch, 2);
    assert_eq!(w.roles("pg").get(&2).map(String::as_str), Some("primary"));
    assert_eq!(w.roles("pg").get(&1).map(String::as_str), Some("replica"));
    let t1 = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(1) && active_running(t))
        .unwrap();
    assert_eq!(
        t1.spec
            .replication
            .as_ref()
            .unwrap()
            .topology
            .primary
            .as_ref()
            .unwrap()
            .member,
        "pg-2",
        "the others follow the new primary"
    );

    // The new primary serves: done.
    w.members_say(2, |_| 200, &[0]);
    w.settle();
    let st = w.replication("pg");
    assert!(st.change.is_none());
    let last = st.last_change.expect("recorded");
    assert_eq!(
        (last.from.as_deref(), last.to.as_str()),
        (Some("pg-0"), "pg-2")
    );
    assert_eq!(st.phase, Phase::Degraded, "pg-0 is still away");
    assert!(w.faults.is_empty(), "{:?}", w.faults);
}

/// With synchronous replicas, a failover waits until enough replicas have
/// been heard from that the furthest ahead surely holds every confirmed
/// commit; with `maximumLag`, one too far behind is passed over.
#[test]
fn a_failover_waits_for_the_synchronous_quorum_and_passes_over_laggards() {
    let mut w = World::new();
    database(
        &mut w,
        &DATABASE.replace(
            "failoverAfter: 10s }",
            "failoverAfter: 10s, synchronous: 1, maximumLag: 1Ki }",
        ),
    );
    w.members_say(1, |_| 5000, &[]);
    w.settle();
    let n0 = w.node_of(0);
    w.state(&n0, NodeState::Down);
    w.members_say(1, |_| 5000, &[0, 1]);
    w.settle();
    w.advance(11);
    w.members_say(1, |_| 5000, &[0, 1]);
    w.settle();
    w.advance(25);
    w.members_say(1, |_| 5000, &[0, 1]);
    w.settle();
    let st = w.replication("pg");
    assert!(st.change.as_ref().unwrap().to.is_none());
    assert!(
        st.message
            .contains("1 of 2 synchronous replicas heard from"),
        "{}",
        st.message
    );

    // Both heard from, pg-2 far behind: pg-1.
    w.members_say(1, |i| if i == 2 { 1000 } else { 4900 }, &[0]);
    w.settle();
    assert_eq!(w.replication("pg").primary.as_deref(), Some("pg-1"));

    // Serving, it waits for pg-2 alone: pg-0 is gone, so writes go on.
    w.members_say(2, |_| 6000, &[0]);
    w.settle();
    let st = w.replication("pg");
    assert_eq!(st.synchronous, ["pg-2"]);
    let t = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(1) && active_running(t))
        .unwrap();
    let sync = t
        .spec
        .replication
        .as_ref()
        .unwrap()
        .topology
        .synchronous
        .clone()
        .unwrap();
    assert_eq!((sync.count, sync.members), (1, vec!["pg-2".to_owned()]));
    // And none at all once pg-2 is lost too: the primary waits for no one.
    w.members_say(2, |_| 6000, &[0, 2]);
    w.settle();
    assert!(w.replication("pg").synchronous.is_empty());
    let t = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(1) && active_running(t))
        .unwrap();
    assert!(
        t.spec
            .replication
            .as_ref()
            .unwrap()
            .topology
            .synchronous
            .is_none()
    );
}

/// `failover: manual`: a lost primary is reported, nothing promoted.
#[test]
fn a_manual_failover_reports_the_lost_primary_and_waits() {
    use legion_api::replication::Phase;
    let mut w = World::new();
    database(
        &mut w,
        &DATABASE.replace(
            "failoverAfter: 10s }",
            "failoverAfter: 10s, failover: manual }",
        ),
    );
    w.members_say(1, |_| 100, &[]);
    w.settle();
    w.members_say(1, |_| 100, &[0]);
    w.settle();
    w.advance(11);
    w.members_say(1, |_| 100, &[0]);
    w.settle();
    let st = w.replication("pg");
    assert!(st.change.is_none());
    assert_eq!(st.primary.as_deref(), Some("pg-0"));
    assert_eq!(st.phase, Phase::Degraded);
    assert!(
        st.message.contains("legion replication failover pg"),
        "{}",
        st.message
    );
}

impl World {
    /// Members whose tasks wait to start (`prepare` retrying) say how far
    /// their data goes, as the agent reports them: no role, not healthy.
    /// `said` gives each ordinal's offset; the others say nothing.
    fn members_wait(&mut self, said: &[(u32, u64)]) {
        use legion_api::replication::{MemberReport, spi};
        self.memory.members = self
            .tasks
            .iter()
            .filter(|t| t.status.state == TaskState::Running && t.spec.replication.is_some())
            .filter_map(|t| {
                let i = t.spec.slot?;
                let (_, offset) = said.iter().find(|(o, _)| *o == i)?;
                Some((
                    format!("shop/{}", t.object.metadata.name),
                    (
                        t.spec.node.clone(),
                        Duration::ZERO,
                        MemberReport {
                            task: format!("shop/{}", t.object.metadata.name),
                            member: format!("{}-{i}", t.spec.service),
                            status: Some(spi::Status {
                                role: spi::Role::Unknown,
                                healthy: false,
                                position: Some(spi::Position {
                                    term: 1,
                                    offset: *offset,
                                }),
                                ..Default::default()
                            }),
                            code: "retry".into(),
                            error: "prepare as replica: no primary named yet".into(),
                            ..Default::default()
                        },
                    ),
                ))
            })
            .collect();
    }
}

/// A failover under way while every member waits to start, told no
/// primary (their tasks all restarted: seen 2026-12-03, both members of a
/// database stopped with its leader's machine): the members say how far
/// their data goes, so the one furthest ahead is named. Before, a
/// candidate had to be a running replica, and the members waited for a
/// primary to be named: neither ever came.
#[test]
fn a_failover_chooses_among_members_waiting_to_start() {
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.members_say(1, |_| 100, &[]);
    w.settle();
    let n0 = w.node_of(0);
    w.state(&n0, NodeState::Down);
    for _ in 0..2 {
        w.members_say(1, |_| 100, &[0, 1, 2]);
        w.settle();
        w.advance(20);
    }
    w.members_say(1, |_| 100, &[0, 1, 2]);
    w.settle();
    let st = w.replication("pg");
    assert!(st.change.as_ref().is_some_and(|c| c.to.is_none()));
    assert!(
        st.message.contains("no replica heard from"),
        "{}",
        st.message
    );

    // Both replicas wait, told no primary: they say how far they are.
    w.members_wait(&[(1, 90), (2, 95)]);
    w.settle();
    let st = w.replication("pg");
    assert_eq!(st.primary.as_deref(), Some("pg-2"), "{}", st.message);
    assert_eq!(st.epoch, 2);
    assert_eq!(w.roles("pg").get(&2).map(String::as_str), Some("primary"));
    assert!(w.faults.is_empty(), "{:?}", w.faults);
}

/// The old primary back before a replica could take over, waiting to
/// start like the rest: named again, as it holds all it wrote; a replica
/// running is promoted as before, however far the old primary says it is.
#[test]
fn a_failover_names_the_old_primary_again_when_it_is_back_first() {
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.members_say(1, |_| 100, &[]);
    w.settle();
    let n0 = w.node_of(0);
    w.state(&n0, NodeState::Down);
    for _ in 0..2 {
        w.members_say(1, |_| 100, &[0, 1, 2]);
        w.settle();
        w.advance(20);
    }
    w.state(&n0, NodeState::Ready);
    // Its agent back: the old task is gone from the node.
    let old = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(0) && t.status.state == TaskState::Orphaned)
        .map(|t| t.object.metadata.name.clone())
        .expect("pg-0's old task, orphaned");
    w.end(&old, TaskState::Shutdown);
    w.settle();
    assert!(
        w.roles("pg").contains_key(&0),
        "pg-0 runs again: {:?}",
        w.roles("pg")
    );
    // Every member waits; pg-0 is the furthest ahead.
    w.members_wait(&[(0, 100), (1, 90), (2, 95)]);
    w.settle();
    let st = w.replication("pg");
    assert_eq!(st.primary.as_deref(), Some("pg-0"), "{}", st.message);
    assert_eq!(st.epoch, 2);
    assert!(
        st.change
            .as_ref()
            .is_some_and(|c| c.reason.contains("came back")),
        "{:?}",
        st.change
    );
    assert_eq!(w.roles("pg").get(&0).map(String::as_str), Some("primary"));
    assert_eq!(w.roles("pg").get(&1).map(String::as_str), Some("replica"));
}

/// The old primary back, but a replica runs: the replica is promoted.
#[test]
fn a_failover_promotes_a_running_replica_over_the_old_primary_back() {
    use legion_api::replication::spi::Role;
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.members_say(1, |_| 100, &[]);
    w.settle();
    let n0 = w.node_of(0);
    w.state(&n0, NodeState::Down);
    for _ in 0..2 {
        w.members_say(1, |_| 100, &[0, 1, 2]);
        w.settle();
        w.advance(20);
    }
    w.state(&n0, NodeState::Ready);
    // Its agent back: the old task is gone from the node.
    let old = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(0) && t.status.state == TaskState::Orphaned)
        .map(|t| t.object.metadata.name.clone())
        .expect("pg-0's old task, orphaned");
    w.end(&old, TaskState::Shutdown);
    w.settle();
    w.members_wait(&[(0, 100), (1, 90), (2, 95)]);
    let key = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(2) && active_running(t))
        .map(|t| format!("shop/{}", t.object.metadata.name))
        .unwrap();
    let s = w
        .memory
        .members
        .get_mut(&key)
        .unwrap()
        .2
        .status
        .as_mut()
        .unwrap();
    (s.role, s.healthy, s.streaming) = (Role::Replica, true, true);
    w.settle();
    assert_eq!(w.replication("pg").primary.as_deref(), Some("pg-2"));
}

/// A member's row says what its current task said lately: silent, it is
/// not healthy, whatever it said last; its task replaced, the old task's
/// word goes, and the new one is not heard from yet.
#[test]
fn a_members_row_follows_its_current_task_not_its_last_word() {
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.members_say(1, |_| 100, &[]);
    w.settle();
    let row = |w: &World| w.replication("pg").members["pg-1"].clone();
    assert!(row(&w).status.healthy);
    let old = row(&w).task;

    // Silent: no longer healthy, its last word otherwise kept.
    w.members_say(1, |_| 100, &[1]);
    w.settle();
    let r = row(&w);
    assert!(!r.status.healthy, "{r:?}");
    assert!(r.error.starts_with("not heard from lately"), "{r:?}");
    assert_eq!(
        (r.task.as_str(), r.status.position.is_some()),
        (old.as_str(), true)
    );

    // Its task ends and another takes its place: the old one's word goes.
    w.end(&old, TaskState::Shutdown);
    w.settle();
    let r = row(&w);
    assert_ne!(r.task, old, "{r:?}");
    assert_eq!(r.status.role, legion_api::replication::spi::Role::Unknown);
    assert!(!r.status.healthy);
    assert!(r.status.position.is_none());
    assert!(r.error.starts_with("not heard from yet"), "{r:?}");

    // Heard from: as it says.
    w.members_say(1, |_| 100, &[]);
    w.settle();
    assert!(row(&w).status.healthy);
    assert!(row(&w).error.is_empty());
}

/// A member told it is a replica that says it is primary is stopped.
#[test]
fn a_member_that_says_it_is_primary_unnamed_is_stopped() {
    use legion_api::replication::{Phase, spi::Role};
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.members_say(1, |_| 100, &[]);
    w.settle();
    let key = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(1) && active_running(t))
        .map(|t| format!("shop/{}", t.object.metadata.name))
        .unwrap();
    w.memory
        .members
        .get_mut(&key)
        .unwrap()
        .2
        .status
        .as_mut()
        .unwrap()
        .role = Role::Primary;
    let p = w.plan();
    let stopped = p.actions.iter().any(|a| match a {
        Action::Update(o, _) => {
            format!("shop/{}", o.metadata.name) == key && o.spec["desiredState"] == "shutdown"
        }
        _ => false,
    });
    assert!(stopped, "the split member is stopped");
    w.apply(p.actions);
    assert_eq!(w.replication("pg").phase, Phase::Split);
}

impl World {
    /// The operator asks for a new primary, as `legion replication` writes.
    fn request(&mut self, kind: &str, to: Option<&str>, at: i64) {
        let i = self
            .services
            .iter()
            .position(|s| s.object.metadata.name == "pg")
            .unwrap();
        let mut spec = self.services[i].object.spec.clone();
        let mut q = serde_json::json!({ "kind": kind, "at": at });
        if let Some(to) = to {
            q["to"] = to.into();
        }
        spec["replication"]["request"] = q;
        let yaml = serde_yaml_ng::to_string(&spec).unwrap();
        self.service("pg", &yaml);
    }
}

/// A switchover stops the primary, waits for the member asked for to hold
/// all it wrote, then promotes it; asking for the primary itself, or for
/// no one in a failover, is refused and said so.
#[test]
fn a_switchover_promotes_the_member_asked_for_once_it_has_caught_up() {
    use legion_api::replication::{ChangeKind, Phase};
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.members_say(1, |_| 500, &[]);
    w.settle();

    w.request("switchover", Some("pg-0"), 1);
    w.members_say(1, |_| 500, &[]);
    w.settle();
    let st = w.replication("pg");
    assert!(st.change.is_none());
    assert_eq!(st.refused, "pg-0 is the primary already");
    w.request("failover", None, 2);
    w.members_say(1, |_| 500, &[]);
    w.settle();
    assert_eq!(
        w.replication("pg").refused,
        "name the member to promote (--to)"
    );

    // pg-2 behind pg-1: it waits, the primary stopped meanwhile.
    w.request("switchover", Some("pg-2"), 3);
    w.members_say(1, |i| if i == 2 { 400 } else { 500 }, &[0]);
    w.settle();
    let st = w.replication("pg");
    assert_eq!(st.phase, Phase::FailingOver);
    let c = st.change.as_ref().unwrap();
    assert_eq!(c.kind, ChangeKind::Switchover);
    assert!(c.to.is_none());
    assert!(st.message.contains("catch up"), "{}", st.message);
    assert!(
        !w.tasks.iter().any(|t| t.spec.slot == Some(0)
            && active_running(t)
            && t.spec
                .replication
                .as_ref()
                .is_some_and(|r| r.role == legion_api::replication::spi::Role::Primary)),
        "the old primary is stopped, nothing named primary meanwhile"
    );

    // Caught up: promoted.
    w.members_say(1, |_| 500, &[0]);
    w.settle();
    let st = w.replication("pg");
    assert_eq!(st.primary.as_deref(), Some("pg-2"));
    w.members_say(2, |_| 600, &[]);
    w.settle();
    let st = w.replication("pg");
    assert!(st.change.is_none());
    assert_eq!(st.last_change.unwrap().kind, ChangeKind::Switchover);
    assert_eq!(w.roles("pg").get(&2).map(String::as_str), Some("primary"));
    assert_eq!(w.roles("pg").get(&0).map(String::as_str), Some("replica"));
    assert!(w.faults.is_empty(), "{:?}", w.faults);
}

/// A stateful Service made replicated while it runs: its task from before
/// has no plugin mounted and was never prepared, so it is replaced, not
/// told its role in place, and every member then runs as one.
#[test]
fn a_service_made_replicated_replaces_its_task_from_before() {
    let mut w = World::new();
    database(
        &mut w,
        &DATABASE.replace("replicas: 3", "replicas: 1").replace(
            "replication: { plugin: postgres, failoverAfter: 10s }\n",
            "",
        ),
    );
    let before: Vec<String> = w
        .tasks
        .iter()
        .filter(|t| active_running(t))
        .map(|t| t.object.metadata.name.clone())
        .collect();
    assert_eq!(before.len(), 1);
    assert!(w.tasks.iter().all(|t| t.spec.replication.is_none()));

    w.service("pg", &DATABASE.replace("replicas: 3", "replicas: 2"));
    w.settle();
    let members: Vec<&Task> = w.tasks.iter().filter(|t| active_running(t)).collect();
    assert_eq!(members.len(), 2, "{:?}", w.running());
    assert!(
        members.iter().all(|t| t.spec.replication.is_some()),
        "every member runs as one"
    );
    assert!(
        !members
            .iter()
            .any(|t| before.contains(&t.object.metadata.name)),
        "the task from before was replaced"
    );
    assert_eq!(w.roles("pg").get(&0).map(String::as_str), Some("primary"));
}

/// A Service preferring a member as primary (`legion.primary`) gets it
/// back by a planned switchover, once that member has been a healthy
/// replica within PREFERRED_BEHIND of the primary for PREFERRED_SETTLE,
/// though the primary writing keeps it a little behind at every word
/// (seen 2026-12-04: never handed back); never while it is further behind,
/// and nothing more once it leads.
#[test]
fn a_preferred_primary_is_handed_back_once_it_has_caught_up_for_a_while() {
    // PREFERRED_BEHIND, in the replication pass.
    const PREFERRED_BEHIND: u64 = 16 << 20;
    use legion_api::replication::{ChangeKind, LABEL_PRIMARY};
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.members_say(1, |_| 500, &[]);
    w.settle();
    assert_eq!(w.replication("pg").primary.as_deref(), Some("pg-0"));
    let prefer = |w: &mut World, ordinal: &str| {
        let s = w
            .services
            .iter_mut()
            .find(|s| s.object.metadata.name == "pg")
            .unwrap();
        s.object
            .metadata
            .labels
            .insert(LABEL_PRIMARY.to_owned(), ordinal.to_owned());
    };
    prefer(&mut w, "1");

    // Further behind the primary: never handed over, however long.
    let far = 500 + PREFERRED_BEHIND + 1;
    for _ in 0..3 {
        w.members_say(1, |i| if i == 1 { 500 } else { far }, &[]);
        w.settle();
        w.advance(60);
    }
    w.members_say(1, |i| if i == 1 { 500 } else { far }, &[]);
    w.settle();
    assert!(w.replication("pg").change.is_none());

    // Caught up, the primary writing on so that each word of the replica
    // is a little behind: not at once, but once settled.
    let mut at = far;
    for _ in 0..12 {
        at += 8192;
        w.members_say(1, |i| if i == 1 { at - 4096 } else { at }, &[]);
        w.settle();
        assert!(
            w.replication("pg").change.is_none(),
            "not before it settled"
        );
        w.advance(5);
    }
    w.advance(1);
    at += 8192;
    w.members_say(1, |i| if i == 1 { at - 4096 } else { at }, &[]);
    w.settle();
    let st = w.replication("pg");
    let c = st
        .change
        .as_ref()
        .expect("a switchover to the preferred member");
    assert_eq!(c.kind, ChangeKind::Switchover);
    assert_eq!(c.target.as_deref(), Some("pg-1"));
    assert!(c.reason.contains("preferred"), "{}", c.reason);

    // It takes over; preferred and leading, nothing more is asked.
    w.members_say(1, |_| at, &[0]);
    w.settle();
    assert_eq!(w.replication("pg").primary.as_deref(), Some("pg-1"));
    w.members_say(2, |_| 600, &[]);
    w.settle();
    w.advance(120);
    w.members_say(2, |_| 600, &[]);
    w.settle();
    let st = w.replication("pg");
    assert!(st.change.is_none());
    assert_eq!(st.primary.as_deref(), Some("pg-1"));
    assert!(w.faults.is_empty(), "{:?}", w.faults);
}

/// A member's task carries its role from the moment it is made, as its
/// agent may start it before the next pass; a node too old to read it gets
/// none.
#[test]
fn a_members_task_is_made_knowing_its_role_and_kept_off_old_nodes() {
    let mut w = World::new();
    w.node("old", &[]);
    w.node("new", &[]);
    w.nodes[1].status.protocol = legion_api::protocol::Protocol::current();
    w.service("pg", &DATABASE.replace("replicas: 3", "replicas: 1"));
    let p = w.plan();
    let made: Vec<TaskSpecOf> = p
        .actions
        .iter()
        .filter_map(|a| match a {
            Action::Create(o) if o.kind == Kind::Task => {
                Some(serde_json::from_value(o.spec.clone()).unwrap())
            }
            _ => None,
        })
        .collect();
    assert_eq!(made.len(), 1, "{:?}", p.actions);
    let r = made[0].replication.as_ref().expect("told at once");
    assert_eq!(r.role, legion_api::replication::spi::Role::Primary);
    assert_eq!(r.epoch, 1);
    w.apply(p.actions);
    w.settle();
    assert_eq!(w.placed("pg"), ["new"]);
}

type TaskSpecOf = legion_api::task::TaskSpec;

impl World {
    /// Steps passes with every running member saying it is healthy at
    /// `position`, until `done` holds; checks along the way that the
    /// primary's task never stops unless a switchover was recorded first.
    fn step_members(&mut self, position: u64, done: impl Fn(&mut World) -> bool) {
        self.step_members_but(position, &[], done);
    }

    /// As [`Self::step_members`], the members of `silent` saying nothing.
    fn step_members_but(
        &mut self,
        position: u64,
        silent: &[u32],
        done: impl Fn(&mut World) -> bool,
    ) {
        use legion_api::replication::spi::Role;
        for _ in 0..80 {
            if done(self) {
                return;
            }
            self.members_say(1, |_| position, silent);
            let p = self.plan();
            let st = self.status("pg").replication;
            for a in &p.actions {
                let Action::Update(o, _) = a else { continue };
                let Some(t) = self.tasks.iter().find(|t| t.object.key() == o.key()) else {
                    continue;
                };
                let primary = t
                    .spec
                    .replication
                    .as_ref()
                    .is_some_and(|r| r.role == Role::Primary);
                if primary
                    && o.spec["desiredState"] == "shutdown"
                    && t.spec.desired_state == DesiredState::Running
                {
                    let recorded = st.as_ref().and_then(|s| s.change.as_ref()).is_some()
                        || p.actions.iter().any(|a| {
                            matches!(a, Action::Update(o, _) if o.kind == Kind::Service
                                && o.status["replication"]["change"]["kind"] == "switchover")
                        });
                    assert!(
                        recorded,
                        "the primary {} stopped without a switchover",
                        o.metadata.name
                    );
                }
            }
            self.apply(p.actions);
            self.agents();
        }
        assert!(done(self), "did not get there: {:?}", self.tasks());
    }
}

/// A rolling update replaces the replicas first, then switches over to an
/// updated one, then replaces the old primary, which is never simply
/// stopped.
#[test]
fn a_rolling_update_switches_over_before_replacing_the_primary() {
    use legion_api::replication::ChangeKind;
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.members_say(1, |_| 500, &[]);
    w.settle();
    w.service("pg", &DATABASE.replace("pg:17", "pg:18"));
    let image = |w: &mut World, i: u32| {
        w.tasks
            .iter()
            .find(|t| t.spec.slot == Some(i) && active_running(t))
            .map(|t| t.spec.pod.containers[0].image.clone())
    };
    w.step_members(500, |w| {
        (0..3).all(|i| image(w, i).as_deref() == Some("pg:18"))
            && w.replication("pg").change.is_none()
    });
    let st = w.replication("pg");
    let last = st.last_change.clone().unwrap_or_else(|| panic!("{st:#?}"));
    assert_eq!(last.kind, ChangeKind::Switchover);
    assert_eq!(last.reason, "a rolling update replaces the primary");
    assert_eq!(last.from.as_deref(), Some("pg-0"));
    assert_ne!(st.primary.as_deref(), Some("pg-0"));
    assert_eq!(w.roles("pg").get(&0).map(String::as_str), Some("replica"));
    assert!(w.faults.is_empty(), "{:?}", w.faults);
}

/// Draining the primary's node switches over first: the primary runs on
/// (`switchover`) until a replica is promoted, then moves as a replica.
#[test]
fn draining_the_primarys_node_switches_over_first() {
    use legion_api::replication::ChangeKind;
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.node("n4", &[]);
    w.nodes.last_mut().unwrap().status.protocol = legion_api::protocol::Protocol::current();
    w.members_say(1, |_| 500, &[]);
    w.settle();
    let from = w.node_of(0);
    w.availability(&from, Availability::Drain);
    w.step_members(500, |w| {
        w.migrate();
        w.tasks
            .iter()
            .filter(|t| t.spec.node == from)
            .all(|t| t.status.state.is_terminal())
            && w.replication("pg").change.is_none()
            && w.replication("pg").last_change.is_some()
    });
    let st = w.replication("pg");
    let last = st.last_change.unwrap();
    assert_eq!(last.kind, ChangeKind::Switchover);
    assert_eq!(last.reason, "the primary is moving off its node");
    assert_ne!(st.primary.as_deref(), Some("pg-0"));
}

/// Scaling down past the primary switches over to a member that stays;
/// with no replica to hand over to, the primary is simply stopped.
#[test]
fn scaling_down_past_the_primary_switches_over_first() {
    use legion_api::replication::ChangeKind;
    let mut w = World::new();
    database(&mut w, DATABASE);
    w.members_say(1, |_| 500, &[]);
    w.settle();
    w.request("switchover", Some("pg-2"), 1);
    w.step_members(500, |w| {
        let st = w.replication("pg");
        st.primary.as_deref() == Some("pg-2") && st.change.is_none()
    });

    let spec = w.services[0].object.spec.clone();
    let mut spec = serde_yaml_ng::to_string(&spec).unwrap();
    spec = spec.replace("replicas: 3", "replicas: 2");
    w.service("pg", &spec);
    w.step_members(500, |w| {
        let st = w.replication("pg");
        st.change.is_none()
            && st
                .last_change
                .as_ref()
                .is_some_and(|l| l.from.as_deref() == Some("pg-2"))
            && !w
                .tasks
                .iter()
                .any(|t| t.spec.slot == Some(2) && !t.status.state.is_terminal())
    });
    let st = w.replication("pg");
    let last = st.last_change.unwrap();
    assert_eq!(last.kind, ChangeKind::Switchover);
    assert_eq!(last.reason, "scaling down removes the primary");
    assert!(matches!(st.primary.as_deref(), Some("pg-0" | "pg-1")));

    // Down to one: no replica stays to hand over to, nothing is held.
    let spec = serde_yaml_ng::to_string(&w.services[0].object.spec)
        .unwrap()
        .replace("replicas: 2", "replicas: 1");
    w.service("pg", &spec);
    w.members_say(1, |_| 500, &[]);
    w.settle();
    assert_eq!(
        w.running().len(),
        1,
        "tasks: {:?}",
        w.tasks
            .iter()
            .map(|t| (&t.spec.node, t.status.state, &t.status.message))
            .collect::<Vec<_>>()
    );
}

/// The lab's case: the replica an update replaced has not said yet that it
/// is healthy when the update reaches the primary. The primary waits,
/// serving, rather than being stopped with no one to take over; once the
/// replica speaks, the switchover goes ahead.
#[test]
fn an_update_waits_for_the_replaced_replica_before_handing_over() {
    use legion_api::replication::ChangeKind;
    let spec = DATABASE.replace("replicas: 3", "replicas: 2");
    let mut w = World::new();
    database(&mut w, &spec);
    w.members_say(1, |_| 500, &[]);
    w.settle();
    w.service("pg", &spec.replace("pg:17", "pg:18"));
    let updated = |w: &mut World, i: u32| {
        w.tasks.iter().any(|t| {
            t.spec.slot == Some(i) && active_running(t) && t.spec.pod.containers[0].image == "pg:18"
        })
    };
    // The replica replaced, and silent: the primary holds.
    w.step_members_but(500, &[1], |w| updated(w, 1));
    for _ in 0..20 {
        w.members_say(1, |_| 500, &[1]);
        let p = w.plan();
        w.apply(p.actions);
        w.agents();
    }
    assert!(!updated(&mut w, 0), "the primary was not replaced");
    let primary = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(0) && active_running(t))
        .expect("the primary runs on")
        .clone();
    assert_eq!(primary.spec.pod.containers[0].image, "pg:17");
    assert!(w.replication("pg").change.is_none(), "no switchover yet");
    w.members_say(1, |_| 500, &[1]);
    assert_eq!(
        w.drain_wait_of(&primary.object.metadata.uid),
        Some("switchover")
    );

    // It speaks: the switchover, then the old primary replaced.
    w.step_members(500, |w| {
        updated(w, 0) && updated(w, 1) && w.replication("pg").change.is_none()
    });
    let last = w.replication("pg").last_change.expect("a switchover");
    assert_eq!(last.kind, ChangeKind::Switchover);
    assert_eq!(last.to, "pg-1");
}

impl World {
    /// Why the planner left task `uid` running this pass, if it said.
    fn drain_wait_of(&mut self, uid: &str) -> Option<&'static str> {
        self.plan().waits.get(uid).copied()
    }
}

impl World {
    /// The restorer's word on Service `name` (`status.restore`).
    fn restorer_says(&mut self, name: &str, restore: serde_json::Value) {
        let s = self
            .services
            .iter_mut()
            .find(|s| s.object.metadata.name == name)
            .unwrap();
        if !s.object.status.is_object() {
            s.object.status = serde_json::json!({});
        }
        s.object.status["restore"] = restore;
    }
}

/// A restore to a point in time: nothing runs until the restorer has the
/// first member's data in place; then that member alone is told to
/// replay the log, the others no primary to copy; once it serves as the
/// primary, the restore is done and the others follow it.
#[test]
fn a_restored_database_runs_once_its_data_is_in_place_and_replays_first() {
    use legion_api::replication::RestorePhase;
    let spec = DATABASE.replace(
        "failoverAfter: 10s }",
        "failoverAfter: 10s, restore: { from: old, to: '2026-11-25T10:00:00Z', target: wal } }",
    );
    let mut w = World::new();
    database(&mut w, &spec);
    assert!(w.running().is_empty(), "nothing before the restorer says");
    assert!(
        w.volumes.is_empty(),
        "no empty Volume made in the restore's place"
    );

    w.restorer_says("pg", serde_json::json!({ "phase": "restoring", "at": 1 }));
    w.settle();
    assert!(w.running().is_empty(), "nothing while it restores");

    w.restorer_says(
        "pg",
        serde_json::json!({ "phase": "replaying", "log": "/var/db/pg/legion_restore", "at": 2 }),
    );
    w.settle();
    assert_eq!(w.running().len(), 3);
    let told = |w: &World, i: u32| {
        w.tasks
            .iter()
            .find(|t| t.spec.slot == Some(i) && active_running(t))
            .and_then(|t| t.spec.replication.clone())
            .unwrap()
    };
    let first = told(&w, 0);
    assert_eq!(first.role, legion_api::replication::spi::Role::Primary);
    let r = first.restore.expect("the first member replays");
    assert_eq!(
        (r.id.as_str(), r.log.as_str(), r.to.as_deref()),
        (
            "old@2026-11-25T10:00:00Z",
            "/var/db/pg/legion_restore",
            Some("2026-11-25T10:00:00Z")
        )
    );
    for i in [1, 2] {
        let t = told(&w, i);
        assert!(t.restore.is_none());
        assert!(
            t.topology.primary.is_none(),
            "no primary to copy while it replays"
        );
    }
    assert_eq!(
        w.status("pg").restore.unwrap().phase,
        RestorePhase::Replaying
    );

    // Served as the primary: done, and the others told where it is.
    w.members_say(2, |_| 100, &[]);
    w.settle();
    assert_eq!(w.status("pg").restore.unwrap().phase, RestorePhase::Done);
    assert!(told(&w, 0).restore.is_none());
    assert_eq!(
        told(&w, 1).topology.primary.map(|p| p.member).as_deref(),
        Some("pg-0")
    );
}

/// When a plugin advertises `seedFromSnapshot: true` and the primary is
/// running, scaling up holds back the new replica's empty claim Volume and
/// Task until `seed.rs` streams the ZFS snapshot and marks the member
/// `SeedPhase::Seeded`; the Task is then created with `seeded: true`, and once
/// the replica reports healthy and streaming the seeding entry is pruned.
#[test]
fn snapshot_seeding_holds_new_replica_until_seeded_passes_flag_and_prunes_when_healthy() {
    use legion_api::replication::{SeedPhase, SeedStatus, spi};

    let mut w = World::new();
    let spec1 = DATABASE.replace("replicas: 3", "replicas: 1");
    database(&mut w, &spec1);
    assert_eq!(
        w.running().len(),
        1,
        "tasks: {:?}",
        w.tasks
            .iter()
            .map(|t| (&t.spec.node, t.status.state, &t.status.message))
            .collect::<Vec<_>>()
    );

    // Primary reports healthy and advertises seedFromSnapshot: true.
    w.members_say(1, |_| 100, &[]);
    for (_, _, rep) in w.memory.members.values_mut() {
        rep.describe = Some(spi::Describe {
            spi_versions: vec![spi::VERSION.into()],
            database: "postgresql".into(),
            capabilities: spi::Capabilities {
                seed_from_snapshot: true,
                ..Default::default()
            },
        });
    }
    w.settle();
    assert_eq!(
        w.replication("pg")
            .describe
            .as_ref()
            .map(|d| d.capabilities.seed_from_snapshot),
        Some(true)
    );

    // Scale to 2 replicas: slot 1's Volume and Task are held back for ZFS seeding.
    let spec2 = DATABASE.replace("replicas: 3", "replicas: 2");
    w.service("pg", &spec2);
    w.settle();
    assert_eq!(w.running().len(), 1, "slot 1 held while awaiting ZFS seed");
    assert!(
        !w.volumes.contains_key(&("shop".into(), "data-pg-1".into())),
        "empty claim volume must not be created while held for snapshot seed"
    );

    // Simulate seed.rs streaming the ZFS snapshot onto n2 and recording SeedPhase::Seeded.
    let n0 = w.node_of(0).to_owned();
    let n2 = if n0 == "n2" { "n3" } else { "n2" };
    w.volume("data-pg-1", n2);
    let svc = w
        .services
        .iter_mut()
        .find(|s| s.object.metadata.name == "pg")
        .unwrap();
    let mut seeding = BTreeMap::new();
    seeding.insert(
        "pg-1".to_owned(),
        SeedStatus {
            from: "pg-0".into(),
            from_node: n0,
            node: n2.into(),
            volume: "data-pg-1".into(),
            phase: SeedPhase::Seeded,
            bytes: 4096,
            failures: 0,
            message: String::new(),
            at: 1000,
        },
    );
    svc.object.status["seeding"] = serde_json::to_value(&seeding).unwrap();

    w.settle();
    assert_eq!(w.running().len(), 2, "slot 1 starts once seeded");
    let t1 = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(1) && active_running(t))
        .unwrap();
    assert_eq!(t1.spec.node, n2);
    assert!(
        t1.spec.replication.as_ref().unwrap().seeded,
        "seeded replica task must pass seeded=true to prepare"
    );

    // Once pg-1 reports healthy & streaming, status.seeding is pruned.
    w.members_say(1, |_| 100, &[]);
    w.settle();
    assert!(
        w.status("pg").seeding.is_empty(),
        "seeding status pruned once replica is healthy and streaming"
    );
}

/// If ZFS snapshot seeding falls back (`SeedPhase::Fallback`), the planner
/// releases the slot immediately to create a normal claim Volume and Task
/// with `seeded: false`. Explicit `seedFromSnapshot: true` holds replica slots
/// even from initial deploy until the primary runs.
#[test]
fn snapshot_seeding_fallback_and_explicit_opt_in_hold_work() {
    use legion_api::replication::{SeedPhase, SeedStatus};

    let mut w = World::new();
    let spec = DATABASE.replace(
        "failoverAfter: 10s }",
        "failoverAfter: 10s, seedFromSnapshot: true }",
    );
    database(&mut w, &spec);
    // Explicit opt-in holds replica slots 1 and 2 until seeded or fallen back.
    assert_eq!(
        w.running().len(),
        1,
        "tasks: {:?}",
        w.tasks
            .iter()
            .map(|t| (&t.spec.node, t.status.state, &t.status.message))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        w.tasks
            .iter()
            .find(|t| active_running(t))
            .unwrap()
            .spec
            .slot,
        Some(0)
    );

    // Mark pg-1 as Fallback: planner creates claim Volume and normal Task (seeded=false).
    let svc = w
        .services
        .iter_mut()
        .find(|s| s.object.metadata.name == "pg")
        .unwrap();
    let mut seeding = BTreeMap::new();
    seeding.insert(
        "pg-1".to_owned(),
        SeedStatus {
            from: "pg-0".into(),
            from_node: "n1".into(),
            node: "n2".into(),
            volume: "data-pg-1".into(),
            phase: SeedPhase::Fallback,
            bytes: 0,
            failures: 3,
            message: "no ZFS pool; falling back to database clone".into(),
            at: 1000,
        },
    );
    svc.object.status["seeding"] = serde_json::to_value(&seeding).unwrap();

    w.settle();
    assert!(
        w.volumes.contains_key(&("shop".into(), "data-pg-1".into())),
        "fallback releases claim volume creation"
    );
    let t1 = w
        .tasks
        .iter()
        .find(|t| t.spec.slot == Some(1) && active_running(t))
        .expect("fallback creates slot 1 task");
    assert!(
        !t1.spec.replication.as_ref().unwrap().seeded,
        "fallback task must have seeded=false"
    );
}

#[test]
fn roll_on_data_change_is_opt_in_and_rolls_when_enabled() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);

    // Default: rollOnDataChange is false -> data_digest changes never roll tasks.
    let spec_off = r#"
replicas: 2
pod:
  containers:
    - name: app
      image: app:v1
      configs:
        - name: app-cfg
          target: /etc/app.conf
"#;
    w.service("static", spec_off);
    w.services
        .iter_mut()
        .find(|s| s.object.metadata.name == "static")
        .unwrap()
        .data_digest = "aaaa1111aaaa1111aaaa1111aaaa1111".into();
    w.settle();
    let initial_static: Vec<String> = w
        .tasks
        .iter()
        .filter(|t| t.spec.service == "static" && t.status.state == TaskState::Running)
        .map(|t| t.object.metadata.name.clone())
        .collect();
    assert_eq!(initial_static.len(), 2);
    for t in w.tasks.iter().filter(|t| t.spec.service == "static") {
        assert!(
            !t.object
                .metadata
                .labels
                .contains_key(legion_api::data::LABEL_DATA_DIGEST)
        );
    }
    w.services
        .iter_mut()
        .find(|s| s.object.metadata.name == "static")
        .unwrap()
        .data_digest = "bbbb2222bbbb2222bbbb2222bbbb2222".into();
    w.settle();
    let after_static: Vec<String> = w
        .tasks
        .iter()
        .filter(|t| t.spec.service == "static" && t.status.state == TaskState::Running)
        .map(|t| t.object.metadata.name.clone())
        .collect();
    assert_eq!(
        initial_static, after_static,
        "opt-out service must not roll on data change"
    );

    // Opt-in: rollOnDataChange: true stamps digest and rolls when it changes.
    let spec_on = r#"
replicas: 2
update:
  parallelism: 1
  delay: 0s
  monitor: 0s
  order: stop-first
  rollOnDataChange: true
pod:
  containers:
    - name: app
      image: app:v1
      configs:
        - name: app-cfg
          target: /etc/app.conf
"#;
    w.service("auto", spec_on);
    let d1 = "11111111111111111111111111111111";
    let d2 = "22222222222222222222222222222222";
    w.services
        .iter_mut()
        .find(|s| s.object.metadata.name == "auto")
        .unwrap()
        .data_digest = d1.into();
    w.settle();
    let before_auto: Vec<String> = w
        .tasks
        .iter()
        .filter(|t| t.spec.service == "auto" && t.status.state == TaskState::Running)
        .map(|t| {
            assert_eq!(
                t.object
                    .metadata
                    .labels
                    .get(legion_api::data::LABEL_DATA_DIGEST)
                    .map(String::as_str),
                Some(d1)
            );
            t.object.metadata.name.clone()
        })
        .collect();
    assert_eq!(before_auto.len(), 2);
    let st_before: ServiceStatus = serde_json::from_value(
        w.services
            .iter()
            .find(|s| s.object.metadata.name == "auto")
            .unwrap()
            .object
            .status
            .clone(),
    )
    .unwrap();
    assert_eq!(st_before.data_digest, d1);

    // Mutate digest without changing Service.spec or generation: triggers rolling update!
    w.services
        .iter_mut()
        .find(|s| s.object.metadata.name == "auto")
        .unwrap()
        .data_digest = d2.into();
    w.settle();
    let after_auto: Vec<String> = w
        .tasks
        .iter()
        .filter(|t| t.spec.service == "auto" && t.status.state == TaskState::Running)
        .map(|t| {
            assert_eq!(
                t.object
                    .metadata
                    .labels
                    .get(legion_api::data::LABEL_DATA_DIGEST)
                    .map(String::as_str),
                Some(d2)
            );
            t.object.metadata.name.clone()
        })
        .collect();
    assert_eq!(after_auto.len(), 2);
    assert_ne!(
        before_auto, after_auto,
        "opt-in service must replace tasks on data change"
    );
    let st_after: ServiceStatus = serde_json::from_value(
        w.services
            .iter()
            .find(|s| s.object.metadata.name == "auto")
            .unwrap()
            .object
            .status
            .clone(),
    )
    .unwrap();
    assert_eq!(st_after.data_digest, d2);
    assert_eq!(
        st_after.update.as_ref().map(|u| u.state),
        Some(legion_api::service::UpdateState::Completed)
    );
}

#[test]
fn roll_on_data_change_rollback_action_pauses_instead_of_looping() {
    let mut w = World::new();
    w.node("n1", &[]);
    let spec = r#"
replicas: 1
update:
  parallelism: 1
  delay: 0s
  monitor: 5s
  failureAction: rollback
  rollOnDataChange: true
pod:
  containers:
    - name: app
      image: app:v1
      configs:
        - name: cfg
          target: /etc/cfg
"#;
    w.service("web", spec);
    w.services[0].data_digest = "aaaa0000aaaa0000aaaa0000aaaa0000".into();
    w.settle();
    assert_eq!(w.running().len(), 1);

    // Change data digest -> new task starts, then fails during monitor window.
    w.services[0].data_digest = "bbbb1111bbbb1111bbbb1111bbbb1111".into();
    w.step(); // stops old task (stop-first)
    w.agents();
    w.step(); // creates new task with new digest
    let new_task = w
        .tasks
        .iter()
        .find(|t| {
            t.object
                .metadata
                .labels
                .get(legion_api::data::LABEL_DATA_DIGEST)
                .map(String::as_str)
                == Some("bbbb1111bbbb1111bbbb1111bbbb1111")
        })
        .unwrap()
        .object
        .metadata
        .name
        .clone();
    w.advance(1);
    w.fail(&new_task);
    w.step();

    let st: ServiceStatus = serde_json::from_value(w.services[0].object.status.clone()).unwrap();
    let upd = st.update.expect("update status present");
    assert_eq!(
        upd.state,
        legion_api::service::UpdateState::Paused,
        "data-only rollback must pause instead of looping: {upd:?}"
    );
    assert!(
        upd.message.contains("cannot roll back") || upd.message.contains("paused"),
        "expected explanatory pause message, got: {:?}",
        upd.message
    );
}

#[test]
fn compute_data_digest_hashes_runtime_refs_and_ignores_pull_secrets() {
    use crate::controller::plan::compute_data_digest;
    use std::collections::BTreeMap;
    let spec: ServiceSpec = serde_yaml_ng::from_str(
        r#"
replicas: 1
update:
  rollOnDataChange: true
pod:
  imagePullSecrets:
    - reg-cred
  containers:
    - name: app
      image: app:v1
      configs:
        - name: cfg-a
          target: /etc/a
      secrets:
        - name: sec-b
          target: /run/b
      env:
        - name: TOKEN
          secret: sec-env
"#,
    )
    .unwrap();

    let mut data: BTreeMap<(Kind, String, String), Option<Vec<u8>>> = BTreeMap::new();
    data.insert(
        (Kind::Config, "shop".into(), "cfg-a".into()),
        Some(b"v1".to_vec()),
    );
    data.insert(
        (Kind::Secret, "shop".into(), "sec-b".into()),
        Some(b"s1".to_vec()),
    );
    data.insert(
        (Kind::Secret, "shop".into(), "sec-env".into()),
        Some(b"e1".to_vec()),
    );
    data.insert(
        (Kind::Secret, "shop".into(), "reg-cred".into()),
        Some(b"pull-1".to_vec()),
    );
    data.insert(
        (Kind::Config, "shop".into(), "unrelated".into()),
        Some(b"u1".to_vec()),
    );

    let d0 = compute_data_digest("shop", &spec.pod, &data);
    assert_eq!(d0.len(), 32);
    assert_eq!(d0, compute_data_digest("shop", &spec.pod, &data));

    // Mutating imagePullSecrets or unrelated Config does not change digest.
    data.insert(
        (Kind::Secret, "shop".into(), "reg-cred".into()),
        Some(b"pull-2".to_vec()),
    );
    data.insert(
        (Kind::Config, "shop".into(), "unrelated".into()),
        Some(b"u2".to_vec()),
    );
    assert_eq!(d0, compute_data_digest("shop", &spec.pod, &data));

    // Mutating referenced Config changes digest.
    data.insert(
        (Kind::Config, "shop".into(), "cfg-a".into()),
        Some(b"v2".to_vec()),
    );
    let d1 = compute_data_digest("shop", &spec.pod, &data);
    assert_ne!(d0, d1);

    // Mutating referenced env Secret changes digest.
    data.insert(
        (Kind::Secret, "shop".into(), "sec-env".into()),
        Some(b"e2".to_vec()),
    );
    let d2 = compute_data_digest("shop", &spec.pod, &data);
    assert_ne!(d1, d2);
}

#[test]
fn autoscale_by_rps_concurrency_and_p95_latency() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node("n3", &[]);
    w.service(
        "web",
        "autoscale: { min: 1, max: 5, rps: 10, concurrency: 5, p95Latency: 100ms, downDelay: 30s }
pod:
  containers:
    - name: app
      image: app:1",
    );
    w.settle();
    assert_eq!(w.running().len(), 1);

    // 1. RPS spike (35 RPS with target 10 -> 4 replicas) even at zero CPU.
    w.memory.ingress.insert(
        ("shop".into(), "web".into()),
        crate::usage::AggregatedIngress {
            rps: 35.0,
            in_flight: 2,
            p95_latency_ms: Some(20),
        },
    );
    w.settle();
    assert_eq!(w.running().len(), 4);
    let st = w.scaled("web");
    assert_eq!(st.replicas, 4);
    assert_eq!(st.rps, Some(35.0));
    assert_eq!(st.in_flight, Some(2));
    assert_eq!(st.p95_latency_ms, Some(20));
    assert!(!st.scaled_to_zero);

    // 2. Within +/-10% deadband (37 RPS on 4 replicas = 9.25 vs 10) keeps 4.
    w.memory.ingress.insert(
        ("shop".into(), "web".into()),
        crate::usage::AggregatedIngress {
            rps: 37.0,
            in_flight: 1,
            p95_latency_ms: Some(20),
        },
    );
    w.advance(40);
    w.settle();
    assert_eq!(w.running().len(), 4);

    // 3. Concurrency spike (25 in-flight with target 5 -> 5 replicas, capped at max).
    w.memory.ingress.insert(
        ("shop".into(), "web".into()),
        crate::usage::AggregatedIngress {
            rps: 5.0,
            in_flight: 25,
            p95_latency_ms: Some(20),
        },
    );
    w.settle();
    assert_eq!(w.running().len(), 5);

    // 4. Low traffic waits for downDelay (30s) before shrinking to min=1.
    w.memory.ingress.clear();
    w.advance(15);
    w.settle();
    assert_eq!(w.running().len(), 5);
    w.advance(20);
    w.settle();
    assert_eq!(w.running().len(), 1);

    // 5. p95 latency spike (250ms vs 100ms target on 1 replica -> ceil(1 * 2.5) = 3).
    w.memory.ingress.insert(
        ("shop".into(), "web".into()),
        crate::usage::AggregatedIngress {
            rps: 2.0,
            in_flight: 1,
            p95_latency_ms: Some(250),
        },
    );
    let p = w.plan();
    w.apply(p.actions);
    assert_eq!(w.scaled("web").replicas, 3);
    assert_eq!(w.tasks.len(), 3);
}

#[test]
fn scale_to_zero_idles_down_and_wakes_on_request_without_flapping() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service(
        "api",
        "replicas: 1
autoscale: { min: 0, max: 4, rps: 10, concurrency: 2, downDelay: 10s, idleTimeout: 15s }
pod:
  containers:
    - name: app
      image: app:1",
    );
    w.settle();
    assert_eq!(w.running().len(), 1);
    assert!(!w.scaled("api").scaled_to_zero);

    // Stays at 1 while idle < idleTimeout (15s), even past downDelay (10s).
    w.advance(12);
    w.settle();
    assert_eq!(w.running().len(), 1);

    // Once idle >= idleTimeout (15s), scales down to 0 and marks scaledToZero.
    w.advance(4);
    w.settle();
    assert_eq!(w.running().len(), 0);
    let st = w.scaled("api");
    assert_eq!(st.replicas, 0);
    assert!(st.scaled_to_zero);

    // Stale wake timestamp from BEFORE it scaled to 0 does NOT wake it.
    let stale_wake = w.now - Duration::from_secs(5);
    w.memory
        .wakes
        .insert(("shop".into(), "api".into()), stale_wake);
    w.settle();
    assert_eq!(w.running().len(), 0);

    // Fresh WakeService timestamp wakes 0 -> 1 immediately.
    let fresh_wake = w.now;
    w.memory
        .wakes
        .insert(("shop".into(), "api".into()), fresh_wake);
    w.settle();
    assert_eq!(w.running().len(), 1);
    assert!(!w.scaled("api").scaled_to_zero);

    // Stays warm for a full idleTimeout (15s) after waking, then returns to 0.
    w.advance(10);
    w.settle();
    assert_eq!(w.running().len(), 1);
    w.advance(6);
    w.settle();
    assert_eq!(w.running().len(), 0);
    assert!(w.scaled("api").scaled_to_zero);

    // Burst wake with 6 queued in-flight requests (concurrency target 2) wakes directly to 3!
    let burst_wake = w.now;
    w.memory
        .wakes
        .insert(("shop".into(), "api".into()), burst_wake);
    w.memory.ingress.insert(
        ("shop".into(), "api".into()),
        crate::usage::AggregatedIngress {
            rps: 0.0,
            in_flight: 6,
            p95_latency_ms: None,
        },
    );
    w.settle();
    assert_eq!(w.running().len(), 3);
}

#[test]
fn scale_to_zero_does_not_abort_slow_image_pull_before_ready() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.service(
        "api",
        "replicas: 1
autoscale: { min: 0, max: 3, rps: 10, downDelay: 5s, idleTimeout: 10s }
pod:
  containers:
    - name: app
      image: app:1",
    );
    let p = w.plan();
    w.apply(p.actions);
    assert_eq!(w.tasks.len(), 1);

    // Simulate a 25-second image pull (longer than idleTimeout=10s): task is Preparing.
    w.tasks[0].status.state = TaskState::Preparing;
    w.tasks[0].status.ready = false;
    w.tasks[0].object.status = serde_json::to_value(&w.tasks[0].status).unwrap();
    for _ in 0..5 {
        w.advance(5);
        let p = w.plan();
        w.apply(p.actions);
        assert_eq!(
            w.scaled("api").replicas,
            1,
            "must not scale to 0 while Preparing"
        );
        assert!(!w.scaled("api").scaled_to_zero);
    }

    // Once the task becomes Running + ready, idleTimeout starts ticking from now.
    w.tasks[0].status.state = TaskState::Running;
    w.tasks[0].status.ready = true;
    w.tasks[0].object.status = serde_json::to_value(&w.tasks[0].status).unwrap();
    w.advance(6);
    w.settle();
    assert_eq!(w.running().len(), 1);
    w.advance(6);
    w.settle();
    assert_eq!(w.running().len(), 0);
    assert!(w.scaled("api").scaled_to_zero);
}

#[test]
fn max_replicas_per_node_caps_placement_and_unblocks_when_raised() {
    let mut w = World::new();
    for n in ["n1", "n2"] {
        w.node(n, &[]);
    }
    w.service(
        "web",
        "replicas: 3\npod: { containers: [{ name: w, image: \"w:1\" }] }\n\
         placement: { maxReplicasPerNode: 1 }",
    );
    w.settle();
    assert_eq!(w.placed("web"), ["n1", "n2"]);
    assert_eq!(
        waiting(&w, "web"),
        ["no node can run it: 2 maxReplicasPerNode"]
    );

    // Raising the cap to 2 allows the 3rd replica to place immediately.
    w.service(
        "web",
        "replicas: 3\npod: { containers: [{ name: w, image: \"w:1\" }] }\n\
         placement: { maxReplicasPerNode: 2 }",
    );
    w.settle();
    assert_eq!(w.placed("web").len(), 3);
    assert!(waiting(&w, "web").is_empty());
}

#[test]
fn dry_run_drain_flags_unschedulable_replicas_under_max_replicas_per_node() {
    let mut w = World::new();
    for n in ["n1", "n2"] {
        w.node(n, &[]);
    }
    w.service(
        "web",
        "replicas: 2\npod: { containers: [{ name: w, image: \"w:1\" }] }\n\
         placement: { maxReplicasPerNode: 1 }",
    );
    w.settle();
    assert_eq!(w.placed("web"), ["n1", "n2"]);

    let report = crate::controller::plan::dryrun::dry_run(
        crate::controller::plan::dryrun::Cluster {
            services: w.services.clone(),
            jobs: Default::default(),
            tasks: w.tasks.clone(),
            nodes: w.nodes.clone(),
            volumes: w.volumes.clone(),
            namespaces: w.namespaces.clone(),
        },
        &legion_api::dryrun::Change::Drain { node: "n1".into() },
        &crate::controller::plan::dryrun::Facts::default(),
        w.now,
    )
    .unwrap();
    assert!(
        report
            .findings
            .iter()
            .any(|f| f.reason == "unplaced" && f.message.contains("maxReplicasPerNode")),
        "expected dry_run finding for lost replica capacity, got: {:?}",
        report.findings
    );
}

#[test]
fn no_zfs_nodes_run_plain_volumes_and_skip_zfs_only_workloads() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node_mut("n2").status.platform.no_zfs = true;

    // Plain volume (no snapshots/replica/backup/block) schedules onto n2 too.
    w.volume_of("plain", serde_json::json!({ "size": "10G" }), "");
    w.service(
        "app",
        "replicas: 1\nplacement: { constraints: [\"node.name == n2\"] }\npod: { volumes: [{ name: data, volume: { name: plain } }], containers: [{ name: a, image: \"a:1\", volumeMounts: [{ name: data, path: /data }] }] }",
    );

    // Volume with snapshots avoids the --no-zfs node and lands on n1.
    w.volume_of(
        "snapped",
        serde_json::json!({ "snapshots": [{ "every": "1h", "keep": 6 }] }),
        "",
    );
    w.service(
        "snapped-svc",
        "replicas: 1\npod: { volumes: [{ name: data, volume: { name: snapped } }], containers: [{ name: a, image: \"a:1\", volumeMounts: [{ name: data, path: /data }] }] }",
    );

    // Stateful service with update.snapshot avoids the --no-zfs node.
    w.service(
        "stateful-snap",
        "mode: stateful\nreplicas: 1\nupdate: { snapshot: true }\npod: { volumes: [{ name: data, claim: { size: 1G } }], containers: [{ name: a, image: \"a:1\", volumeMounts: [{ name: data, path: /data }] }] }",
    );

    w.settle();
    assert_eq!(w.placed("app"), ["n2"]);
    assert_eq!(w.placed("snapped-svc"), ["n1"]);
    assert_eq!(w.placed("stateful-snap"), ["n1"]);

    // If only the --no-zfs node is active, a ZFS-only service waits with a clear reason.
    w.availability("n1", Availability::Pause);
    w.service(
        "replicated-vol",
        "mode: stateful\nreplicas: 1\npod: { volumes: [{ name: data, claim: { replica: {} } }], containers: [{ name: a, image: \"a:1\", volumeMounts: [{ name: data, path: /data }] }] }",
    );
    w.settle();
    assert!(w.placed("replicated-vol").is_empty());
    assert_eq!(
        waiting(&w, "replicated-vol"),
        ["no node can run it: 1 not active, 1 requires ZFS (node runs with --no-zfs)"]
    );
}

#[test]
fn migrations_never_target_or_send_from_no_zfs_nodes() {
    let mut w = World::new();
    w.node("n1", &[]);
    w.node("n2", &[]);
    w.node_mut("n2").status.platform.no_zfs = true;

    // A ZFS volume on n1 must not migrate onto n2 (--no-zfs) when n1 drains.
    w.service(
        "db",
        "mode: stateful\nreplicas: 1\npod: { volumes: [{ name: data, claim: { size: 1G } }], containers: [{ name: a, image: \"a:1\", volumeMounts: [{ name: data, path: /data }] }] }",
    );
    w.settle();
    let home = w.placed("db")[0].clone();
    if home == "n2" {
        // Force it onto n1 first for the drain-from-ZFS check.
        w.availability("n2", Availability::Pause);
        w.settle();
    }
    w.availability("n2", Availability::Active);
    let vol_key = ("shop".to_owned(), "data-db-0".to_owned());
    {
        let v = w.volumes.get_mut(&vol_key).unwrap();
        v.status.node = "n1".into();
        v.status.dataset = "tank/legion/volumes/shop/data-db-0".into();
        v.object.status = serde_json::to_value(&v.status).unwrap();
    }
    w.availability("n1", Availability::Drain);
    w.settle();
    assert!(
        w.volumes[&vol_key].status.migration.is_none(),
        "must not start ZFS migration onto --no-zfs node n2"
    );

    // Conversely, a host-directory volume on n2 (--no-zfs) must not start a ZFS migration when n2 drains.
    w.availability("n1", Availability::Active);
    {
        let v = w.volumes.get_mut(&vol_key).unwrap();
        v.status.node = "n2".into();
        v.status.dataset = "/var/lib/legion/volumes/shop/data-db-0".into();
        v.object.status = serde_json::to_value(&v.status).unwrap();
    }
    w.availability("n2", Availability::Drain);
    w.settle();
    assert!(
        w.volumes[&vol_key].status.migration.is_none(),
        "must not start ZFS migration from --no-zfs node n2"
    );
    let drain = w.node_mut("n2").status.drain.clone().unwrap();
    assert!(
        drain
            .remaining
            .iter()
            .any(|i| i.kind == "Volume" && i.message.contains("cannot be moved without ZFS")),
        "expected drain message explaining host directory volume cannot move: {drain:?}"
    );
}
