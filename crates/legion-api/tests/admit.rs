use legion_api::service::{PortRef, ServiceSpec};
use legion_api::{Error, Kind, Object, admit, parse};

fn object(yaml: &str) -> Object {
    serde_yaml_ng::from_str(yaml).unwrap()
}

fn admitted(yaml: &str) -> Object {
    let mut o = object(yaml);
    admit(&mut o).unwrap_or_else(|e| panic!("{e}"));
    o
}

fn rejected(yaml: &str) -> String {
    let mut o = object(yaml);
    admit(&mut o).expect_err("admitted").to_string()
}

fn service(spec: &str) -> String {
    format!(
        "apiVersion: legion/v1\nkind: Service\nmetadata: {{ name: web, namespace: shop }}\nspec:\n{spec}"
    )
}

/// The example from DESIGN.md §7.
const DESIGN_EXAMPLE: &str = r#"
apiVersion: legion/v1
kind: Service
metadata: { name: web, namespace: shop }
spec:
  mode: replicated            # replicated | global | stateful
  replicas: 3
  pod:
    initContainers:
      - name: migrate
        image: registry.example/shop/web:1.4
        command: ["/app/migrate"]
    containers:
      - name: web
        image: registry.example/shop/web:1.4
        ports: [{ name: http, containerPort: 8080 }]
        env: [{ name: DB_URL, secret: db-url }]
        resources:
          requests: { cpu: 500m, memory: 256Mi }
          limits:   { cpu: 1, memory: 512Mi, maxproc: 256 }
        probes:
          readiness: { http: { path: /ready, port: http }, period: 5s }
          liveness:  { http: { path: /live,  port: http }, failureThreshold: 3 }
        volumeMounts: [{ name: uploads, path: /var/uploads }]
      - name: log-shipper
        image: registry.example/tools/shipper:2
    volumes:
      - name: uploads
        volume: { name: uploads }
    restartPolicy: { condition: on-failure, maxAttempts: 5, delay: 5s }
  placement:
    constraints: ["node.labels.disk == ssd"]
    preferences: [{ spread: node.labels.zone }]
    tolerations: [{ key: dedicated, value: shop, effect: NoSchedule }]
  endpoint:
    mode: vip
    ports: [{ name: http, port: 80, targetPort: http, publish: ingress, publishedPort: 8080 }]
  update:
    parallelism: 1
    delay: 10s
    order: start-first
    failureAction: rollback
  maxUnavailable: 1
"#;

#[test]
fn design_example_is_admitted() {
    let o = admitted(DESIGN_EXAMPLE);
    let spec: ServiceSpec = parse(&o.spec).unwrap();
    assert_eq!(spec.replicas, Some(3));
    assert_eq!(spec.max_unavailable, Some(1));
    let web = &spec.pod.containers[0];
    assert_eq!(web.resources.requests.cpu.unwrap().millis(), 500);
    assert_eq!(web.resources.limits.memory.unwrap().0, 512 << 20);
    let readiness = web.probes.readiness.as_ref().unwrap();
    assert_eq!(readiness.period.millis(), 5000);
    // Defaults are written out.
    assert_eq!(readiness.timeout.millis(), 1000);
    assert_eq!(o.spec["pod"]["stopGracePeriod"], "10s");
    assert_eq!(
        spec.pod.resolve_port(&PortRef::Name("http".into())),
        Some(8080)
    );
    assert_eq!(spec.pod.requests().memory.0, 256 << 20);
}

#[test]
fn pod_requests_saturate() {
    let o = admitted(&service(
        "  pod:
    containers:
      - { name: a, image: a:1, resources: { requests: { memory: \"9223372036854775808\" } } }
      - { name: b, image: b:1, resources: { requests: { memory: \"9223372036854775809\" } } }
",
    ));
    let spec: ServiceSpec = parse(&o.spec).unwrap();
    assert_eq!(spec.pod.requests().memory.0, u64::MAX);
}

#[test]
fn admission_is_idempotent() {
    let once = admitted(DESIGN_EXAMPLE);
    let mut twice = once.clone();
    admit(&mut twice).unwrap();
    assert_eq!(once, twice);
}

#[test]
fn equivalent_manifests_store_the_same_spec() {
    let a = admitted(&service(
        "  pod:\n    containers: [{ name: web, image: web:1, resources: { limits: { cpu: 0.5, memory: 1073741824 } } }]\n",
    ));
    let b = admitted(&service(
        "  replicas: 1\n  pod:\n    containers: [{ name: web, image: web:1, resources: { limits: { cpu: 500m, memory: 1Gi } } }]\n    restartPolicy: { condition: any }\n",
    ));
    assert_eq!(a.spec, b.spec);
    assert_eq!(
        a.spec["pod"]["containers"][0]["resources"]["limits"]["memory"],
        "1Gi"
    );
}

#[test]
fn errors_name_the_field() {
    let cases = [
        (
            "  pod:\n    containers: [{ name: web }]\n",
            "spec.pod.containers[0]: missing field `image`",
        ),
        (
            "  pod:\n    containers: [{ name: web, image: web:1, imagee: x }]\n",
            "spec.pod.containers[0].imagee: unknown field `imagee`",
        ),
        (
            "  pod:\n    containers: [{ name: Web, image: web:1 }]\n",
            "spec.pod.containers[0].name: invalid name",
        ),
        (
            "  pod:\n    containers: [{ name: web, image: web:1, resources: { limits: { memory: lots } } }]\n",
            "spec.pod.containers[0].resources.limits.memory: invalid byte quantity",
        ),
        (
            "  pod:\n    containers:\n      - { name: a, image: a:1, ports: [{ containerPort: 80 }] }\n      - { name: b, image: b:1, ports: [{ containerPort: 80 }] }\n",
            "spec.pod.containers[1].ports[0].containerPort: port 80/tcp is already used in the pod",
        ),
        (
            "  pod:\n    containers: [{ name: web, image: web:1, probes: { readiness: { http: { port: http } } } }]\n",
            "spec.pod.containers[0].probes.readiness.http.port: no container port named `http`",
        ),
        (
            "  pod:\n    containers: [{ name: web, image: web:1, probes: { liveness: { period: 5s } } }]\n",
            "spec.pod.containers[0].probes.liveness: set exactly one of",
        ),
        (
            "  pod:
    containers: [{ name: web, image: web:1, ports: [{ name: http, containerPort: 80 }], probes: { liveness: { http: { path: \"/live now\", port: http } } } }]
",
            "spec.pod.containers[0].probes.liveness.http.path: must start with `/`, of printable ASCII",
        ),
        (
            "  pod:\n    containers: [{ name: web, image: web:1, volumeMounts: [{ name: data, path: /data }] }]\n",
            "spec.pod.containers[0].volumeMounts[0].name: no pod volume named \"data\"",
        ),
        (
            "  pod:\n    containers: [{ name: web, image: web:1, env: [{ name: A, value: x, secret: s }] }]\n",
            "spec.pod.containers[0].env[0]: set exactly one of",
        ),
        (
            "  pod:\n    containers: [{ name: web, image: web:1, resources: { requests: { cpu: 2 }, limits: { cpu: 1 } } }]\n",
            "spec.pod.containers[0].resources.requests.cpu: request 2 is above the limit 1",
        ),
        (
            "  mode: global\n  replicas: 2\n  pod:\n    containers: [{ name: web, image: web:1 }]\n",
            "spec.replicas: a global service",
        ),
        (
            "  pod:\n    containers: [{ name: web, image: web:1 }]\n  placement: { constraints: [\"node.labels.disk = ssd\"] }\n",
            "spec.placement.constraints[0]:",
        ),
        (
            "  pod:\n    containers: [{ name: web, image: web:1 }]\n  endpoint: { ports: [{ port: 80, publishedPort: 8080 }] }\n",
            "spec.endpoint.ports[0].publishedPort: set `publish: ingress`",
        ),
        (
            "  pod:\n    containers: []\n",
            "spec.pod.containers: a pod needs",
        ),
        (
            "  mode: stateful\n  pod:\n    containers: [{ name: web, image: web:1 }]\n    volumes: [{ name: dddddddddddddddddddddddddddddddddddddddddddddddddddddddddd, claim: {} }]\n",
            "spec.pod.volumes[0].name: the name of Volume dddddddddddddddddddddddddddddddddddddddddddddddddddddddddd-web-0 would be over 63 characters",
        ),
        (
            "  mode: stateful\n  pod:\n    containers: [{ name: web, image: web:1 }]\n    volumes: [{ name: data, claim: {}, tmpfs: {} }]\n",
            "spec.pod.volumes[0]: set exactly one of `volume`, `tmpfs` and `claim`",
        ),
        (
            "  pod:\n    containers: [{ name: web, image: web:1 }]\n    volumes: [{ name: data, claim: {} }]\n",
            "spec.pod.volumes: volume \"data\": only a stateful service's tasks claim volumes",
        ),
        (
            "  mode: stateful\n  update: { order: start-first }\n  pod:\n    containers: [{ name: web, image: web:1 }]\n",
            "spec.update.order: a stateful task's volumes are its own",
        ),
        (
            "  replicas: 65537
  pod:
    containers: [{ name: web, image: web:1 }]
",
            "spec.replicas: 65537 is above the limit of 65536",
        ),
        (
            "  autoscale: { min: 1, max: 4294967295, cpu: 50 }
  pod:
    containers: [{ name: web, image: web:1, resources: { requests: { cpu: 1 } } }]
",
            "spec.autoscale.max: 4294967295 is above the limit",
        ),
        (
            "  replicas: 9
  autoscale: { min: 2, max: 5, cpu: 50 }
  pod:
    containers: [{ name: web, image: web:1, resources: { requests: { cpu: 1 } } }]
",
            "spec.replicas: 9: where an autoscaled service starts, between min 2 and max 5",
        ),
        (
            "  autoscale: { min: 1, max: 5, cpu: 50 }
  pod:
    containers: [{ name: web, image: web:1, resources: { requests: { cpu: 0 } } }]
",
            "spec.autoscale.cpu: container \"web\" requests no cpu above zero",
        ),
        (
            "  pod:
    containers: [{ name: dns, image: dns:1, ports: [{ name: dns, containerPort: 53, protocol: udp }] }]
  endpoint: { ports: [{ port: 53, targetPort: dns }] }
",
            "spec.endpoint.ports[0].targetPort: no container port named `dns` for tcp in the pod",
        ),
        (
            "  pod:
    initContainers: [{ name: seed, image: web:1, ports: [{ name: http, containerPort: 80 }] }]
    containers: [{ name: web, image: web:1, probes: { readiness: { tcp: { port: http } } } }]
",
            "spec.pod.containers[0].probes.readiness.tcp.port: no container port named `http`",
        ),
        (
            "  pod:
    containers: [{ name: web, image: web:1, resources: { limits: { memory: 0 } } }]
",
            "spec.pod.containers[0].resources.limits.memory: must be above zero",
        ),
        (
            "  pod:
    containers: [{ name: web, image: web:1 }]
    volumes: [{ name: scratch, tmpfs: { size: 0 } }]
",
            "spec.pod.volumes[0].tmpfs.size: must be above zero",
        ),
        (
            "  pod:
    containers: [{ name: web, image: web:1, ports: [{ name: \"8080\", containerPort: 80 }] }]
",
            "spec.pod.containers[0].ports[0].name: must not be all digits",
        ),
    ];
    for (spec, want) in cases {
        let got = rejected(&service(spec));
        assert!(
            got.starts_with(&format!("invalid Service: {want}")),
            "for\n{spec}\ngot:  {got}\nwant: invalid Service: {want}"
        );
    }
}

#[test]
fn secret_text_is_stored_as_base64() {
    let o = admitted(
        "apiVersion: legion/v1\nkind: Secret\nmetadata: { name: db-url, namespace: shop }\nspec: { text: postgres://db }\n",
    );
    assert_eq!(
        o.spec,
        serde_json::json!({ "data": "cG9zdGdyZXM6Ly9kYg==" })
    );
    let spec: legion_api::data::SecretSpec = parse(&o.spec).unwrap();
    assert_eq!(spec.bytes().unwrap(), b"postgres://db");

    assert!(rejected("apiVersion: legion/v1\nkind: Secret\nmetadata: { name: s, namespace: shop }\nspec: { data: \"not base64!\" }\n")
        .contains("spec.data: not valid base64"));
}

#[test]
fn empty_specs_get_defaults() {
    let ns = admitted("apiVersion: legion/v1\nkind: Namespace\nmetadata: { name: shop }\n");
    assert_eq!(ns.spec, serde_json::json!({ "isolation": "namespace" }));
    let node = admitted("apiVersion: legion/v1\nkind: Node\nmetadata: { name: n1 }\n");
    assert_eq!(
        node.spec,
        serde_json::json!({ "availability": "active", "role": "worker" })
    );
    let vol = admitted(
        "apiVersion: legion/v1\nkind: Volume\nmetadata: { name: data, namespace: shop }\nspec: { size: 10Gi }\n",
    );
    assert_eq!(
        vol.spec,
        serde_json::json!({ "driver": "zfs", "size": "10Gi" })
    );
}

#[test]
fn kinds_not_written_through_admission() {
    let mut task = Object::new(Kind::Task, "shop", "web-1", serde_json::json!({}));
    assert_eq!(admit(&mut task), Err(Error::Managed(Kind::Task)));
}

#[test]
fn routes_take_a_host_and_default_to_the_root_path() {
    let mut route = Object::new(
        Kind::Route,
        "shop",
        "www",
        serde_json::json!({ "host": "shop.example.org", "service": "web" }),
    );
    admit(&mut route).unwrap();
    assert_eq!(
        route.spec,
        serde_json::json!({ "host": "shop.example.org", "path": "/", "service": "web" })
    );
    let mut bad = Object::new(
        Kind::Route,
        "shop",
        "www",
        serde_json::json!({ "service": "web" }),
    );
    assert!(admit(&mut bad).is_err());
}

fn job(spec: &str) -> String {
    format!(
        "apiVersion: legion/v1
kind: Job
metadata: {{ name: backup, namespace: shop }}
spec:
{spec}"
    )
}

fn cron_job(name: &str, spec: &str) -> String {
    format!(
        "apiVersion: legion/v1
kind: CronJob
metadata: {{ name: {name}, namespace: shop }}
spec:
{spec}"
    )
}

const POD: &str = "  pod: { containers: [{ name: dump, image: \"tools:1\" }] }
";

#[test]
fn jobs() {
    // Defaults written out; the pod restarts nothing in place.
    let o = admitted(&job(POD));
    assert_eq!(o.spec["mode"], "replicated");
    assert_eq!(o.spec["completions"], 1);
    assert_eq!(o.spec["parallelism"], 1);
    assert_eq!(o.spec["backoffLimit"], 6);
    assert_eq!(o.spec["pod"]["restartPolicy"]["condition"], "none");
    let o = admitted(&job("  mode: global
  activeDeadline: 10m
  pod:
    containers: [{ name: dump, image: \"tools:1\" }]
    restartPolicy: { condition: on-failure, maxAttempts: 2 }
"));
    assert_eq!(o.spec["pod"]["restartPolicy"]["condition"], "on-failure");
    assert_eq!(o.spec["activeDeadline"], "10m");
    assert!(o.spec.get("completions").is_none());

    for (spec, why) in [
        (
            "  pod:
    containers: [{ name: dump, image: \"tools:1\" }]
    restartPolicy: { condition: any }
"
            .to_owned(),
            "spec.pod.restartPolicy.condition: a Job's pod runs to completion",
        ),
        (
            format!(
                "  completions: 0
{POD}"
            ),
            "spec.completions: must be at least 1",
        ),
        (
            format!(
                "  completions: 4294967295
{POD}"
            ),
            "spec.completions: 4294967295 is above the limit of 65536",
        ),
        (
            format!(
                "  parallelism: 65537
{POD}"
            ),
            "spec.parallelism: 65537 is above the limit",
        ),
        (
            format!(
                "  mode: global
  parallelism: 2
{POD}"
            ),
            "spec.parallelism: a global job",
        ),
        (
            format!(
                "  activeDeadline: 0s
{POD}"
            ),
            "spec.activeDeadline",
        ),
        (
            format!(
                "  activeDeadline: 500ms
{POD}"
            ),
            "spec.activeDeadline: must be at least 1s",
        ),
        (
            "  pod: { containers: [] }
"
            .to_owned(),
            "spec.pod.containers",
        ),
    ] {
        let e = rejected(&job(&spec));
        assert!(e.contains(why), "{e}");
    }
}

#[test]
fn cron_jobs() {
    let o = admitted(&cron_job(
        "nightly",
        &format!(
            "  schedule: \"30 2 * * *\"
  job:
  {POD}"
        ),
    ));
    assert_eq!(o.spec["concurrencyPolicy"], "allow");
    assert_eq!(o.spec["suspend"], false);
    assert_eq!(o.spec["successfulJobsHistoryLimit"], 3);
    assert_eq!(o.spec["failedJobsHistoryLimit"], 1);
    assert_eq!(o.spec["job"]["completions"], 1);
    assert_eq!(o.spec["job"]["pod"]["restartPolicy"]["condition"], "none");

    let e = rejected(&cron_job(
        "nightly",
        &format!(
            "  schedule: \"61 * * * *\"
  job:
  {POD}"
        ),
    ));
    assert!(e.contains("spec.schedule: minute \"61\""), "{e}");
    let e = rejected(&cron_job(
        "nightly",
        "  schedule: \"@daily\"
  job: { pod: { containers: [{ name: a, image: i }], restartPolicy: { condition: any } } }
",
    ));
    assert!(e.contains("spec.job.pod.restartPolicy.condition"), "{e}");
    let long = "a".repeat(53);
    let e = rejected(&cron_job(
        &long,
        &format!(
            "  schedule: \"@daily\"
  job:
  {POD}"
        ),
    ));
    assert!(e.contains("at most 52 characters"), "{e}");
    let e = rejected(&cron_job(
        "nightly",
        &format!(
            "  schedule: \"@daily\"
  startingDeadline: 900ms
  job:
  {POD}"
        ),
    ));
    assert!(
        e.contains("spec.startingDeadline: must be at least 1s"),
        "{e}"
    );
}

#[test]
fn ports_from_signed_integers() {
    use serde::Deserialize;
    use serde::de::value::{Error as DeError, I64Deserializer};
    // Formats that hand out positive integers as i64 still give ports.
    let port = |n| PortRef::deserialize(I64Deserializer::<DeError>::new(n));
    assert_eq!(port(8080).unwrap(), PortRef::Number(8080));
    assert!(port(0).is_err());
    assert!(port(-1).is_err());
    assert!(port(65536).is_err());
}

#[test]
fn the_size_limit_holds_with_defaults_filled_in() {
    // Probes grow with their defaults: under the limit as sent,
    // over it as stored, so refused rather than stored unrestorable.
    let service = |n: usize| -> Object {
        let containers: Vec<_> = (0..n)
            .map(|i| {
                serde_json::json!({
                    "name": format!("c{i:06}"),
                    "image": "i",
                    "probes": { "readiness": { "tcp": { "port": 80 } } },
                })
            })
            .collect();
        serde_json::from_value(serde_json::json!({
            "apiVersion": "legion/v1",
            "kind": "Service",
            "metadata": { "name": "web", "namespace": "shop" },
            "spec": { "pod": { "containers": containers } },
        }))
        .unwrap()
    };
    let size = |o: &Object| serde_json::to_vec(&o.spec).unwrap().len();
    let (mut a, mut b) = (service(100), service(200));
    let sent = (size(&b) - size(&a)) / 100;
    admit(&mut a).unwrap();
    admit(&mut b).unwrap();
    let stored = (size(&b) - size(&a)) / 100;
    assert!(stored > sent + sent / 2, "{sent} grows to {stored} only");
    let mut big = service(legion_api::admit::MAX_OBJECT / sent - 100);
    assert!(size(&big) < legion_api::admit::MAX_OBJECT);
    let e = admit(&mut big).expect_err("admitted").to_string();
    assert!(e.contains("limit"), "{e}");
}

#[test]
fn block_volume_claims_are_rejected_without_vms() {
    let e = rejected(&service(
        "  mode: stateful\n  pod:\n    containers: [{ name: app, image: \"a:1\" }]\n    volumes: [{ name: d, claim: { size: 1Gi, volumeMode: block } }]\n",
    ));
    assert!(e.contains("not supported"), "{e}");
}

#[test]
fn a_replicated_database_is_admitted_on_a_stateful_service_alone() {
    let ok = service(
        "  mode: stateful\n  replicas: 3\n  replication: { plugin: postgres, synchronous: 1, read: true }\n  pod:\n    onPartition: stop\n    containers: [{ name: pg, image: pg:17 }]\n    volumes: [{ name: data, claim: { size: 1Gi } }]\n",
    );
    let o = admitted(&ok);
    assert_eq!(o.spec["replication"]["failover"], "automatic");
    assert_eq!(o.spec["replication"]["failoverAfter"], "30s");
    let manual = service(
        "  mode: stateful\n  replication: { plugin: postgres, failover: manual }\n  pod:\n    containers: [{ name: pg, image: pg:17 }]\n",
    );
    admitted(&manual);
    for (spec, error) in [
        (
            "  replication: { plugin: postgres, failover: manual }\n  pod:\n    containers: [{ name: pg, image: pg:17 }]\n",
            "spec.replication: only a stateful service's members replicate",
        ),
        (
            "  mode: stateful\n  replication: { plugin: postgres }\n  pod:\n    containers: [{ name: pg, image: pg:17 }]\n",
            "spec.pod.onPartition: `replication.failover: automatic` needs `onPartition: stop`",
        ),
        (
            "  mode: stateful\n  replication: { plugin: postgres, failover: manual }\n  pod:\n    containers: [{ name: pg, image: pg:17 }]\n    volumes: [{ name: data, claim: { replica: {} } }]\n",
            "spec.pod.volumes[data].claim.replica: the members replicate the database themselves",
        ),
        (
            "  mode: stateful\n  replicas: 2\n  replication: { plugin: postgres, failover: manual, synchronous: 2 }\n  pod:\n    containers: [{ name: pg, image: pg:17 }]\n",
            "spec.replication.synchronous: 2: below the replica count (2)",
        ),
        (
            "  mode: stateful\n  replication: { plugin: postgres, failover: manual, bogus: 1 }\n  pod:\n    containers: [{ name: pg, image: pg:17 }]\n",
            "bogus",
        ),
    ] {
        let e = rejected(&service(spec));
        assert!(e.contains(error), "{e}\nwanted: {error}");
    }
}
