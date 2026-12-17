import{t as e}from"./DK3Fl9T5.js";import{a as t}from"./DlqVGVXv.js";var ee=`---
title: CronJobs
summary: Make a Job on a schedule, run one now, and suspend or resume the schedule.
pages: /k/CronJob, /k/CronJob/*
order: 50
related: apps/jobs, apps/tasks, apps/resources, create/apply
---
A CronJob makes a [Job](/docs/apps/jobs) on a schedule: a nightly backup, a report every hour. Each run is a Job named \`<cronjob>-<minute>\`, labelled \`legion.cronjob: <cronjob>\`, so there is at most one run a minute. The CronJob keeps a few finished Jobs as its history and deletes older ones.

The CronJobs list and a CronJob's page are the generic [resource pages](/docs/apps/resources), with the actions **Run now** and **Suspend**.

## Opening it

- In the side bar, choose **Applications** > **CronJobs**. The address is \`/k/CronJob\`.
- Choose a CronJob's name to open its page, \`/k/CronJob/<namespace>/<name>\`.

## What it shows

### The list

| Column | What it is |
|---|---|
| **Name**, **Namespace** | The CronJob. |
| **Schedule** | Its five-field cron schedule, in UTC. |

### The detail page

A CronJob's page has the tabs **Details**, **Events** and **YAML**. **Details** shows the schedule, version, UID and labels, and notes, then **Runs**: the Jobs the CronJob made, newest first, each with its state, when it started and finished, and how many of its tasks succeeded, failed or run. **Events** says each run started (**Ran**, with its Job) or skipped (**Skipped**, with why), and each change to the spec. **YAML** shows the CronJob as stored, with its status:

| Status field | Meaning |
|---|---|
| \`lastSchedule\` | The latest run time dealt with, run or skipped. Set when the controller first sees the CronJob: earlier runs are not owed. |
| \`lastJob\` | The Job of the latest run. |
| \`message\` | Why the latest run did not happen, if it did not. |

The CronJob's actions are **Edit YAML**, **Run now**, **Suspend** (or **Resume**) and **Delete**.

## The CronJob spec

| Field | Default | Meaning |
|---|---|---|
| \`schedule\` | | Five-field cron schedule in UTC: minute, hour, day of month, month, day of week. For example \`30 2 * * *\` is 02:30 UTC every day. |
| \`concurrencyPolicy\` | \`allow\` | What a run does while an earlier run's Job still runs: \`allow\` runs alongside it, \`forbid\` skips the new run, \`replace\` stops the old Job and takes its place. |
| \`startingDeadline\` | none | A run that could not start within this of its time is skipped. At least \`1s\`. |
| \`suspend\` | false | No new runs while set; running Jobs go on. |
| \`successfulJobsHistoryLimit\` | 3 | Succeeded Jobs kept. |
| \`failedJobsHistoryLimit\` | 1 | Failed Jobs kept. |
| \`job\` | | The Job spec each run makes. See [Jobs](/docs/apps/jobs#the-job-spec). |

\`\`\`yaml
apiVersion: legion/v1
kind: CronJob
metadata: { name: backup, namespace: shop }
spec:
  schedule: "30 2 * * *"
  concurrencyPolicy: forbid
  job:
    completions: 1
    backoffLimit: 3
    activeDeadline: 1h
    pod:
      containers: [{ name: dump, image: "registry.example/shop/tools:1" }]
\`\`\`

## Tasks

### How to make a CronJob

1. Open [Apply YAML](/apply).
2. Write or paste the CronJob, as in the example above.
3. Choose **Show changes**, then **Apply**. A schedule that is not valid cron is refused with the reason, at \`spec.schedule\`.

### How to run a CronJob now

1. Open the CronJob.
2. Choose **Run now**. It makes a run now, outside its schedule. It does not ask first.
3. The message says which Job was made, as \`Job/{namespace}/{job} started, for CronJob/{namespace}/{name}\`. Open **Applications** > **Jobs** to follow it.

A run is named for its minute. A second **Run now** in the same minute, or in the minute of a scheduled run, is refused: the error, shown under the buttons, says the CronJob already ran this minute.

### How to suspend and resume a CronJob

1. Choose **Suspend**. The CronJob makes no new runs. Jobs already running go on.
2. Choose **Resume** to start the schedule again.

Neither asks first. The message says \`{name} suspended\` or \`{name} resumed\`.

### How to see a CronJob's runs

Open the CronJob: its **Details** tab lists them under **Runs**, as they start and end. Each links to its Job.

Or open **Applications** > **Jobs** and type \`legion.cronjob=<name>\` in the filter, for example \`legion.cronjob=backup\`.

### How to delete a CronJob

1. Choose **Delete**.
2. Confirm. It makes no more runs.

## Permissions

| What | Role needed in the CronJob's namespace |
|---|---|
| See the list and pages | Any role |
| Run now, suspend, resume, edit, delete | \`edit\` or \`admin\`, or the cluster admin |

## Troubleshooting

| What you see | What it means |
|---|---|
| No run at the time expected | The schedule is in UTC, not your local time. Check \`lastSchedule\` and \`message\` on the **YAML** tab. |
| A run was skipped | With \`concurrencyPolicy: forbid\`, a run is skipped while the last one still runs; with \`startingDeadline\`, a run that could not start in time is skipped. \`message\` says which. |
| \`CronJob/{namespace}/{name} already ran this minute, as Job/…\` | A Job for this minute is there already, from the schedule or an earlier **Run now**. Wait for the next minute. |
| Old runs gone | The CronJob keeps only \`successfulJobsHistoryLimit\` succeeded and \`failedJobsHistoryLimit\` failed Jobs. |
`,n="---\ntitle: GitRepos\nsummary: Reconcile Legion manifests continuously from a Git repository into a namespace.\npages: /k/GitRepo, /k/GitRepo/*\norder: 48\nrelated: apps/resources, apps/services, config/secrets, create/apply\n---\nA `GitRepo` points Legion at a Git repository and continuously reconciles the YAML manifests inside a path into the `GitRepo`'s namespace. Whenever the repository advances, the spec changes, drift occurs out of band, or a push webhook or **Sync now** triggers a run, the leader fetches the commit, applies changes in dependency order, heals drift, and optionally prunes objects removed from Git.\n\n## Security boundaries\n\n- A `GitRepo` is strictly namespaced: it may only manage `Config`, `Secret`, `Volume`, `NetworkPolicy`, `Build`, `Service`, `Job`, `CronJob`, and `Route` objects inside its own namespace.\n- Cluster-scoped kinds, cross-namespace manifests, `RoleBinding`, `Task`, and nested `GitRepo` objects are refused before anything is written.\n- SSH URLs require a pinned `spec.hostKey`; HTTP(S) and SSH credentials are read from a namespace `Secret` (`spec.authSecret`) and never appear in logs, status, or diffs. `Secret` payloads are redacted from `status.diff`.\n- Pruning (`spec.prune: true`) runs only after a clean fetch and apply, and only removes objects still carrying the label `legion.gitops: <repo name>`.\n\n## Opening it\n\n- In the side bar, choose **Applications** > **GitRepos**. The address is `/k/GitRepo`.\n- Choose a GitRepo's name to open its page, `/k/GitRepo/<namespace>/<name>`.\n\n## What it shows\n\n### The list\n\n| Column | What it is |\n|---|---|\n| **Name**, **Namespace** | The `GitRepo`. |\n| **State** | `synced`, `syncing`, `drifted`, `failed`, `suspended`, or `pending`, in colour. |\n| **Ref** | Branch, tag, or commit SHA (`HEAD` when omitted). |\n| **Commit** | Short commit SHA last reconciled. |\n| **Managed** | Count of objects currently managed by this repository. |\n| **Last sync** | Timestamp of the latest reconciliation. |\n\n### The detail page\n\nA `GitRepo`'s page has the tabs **Details**, **Events**, and **YAML**.\n\n- **Details**: repository URL, ref, path, interval, prune setting, commit, managed objects with direct links, the unified diff of the latest changes (with `Secret` values redacted), and the 10 most recent sync runs.\n- **Events**: state transitions and sync failures recorded for the `GitRepo`.\n- **YAML**: the stored object, including full `status`.\n\nActions on a `GitRepo`:\n\n- **Sync now**: triggers an immediate reconciliation even if the remote commit has not changed (useful to check and heal drift on demand).\n- **Suspend** / **Resume**: toggles `spec.suspend` to pause or resume automatic reconciliation.\n- **Edit YAML** and **Delete**: edit the repository specification or remove the `GitRepo` (its already-applied objects stay in the namespace).\n\n## Push webhooks\n\nWhen `spec.webhookSecret` names a `Secret` in the same namespace, Git hosts can trigger immediate syncs by sending `POST /api/gitops/webhook/<namespace>/<name>` to the console/gateway listener with a signed payload:\n\n- **GitHub**: `X-Hub-Signature-256: sha256=<hex>`\n- **Gitea / Forgejo**: `X-Gitea-Signature: <hex>`\n- **GitLab**: `X-Gitlab-Token: <secret>`\n\n## Example\n\n```yaml\napiVersion: legion/v1\nkind: GitRepo\nmetadata:\n  name: prod-apps\n  namespace: shop\nspec:\n  url: https://github.com/example/shop-deploy.git\n  ref: main\n  path: deploy/prod\n  intervalSeconds: 60\n  prune: true\n```\n\n## CLI\n\n```sh\nlegion get gitrepo -n shop\nlegion gitrepo status prod-apps -n shop --diff\nlegion gitrepo sync prod-apps -n shop --wait\nlegion gitrepo suspend prod-apps -n shop\nlegion gitrepo resume prod-apps -n shop\n```\n",r=`---
title: Jobs
summary: Run pods to completion, retrying failures, and follow their tasks and logs.
pages: /k/Job, /k/Job/*
order: 40
related: apps/cronjobs, apps/tasks, apps/resources, apps/service-details, create/apply
---
A Job runs a pod to completion: a migration, a batch run, a backup. Unlike a Service, it does not keep tasks running. A task that succeeds counts as a completion; a task that fails is retried as a new task, up to \`backoffLimit\`. When enough tasks have completed, the Job is \`complete\`. When it runs out of retries or time, it is \`failed\`.

The Jobs list and a Job's page are the generic [resource pages](/docs/apps/resources). A [CronJob](/docs/apps/cronjobs) makes a Job for each of its runs.

## Opening it

- In the side bar, choose **Applications** > **Jobs**. The address is \`/k/Job\`.
- Choose a Job's name to open its page, \`/k/Job/<namespace>/<name>\`.
- From a task of a Job, choose the **Service** link on its **Details** tab.

## What it shows

### The list

| Column | What it is |
|---|---|
| **Name**, **Namespace** | The Job. |
| **State** | \`running\`, \`complete\` or \`failed\`, in colour. |
| **Completions** | The number of tasks that must complete, as the spec says. Empty for a global Job. |

The Jobs a CronJob made carry the label \`legion.cronjob: <cronjob name>\`. Filter on it, for example \`legion.cronjob=backup\`, to see one CronJob's runs.

### The detail page

A Job's page has the tabs **Details**, **Logs**, **Events** and **YAML**.

- **Details**: the State and Completions, version, UID and labels, then **Tasks**, the Job's tasks with their state, node, IP and restarts. See [Tasks](/docs/apps/service-details#tasks).
- **Logs**: a search through the logs of all the Job's tasks. See [Log search](/docs/apps/service-details#log-search).
- **Events**: what happened to the Job and its tasks lately.
- **YAML**: the Job as stored. Its status holds \`active\`, \`succeeded\` and \`failed\` counts, and when it \`started\` and \`finished\`.

A Job's actions are **Edit YAML** and **Delete**.

## The Job spec

| Field | Default | Meaning |
|---|---|---|
| \`mode\` | \`replicated\` | \`replicated\`: \`completions\` tasks, \`parallelism\` at a time. \`global\`: one task on every eligible node. |
| \`completions\` | 1 | Replicated only: tasks that must complete. |
| \`parallelism\` | 1 | Replicated only: at most this many tasks at once. |
| \`backoffLimit\` | 6 | Failed tasks allowed before the Job fails. |
| \`activeDeadline\` | none | The Job fails if it runs longer than this, for example \`30m\`. |
| \`pod\` | | The pod to run. Its restart condition defaults to \`none\`: a failed task is retried as a new task. |
| \`placement\` | | Where its tasks may run, as for a Service. |

\`\`\`yaml
apiVersion: legion/v1
kind: Job
metadata: { name: migrate, namespace: shop }
spec:
  completions: 1
  parallelism: 1
  backoffLimit: 3
  activeDeadline: 30m
  pod:
    containers:
      - name: migrate
        image: registry.example/shop/tools:1
        command: [/usr/local/bin/migrate, --apply]
\`\`\`

## Tasks

### How to run a Job

1. Open [Apply YAML](/apply).
2. Write or paste the Job, as in the example above.
3. Choose **Show changes** to check it, then **Apply**.
4. Open **Applications** > **Jobs** and choose the Job to follow it.

A Job runs once. To run it again, delete it and apply it again, or apply it under another name. To run it on a schedule, use a [CronJob](/docs/apps/cronjobs).

### How to follow a Job

1. Open the Job. The **Tasks** table on **Details** shows each task as it runs and ends.
2. Choose a task and its **Logs** tab to read its output. A finished task's output is kept until the task is deleted, so logs work on a completed Job.
3. Or open the Job's **Logs** tab and choose **Search** to read the lines of all its tasks together.

### How to find why a Job failed

1. Open the Job's **Events** tab to see which tasks failed and when.
2. Open a failed task and read its **Message** and **Logs**.
3. On the **YAML** tab, the Job's \`status.message\` says why it failed, for example a deadline passed or the backoff limit reached.

### How to delete a Job

1. Choose **Delete**.
2. Confirm. Its tasks are stopped and removed.

## Permissions

| What | Role needed in the Job's namespace |
|---|---|
| See the list and pages, tasks, logs, events | Any role |
| Apply, edit or delete a Job | \`edit\` or \`admin\`, or the cluster admin |

## Troubleshooting

| What you see | What it means |
|---|---|
| \`No Jobs here yet.\` | There are none in the namespaces you look at. **Write one** opens [Apply YAML](/apply). |
| State \`failed\` | More tasks failed than \`backoffLimit\` allows, or it ran past \`activeDeadline\`. See [How to find why a Job failed](#how-to-find-why-a-job-failed). |
| Tasks stay \`pending\` | No node has room or meets its placement, or the namespace's quota is reached. Read the task's **Message**. |
| \`No tasks yet.\` | The controller has not made the Job's first task yet. |
`,i=`---
title: Resource lists and pages
summary: The list and detail pages every kind of object shares, with their filter, bulk actions, tabs and actions.
pages: /k/*, /k/*/*
order: 10
related: apps/services, apps/tasks, apps/jobs, apps/cronjobs, create/apply, start/command-palette
---
Every kind of object the API knows (Service, Task, Job, CronJob, Node, Volume, Secret, Config, Route, NetworkPolicy and the others) has two generic pages in the console. The *list page* shows every object of the kind in the namespaces you look at. The *detail page* shows one object, what you can do to it, and the views its kind has. Both pages follow the cluster live: what changes in the cluster shows without a reload.

Some kinds add their own parts to these pages. Those parts are described in the topic of each kind, for example [Services](/docs/apps/services) and [Tasks](/docs/apps/tasks). This topic describes what all kinds share.

## Opening it

- In the side bar, choose a kind under **Applications** (Services, Jobs, CronJobs, Tasks) or under the other groups. The address is \`/k/<Kind>\`, for example \`/k/Service\`.
- On a list, choose an object's name to open its detail page. The address is \`/k/<Kind>/<namespace>/<name>\`. For a kind that is not in a namespace (a Node, a Namespace), the namespace part is \`_\`, for example \`/k/Node/_/n1\`.
- A label on a detail page opens the list of its kind filtered on that label.

The namespace chooser at the top of the console decides which namespaces a list shows. **All I can see** shows every namespace you have a role in. Kinds that are cluster-wide, such as Node, ignore the chooser.

## What it shows

### The list page

The heading is the kind's plural name with its icon. Under it is one toolbar. When no row is chosen, the toolbar holds the filter and a count. When rows are chosen, it holds the bulk actions instead.

| Element | What it is |
|---|---|
| Filter box | Narrows the list. The text typed is kept in the address (\`?filter=\`), so a reload or a shared link keeps it. |
| Count | \`{shown} of {total}, live\`: how many rows the filter keeps, of how many objects there are. |
| Checkbox column | Chooses rows for the bulk actions. The checkbox in the header chooses every row shown, or clears them. |
| Arrow beside the name | Opens the row in place to show what happened to the object lately (**Lately**), and for a Volume its ZFS snapshots (**Snapshots**). Only the kinds that have events have it: Task, Service, Job, CronJob, Node, Volume and Build. |
| **Name** | The object's name, a link to its detail page. |
| **Namespace** | The object's namespace. Not shown for cluster-wide kinds. |
| Kind columns | The columns of the kind, described below. |

Every column header is a button that sorts on that column. Choose it again to sort the other way. The list starts sorted by name. Numbers inside names sort as numbers, so \`web-2\` comes before \`web-10\`.

A list longer than 50 rows is shown in pages. The pager under the table has **First**, **Previous**, **Next** and **Last**, and says which rows are shown, for example \`1–50 of 120\`. A new filter or sort goes back to the first page.

An empty cell shows a dash. A state is shown in a colour: green for states such as \`running\`, \`ready\` and \`complete\`; amber for states such as \`pending\`, \`starting\` and \`paused\`; red for states such as \`failed\`, \`rejected\` and \`orphaned\`.

### Columns by kind

| Kind | Columns besides Name and Namespace |
|---|---|
| Service | **Mode**, **Replicas**, **Image**, **Ready**, **Address** |
| Task | **State**, **Ready**, **Node**, **IP**, **Restarts**, **Message** |
| Job | **State**, **Completions** |
| CronJob | **Schedule** |
| Node | **State**, **Availability**, **Role**, **Platform**, **Address**, **Host** |
| Volume | **Driver**, **Node**, **Size**, **Lost**, **Replica** |
| Route | **Host**, **Service**, **TLS** |
| NetworkPolicy | **Services**, **Ingress rules**, **Egress** |
| ImagePolicy | **Images**, **Keys**, **Mode**, **Attestations** |
| BackupTarget | **Where**, **Kind** |
| AlertReceiver | **Sends by**, **Chooses**, **Delivered**, **State**, **Why** |
| LogSink | **Destination**, **Scope**, **Sent**, **Dropped**, **State**, **Why** |
| Build | **Phase**, **Image**, **Source**, **Node**, **Pushed**, **Why** |
| RoleBinding | **User**, **Group**, **Role** |

Other kinds show only the name and namespace. A column that names a node links to that node's page.

### The detail page

The top of the page stays in place as you scroll. It holds:

- The title: the kind's plural name (a link back to the list), a coloured dot for the object's state, the name, and the namespace as a chip.
- For a Task or a Service, a tag saying how it runs: **FreeBSD Jail**, or **bhyve VM** with its vCPUs, memory and boot loader.
- Buttons that open the object in the workbench at the bottom of the console, so it stays open while you go to other pages: **Keep events open** (Task, Service, Job, CronJob, Node, Volume, Build), **Keep logs open** and **Keep a shell open** (Task), **Keep build log open** (Build).
- The actions row: **Edit YAML**, the kind's own actions, and **Delete**. See [Actions](#actions).
- The tabs of the object's views.

If the object is deleted while the page is open, a red **deleted** tag takes the place of the buttons, and the actions go.

### Tabs

Every kind has **Details** first and **YAML** last. Other tabs come with some kinds:

| Tab | Kinds | What it shows |
|---|---|---|
| **Details** | All | Notes, the kind's fields, version, UID and labels, and the kind's own parts. |
| **Rollout** | Service | Tasks against what the Service wants, the latest update, and a new image per container. See [Services](/docs/apps/services). |
| **Replication** | Service that replicates a database | Members, roles and lag, and a form to change the primary. See [Service detail parts](/docs/apps/service-details). |
| **Logs** | Service, Job | A search through the logs of all its tasks. |
| **Logs**, **Files**, **Console** | Task | The task's output, its container's files, and a terminal. See [Tasks](/docs/apps/tasks). |
| **Tasks** | Node | The node's capacity and the tasks on it. |
| **Telemetry** | Task, Service, Node | CPU and memory charts, and for a node its ZFS pool, pool I/O and network. |
| **Data**, **Protection**, **Replica** | Volume | See [Volumes](/docs/storage/volumes). |
| **Quota** | Namespace | Use against the namespace's quota. See [Quotas](/docs/config/quotas). |
| **Log** | Build | The build's output. See [Builder](/docs/create/builder). |
| **Events** | Task, Service, Job, CronJob, Node, Volume, Build | What happened to the object lately. For a CronJob: each run started (**Ran**) or skipped (**Skipped**, with why). |
| **YAML** | All | The object as stored, read only. |

The tab open is kept in the address (\`?tab=\`), so a reload or a link opens the same tab. With the keyboard, the arrow keys move between tabs, and **Home** and **End** go to the first and last.

### The Details tab

- **Notes**: Markdown notes on the object. See [Notes](#notes). Not shown for Configs and Secrets.
- A card with the kind's fields, the same as the list columns. A field with no value is left out.
- **Service** (Task only): the Service or Job that owns the task, as a link.
- **Version**: the object's version and generation, for example \`42 (generation 3)\`. The version changes with every write; the generation changes when the spec changes.
- **UID**: the object's unique ID.
- **Labels**: the object's labels. See [How to add or remove a label](#how-to-add-or-remove-a-label).
- **A note on** (a Config that is a note): the object the note is about.

### The Events tab

A table of what happened to the object, newest first, followed as it happens. For a Service or a Job, the events of its tasks are in it too.

| Column | What it is |
|---|---|
| **Time** | When it happened. Hover for the full date and time. |
| **Object** | \`this\` for the object itself, else the task or other object it happened to, as a link. |
| **What happened** | The reason, a short word. |
| **Why** | The message. |

The search box over the table narrows the rows to those holding every word typed. The manager you are connected to works the events out from what it sees change and keeps one hour of them. After that manager restarts, there are fewer.

### The YAML tab

The object as YAML, read only, the way \`legion get -o yaml\` prints it. To change it, use **Edit YAML**.

## Tasks

### How to filter a list

1. Type in the filter box over the list.
2. Use any of these terms, separated by spaces or commas. A row must match every term.

| Term | Matches |
|---|---|
| \`web\` | Objects whose \`namespace/name\` contains \`web\`. |
| \`app=web\` | Objects with the label \`app\` set to \`web\`. |
| \`app!=web\` | Objects whose label \`app\` is not \`web\`, or that have no \`app\` label. |
| \`!canary\` | Objects with no \`canary\` label. |

To show everything again, empty the box. When no row matches, choose **Clear the filter**.

### How to sort a list

1. Choose a column header. The list sorts on it, ascending.
2. Choose the same header again to sort descending.

### How to see what happened to an object without leaving the list

1. Choose the arrow at the start of the row.
2. The row opens on **Lately**, the object's recent events. For a Volume it also shows **Snapshots**.
3. Choose the arrow again to close it. Several rows can be open at once.

### How to delete several objects

1. Tick the checkbox of each row, or the checkbox in the header to choose every row shown.
2. In the toolbar, choose **Delete**.
3. The dialog asks \`Delete {n} {kinds}: {names}?\`. For Services and Nodes it first checks what the deletion would do and lists what it finds; it does not confirm while something blocks it.
4. For Volumes, Namespaces and Nodes, type the names of those chosen to go on, in any order, between spaces or commas.
5. Choose **Delete**.

The objects are deleted one after another. If some fail, one message lists each that failed and why.

### How to restart several Services

1. On the Services list, choose the rows.
2. Choose **Restart** in the toolbar. This button shows only on the Services list.
3. Confirm. Each Service gets new tasks on the same spec, replacing the old ones as an update does.

To stop choosing rows, choose **Clear**.

### How to edit an object's YAML

1. On the detail page, choose **Edit YAML**.
2. The [Apply YAML](/docs/create/apply) page opens with the object's manifest.
3. Change it, choose **Show changes** to see the diff, then **Apply**.

The change is applied only over the version you opened. If someone changed the object meanwhile, nothing is written and you are asked to reload.

### How to delete an object from its page

1. Choose **Delete**.
2. Read what the dialog says goes with the object (see the table below). For a Service or a Node, the dialog also checks what the deletion would do and lists it.
3. For a Volume, a Namespace or a Node, type its name.
4. Choose **Delete**. The console goes back to the list.

| Kind | What the dialog says goes with it |
|---|---|
| Service, Job | Its tasks are stopped and removed. |
| CronJob | It makes no more runs. |
| Node | It leaves the cluster: its tasks are placed elsewhere, and it has to join again to come back. |
| Volume | Its data is destroyed. The API refuses while a task uses it. |
| Namespace | It is deleted only if it holds nothing: otherwise it is refused, saying what it holds. **Delete with everything in it** takes that too. See [Namespaces](/docs/config/namespaces#how-to-delete-a-namespace). |

### How to add or remove a label

1. On the **Details** tab, find **Labels**.
2. Type \`key=value\` in the **key=value** box and choose **Add**.
3. To remove a label, choose the **×** beside it.

A label that is not \`key=value\` is refused with \`a label is key=value\`. Choose a label to open the list of the kind filtered on it.

### How to keep events, logs or a shell open

1. On the detail page, choose **Keep events open**, **Keep logs open**, **Keep a shell open** or **Keep build log open**.
2. A tab opens in the workbench at the bottom of the console. It stays open as you go to other pages.
3. Use **Minimize**, **Expand**, **Close tab** and **Close all** on the workbench to manage the tabs. Drag the edge of the workbench to change its height.

The thin bar under the workbench shows what runs now in the cluster, or the last thing done. Choose it to open the **Activity** tab: the long operations (drains, Volume moves, restores, replicas' first copies) with their stage, bytes sent, state and messages, and under them **Done in this console**, what you did here and how each ended.

### Notes

Notes are Markdown text kept on an object. Each note is a Config labelled \`legion.note: <Kind>/<name>\`, in the object's namespace. \`legion apply\` can write them too.

Adding or changing a note takes the \`edit\` or \`admin\` role in the object's namespace, as writing a Config there does. A cluster-wide object (a Node, a Namespace) has no namespace: its notes are kept in \`default\`, and only the cluster admin adds them, as only the cluster admin reads or changes such objects. A note on one is shown wherever it is kept, so notes written with \`legion apply\` in another namespace show too. When you may not add a note, **Add a note** is disabled, with the reason on hover.

1. On the **Details** tab, choose **Add a note** (or **Add another note**).
2. Write the note in Markdown. A preview shows under the text.
3. Choose **Save note**. The line under it says which Config keeps it.
4. To change a note, choose **Edit note** under it.

## Actions

Each kind has its own actions beside **Edit YAML** and **Delete**:

| Kind | Actions |
|---|---|
| Service | **Build a new image**, **Replicas** and **Scale**, **Roll back**, **Restart**, **Stop** or **Start**, **Pause** or **Resume**. See [Services](/docs/apps/services). |
| CronJob | **Run now**, **Suspend** or **Resume**. See [CronJobs](/docs/apps/cronjobs). |
| Node | **Activate**, **Pause**, **Drain**, **Promote** or **Demote**, **Lead**. See [Nodes](/docs/cluster/nodes). |
| Volume | A node box and **Move**. See [Volumes](/docs/storage/volumes). |
| AlertReceiver | **Send a test**. See [Alert receivers](/docs/config/alert-receivers). |

An action that worked says so in a message at the bottom of the screen. An action that failed shows its error under the buttons until the next try.

## Permissions

- To look at lists and detail pages, you need a role in the namespace (any role, \`view\` included).
- To change an object (edit, delete, label, notes, actions), you need the \`edit\` or \`admin\` role in its namespace, or to be the cluster admin.
- Cluster-wide kinds (Node, Namespace and others) can be changed only by the cluster admin.

When you may not change an object, the buttons are still shown but disabled, with the reason on hover, and the page says \`Read only: {why}.\`, for example \`your role in shop is view\`. The API decides in the end.

## Troubleshooting

| What you see | What it means |
|---|---|
| Grey bars in the shape of a table | The list is loading: the console has not heard back from the manager yet. |
| \`No {kinds} here yet.\` | There are none in the namespaces you look at. For Services, **Deploy one** opens [Deploy](/deploy); for Jobs, CronJobs, Volumes, Secrets, Configs, Routes and NetworkPolicies, **Write one** opens [Apply YAML](/apply). |
| \`None match the filter.\` | The filter hides every object. Choose **Clear the filter**. |
| A red message over the list | The manager refused the list, for example because you have no role in the namespace chosen. |
| \`deleted\` on a detail page | The object was deleted while the page was open. |
| \`Nothing has happened to it lately that this manager saw.\` | No events in the last hour, or the manager restarted since. |
| Buttons disabled with \`Read only:\` | Your role does not let you change the object. See [Permissions](#permissions). |
`,a=`---
title: Service detail parts
summary: The parts of a Service's page: its tasks, the links to its ports, its database replication, log search, terminal, files and usage charts.
pages: /k/Service/*
order: 30
related: apps/services, apps/tasks, concepts/replication, concepts/high-availability, config/quotas, observe/topology
---
A Service's page is built from parts that each show one thing live: the tasks it runs, the ways its ports are reached, its database members when it replicates one, a search through its logs, and charts of what it uses. Some of the same parts show on a task's page, where they act on one task: its logs, its files and a terminal. This topic describes each part.

## Opening it

Open a Service from **Applications** > **Services** and choose its name. The parts are on these tabs:

| Part | Where |
|---|---|
| **Tasks** | Service and Job pages, **Details** tab |
| **Open** (ports) | Service page, **Details** tab |
| Replication | Service page, **Replication** tab, for a Service that replicates a database |
| Log search | Service and Job pages, **Logs** tab |
| Usage charts | Service, Task and Node pages, **Telemetry** tab |
| Task logs, files, terminal | Task page, **Logs**, **Files** and **Console** tabs. See [Tasks](/docs/apps/tasks). |
| Quota | Namespace page, **Quota** tab |

## Tasks

The **Tasks** table on a Service's or a Job's **Details** tab lists its tasks, followed live. The tasks meant to run come first, then the ended ones the owner keeps, shown greyed; each group is sorted by name.

| Column | What it is |
|---|---|
| **Task** | The task's name, a link to its page. |
| **State** | The task's state, in colour. See [Tasks](/docs/apps/tasks#task-states). |
| **Node** | The node it runs on, a link to the node's page. |
| **IP** | The pod's address. |
| **Restarts** | How many times the agent restarted its containers under the restart policy. |

Choose a column header to sort on it. The search box over the table narrows the rows to those whose name, state, node or IP hold every word typed. Over 50 tasks, a pager shows under the table.

## Open: the links to its ports

Under the tasks, **Open** lists every way a browser can reach the Service's ports from outside the cluster, with a link for each. A link opens in a new browser tab. Ports 443 and 8443, and ports whose name holds \`https\`, \`tls\` or \`ssl\`, get \`https://\` links; others get \`http://\`.

| Shown as | Where the link goes |
|---|---|
| \`80/tcp\` **any node** | A port published with \`publish: ingress\`: the node the console was opened on, at the published port. The routing mesh answers it on every node. |
| \`80/tcp\` **nodes running it** | A port published with \`publish: host\`: each node that runs a task of the Service, at that port. |
| \`80/tcp\` **load balancer** | The Service's \`loadBalancer\` address, at the Service port. |
| *route name* **Route** | A [Route](/docs/network/routes) to the Service, at its host and path, \`https://\` when it has TLS. |

Some rows have no link, only a note: \`not published yet\` (Legion has not given the ingress port yet), \`port {port} on every node\` (a UDP port, which a browser cannot open), \`no task running\`, or \`port {port} on {nodes}\` (nodes whose address you may not see, as a user of one namespace sees no Nodes). The part is not shown when the Service publishes nothing.

## Replication

A stateful Service with \`spec.replication\` runs a database whose members replicate among themselves; Legion names the primary. The **Replication** tab shows where the database stands and lets you change the primary. The tab shows only for a Service that replicates a database, or did. See [Database replication](/docs/concepts/replication) for how it works.

### What it shows

Three cards:

| Card | What it shows |
|---|---|
| **Primary** | The member Legion names primary, and its epoch. The epoch goes up each time the primary changes. |
| **Phase** | \`forming\` (the first primary is not up yet), \`healthy\`, \`degraded\` (a replica is missing, unhealthy or behind), \`failing-over\`, or \`split\` (a member Legion calls a replica says it is primary). The message under it says why. |
| **Synchronous** | With \`synchronous\` above 0: how many replicas must confirm each commit, and which do now; \`none waited for: no replica healthy and streaming\` when none can. Else \`async\`, with the failover mode (\`automatic\` or \`manual\`). |

A banner shows a change of primary under way: its kind, how long it has run, from which member to which, and why.

The members table has one row per member, \`<service>-0\` to \`<service>-<replicas-1>\`:

| Column | What it is |
|---|---|
| **Member** | The member's name. Tags mark the **named primary** and each **synchronous** member. |
| **Role** | \`primary\`, \`replica\` or \`unknown\`, as the member last said; \`· streaming\` for a replica that streams from the primary. |
| **Healthy** | \`yes\` or \`no\`. |
| **Position** | Where the member is in the database's log, as \`term/offset\`. |
| **Lag** | For a replica: how far behind the primary it is, in bytes and seconds. |
| **Heard** | How long ago the member last reported. |
| **Task** | The member's task, a link. \`diverged\` marks a member whose data no longer follows the primary; an error it reported shows under it. |

A member Legion has not heard from shows \`not heard from\` across the row.

Under the table:

- With \`archive\` set: \`Log archived to {target}\`, with the last file shipped, when it was shipped and pruned, how many wait, and failed runs.
- \`Last change\`: the latest change of primary, from which member to which, how long ago and why.
- For a Service made by a restore to a point in time: where the restore stands (\`restoring\`, \`replaying\`, \`done\` or \`skipped\`), the backup it came from, and the files of log fetched.

### How to change the primary

You ask for a switchover or a failover. The console writes your request into the Service's \`replication.request\`, shows you the change first, and the leader acts on it once. This is what \`legion replication switchover\` and \`legion replication failover\` do.

| Kind | What it does |
|---|---|
| **Switchover (planned, loses nothing)** | Stops the primary cleanly and promotes a replica once it holds all the primary wrote. Writes fail for the few seconds this takes. |
| **Failover (the primary is lost)** | Stops the primary, or waits for it to stop, then promotes the replica chosen. |

1. Under **Change the primary**, choose a **Kind**.
2. Choose **To**: the member to promote. For a switchover you may leave **the replica furthest ahead**. A failover needs a member.
3. For a failover, tick **Force (pass over lag and synchronous checks)** only if you accept losing commits: the replica is promoted however far behind it is. Unforced, a failover is refused while the replica is further behind than \`maximumLag\`, or is not one the primary waited for.
4. Choose **Review the change**. The console asks the API what it would store and shows the diff under **What would change**, with what the change would do.
5. Choose **Ask for the switchover** (or **Ask for the failover**) to save it, or **Change it** to go back to the form.

After it is saved, the line under the form says \`Asked for; not yet taken up.\`, then \`Taken up.\` or \`Refused: {why}\` once the leader has acted. While a change is under way you cannot ask for another: \`A change is under way; ask once it is done.\`

> **Important:** A forced failover can lose commits the promoted replica lacks. Use a switchover whenever the primary is still up.

## Log search

The **Logs** tab of a Service or a Job searches the logs of all its tasks at once, as \`legion logs-search\` does.

1. Type the text to look for in **text (every line when empty)**. Leave it empty for every line.
2. Choose the time window: **last 15 min**, **last hour**, **last 6 hours** or **last day**.
3. Choose **Search**. While it runs the page says \`searching every task…\`.

The lines found are listed oldest first, 200 to a page:

| Column | What it is |
|---|---|
| **Time** | When the line was written. |
| **Task** | The task that wrote it, a link. |
| **Line** | The line. Lines written to standard error are marked in another colour. |

The box over the results (**Narrow these lines…**) narrows what was found without asking the tasks again. Notes over the table say what was not searched (\`Not searched: {reason}\`), and when more lines matched than are shown (\`More lines matched than shown: the oldest were left out.\`).

## Usage charts

The **Telemetry** tab shows what a task, a Service's tasks or a node's tasks used.

1. Choose how far back: **1 h**, **6 h**, **24 h**, **7 days** or **30 days**. The last hour comes from the leader's samples; longer ranges from what the managers keep, up to 30 days.
2. To look closer, drag or click the window on the strip under the summary, or use the arrow keys on it (Shift and the arrows make it wider or narrower). **Whole range** shows all of it again.

| Chart | What it shows |
|---|---|
| **CPU** | CPU use, in percent of one CPU, summed over the tasks. Lines mark what the tasks **requested** and their **limit**, when every task has one. |
| **Memory** | Memory use, summed over the tasks, with the same marks. |
| **ZFS pool used** | Node pages only: the node's pool space. |
| **Network throughput** | Node pages only: **received** and **sent**. |
| **Pool I/O** | Node pages only: **read** and **written**. |

The line over the charts says the range, how often a sample is taken, and over how many tasks the figures are summed. The charts follow new samples as they come. **Prometheus telemetry & PromQL** at the bottom opens the metrics each node daemon exposes on \`--metrics-listen\` (\`/metrics\`), with example PromQL queries.

## Quota

The **Quota** tab of a Namespace shows, for each resource its quota limits (\`cpu\`, \`memory\`, \`tasks\`, \`volumes\`, \`storage\`), a row with a bar of what is used of the limit, for example \`2.5 cores of 4 cores (63%)\`. The bar turns amber at 75% and red at 90%. Tasks beyond a quota wait as \`pending\`. See [Quotas](/docs/config/quotas).

## Permissions

| What | Role needed |
|---|---|
| Tasks, Open, Replication status, Log search, Telemetry, Quota | Any role in the namespace |
| Ask for a switchover or failover | \`edit\` or \`admin\` in the namespace, or the cluster admin |
| A task's files and terminal | \`edit\` or \`admin\` in the namespace, or the cluster admin |

Without the role, the change form is disabled with the reason.

## Troubleshooting

| What you see | What it means |
|---|---|
| \`No tasks yet.\` | The Service has made no task yet, or it is stopped. |
| \`The leader has not recorded this database yet.\` | The replication status has not been written yet; wait for the first member to start. |
| Phase \`split\` | A member Legion calls a replica says it is primary. Look at the members' **Role** and errors. |
| \`Refused: {why}\` | The leader refused the request, for example a replica too far behind for an unforced failover. |
| \`No line matched.\` | Nothing in the window holds the text. Try a longer window or less text. |
| \`No usage heard in the last hour: nothing ran, or the leader started since.\` | No samples yet. A new leader starts with none for the last hour. |
| \`{namespace} has no quota.\` | The cluster admin has set no quota on the namespace. |
`,o="---\ntitle: Services\nsummary: Run and manage long-running workloads: their modes, replicas, ports, updates, scaling and restarts.\npages: /k/Service, /k/Service/*\norder: 20\nrelated: apps/service-details, apps/tasks, apps/resources, create/deploy, concepts/replication, network/routes\n---\nA Service keeps a number of tasks running from one pod spec. Each task is a FreeBSD jail (or a bhyve VM) on a node. Legion replaces a task that fails or whose node goes down, rolls out a new spec task by task, and gives the Service one address its clients use.\n\nThe Services list and a Service's page are the generic [resource pages](/docs/apps/resources) with parts of their own. This topic covers what a Service is and what you can do to it. The parts of its detail page (tasks, ports, replication, logs, charts) are in [Service detail parts](/docs/apps/service-details).\n\n## Modes\n\nA Service's `spec.mode` decides how many tasks it runs and how they are named.\n\n| Mode | Tasks | Replicas |\n|---|---|---|\n| `replicated` (default) | `replicas` tasks on any nodes that fit. | Default 1. Can be set by `autoscale` between `min` and `max`. |\n| `global` | One task on every eligible node. | Takes no replica count; the API refuses one. |\n| `stateful` | Tasks with ordinals from 0, each named `<service>-<n>` to its pod and DNS. A pod volume with `claim` gives each task a Volume of its own, `<claim>-<service>-<n>`. Ordinal `n` starts only once every lower one is ready; it shrinks from the highest ordinal and updates from the highest down. | Default 1. |\n\nOnly a `stateful` Service can claim Volumes, snapshot them before an update (`update.snapshot`), or replicate a database among its members (`replication`). A `stateful` Service cannot use `update.order: start-first`, because a task's volumes are its own.\n\n## Opening it\n\n- In the side bar, choose **Applications** > **Services**. The address is `/k/Service`.\n- Choose a Service's name to open its page, `/k/Service/<namespace>/<name>`.\n- After you deploy from [Deploy](/deploy), choose **See {name} roll out**.\n\n## What it shows\n\n### The list\n\n| Column | What it is |\n|---|---|\n| **Name**, **Namespace** | The Service. |\n| **Mode** | `replicated`, `global` or `stateful`. |\n| **Replicas** | The replica count in the spec. Empty for a global Service. |\n| **Image** | The image of each container. `(Linux)` marks an image run through FreeBSD's Linux ABI. `(tag moved)` marks an image whose tag names another image now than the one the tasks run. |\n| **Ready** | Ready tasks of those wanted, for example `2/3`, in the colour of the Service's state. `stopped` for a stopped Service, `paused {n}/{of}` for a paused one. |\n| **Address** | The load balancer address and its CARP vhid when the Service has one, else its virtual IP. |\n\nA Service has no state of its own. The console works one out:\n\n| State | When |\n|---|---|\n| `stopped` | The spec says `stopped: true`. |\n| `paused` | The spec says `paused: true`. |\n| `ready` | Every task wanted is ready. |\n| `pending` | Some tasks wanted are ready. |\n| `failed` | None of the tasks wanted is ready. |\n\n### The detail page\n\nThe tabs of a Service are **Details**, **Rollout**, **Replication** (only for a Service that replicates a database, or did), **Logs**, **Telemetry**, **Events** and **YAML**.\n\nThe **Details** tab shows the list's fields, then two cards when they apply:\n\n- **Linux image**: an image runs through FreeBSD's Linux ABI. Where a native recipe does the same from FreeBSD's packages, a link opens it on [Import compose](/import).\n- **Tag moved since the rollout**: an image's tag names a new digest, not the image the tasks run. Restart the Service to run what the tag names now, or name the image by its digest to keep it as it is.\n\nUnder the fields are the Service's **Tasks** and the **Open** list of the links that reach its ports. See [Service detail parts](/docs/apps/service-details).\n\n### The Rollout tab\n\nThree cards and a table:\n\n| Element | What it is |\n|---|---|\n| **Tasks** | Ready tasks of those wanted, and how many run. |\n| **Latest update** | The state of the latest update and the generation it came from, with its message. `None yet.` before the first. |\n| **Spec** | The spec's generation, and whether the controller has taken it up (`seen by the controller`) or not (`not yet taken up`). |\n| Container table | Each container's **Container** name, its **Image**, and a **New image** box with **Roll out**. |\n\nAn update is in one of these states:\n\n| State | Meaning |\n|---|---|\n| `updating` | Tasks are being replaced with the new spec. |\n| `paused` | A new task failed and `failureAction` is `pause`: no more tasks are replaced until the spec changes again. |\n| `completed` | Every task runs the new spec. |\n| `rolling-back` | Going back to the previous spec, after a failure or by request. |\n| `rollback-paused` | A task failed while rolling back. |\n| `rolled-back` | Back on the previous spec. |\n\n## Endpoint and ports\n\nA Service with `endpoint.ports` gets an address its clients use. In `vip` mode (the default) it is one virtual IP, load-balanced by pf, from `10.201.0.0/16`. In `dnsrr` mode, DNS returns every ready task's address instead.\n\nEach port has a `publish` setting:\n\n| `publish` | Reached |\n|---|---|\n| `none` (default) | Inside the cluster only. |\n| `ingress` | On every node, through the routing mesh, at `publishedPort`. Legion picks one from 30000–32767 when it is not given. Not allowed with `dnsrr`. |\n| `host` | On the nodes that run a task, directly. |\n\nAn `endpoint.loadBalancer` gives the Service an address on the nodes' own network, held by one node at a time with CARP and moved when that node fails. To reach a Service by host name, add a [Route](/docs/network/routes).\n\n```yaml\napiVersion: legion/v1\nkind: Service\nmetadata: { name: web, namespace: shop, labels: { app: web } }\nspec:\n  mode: replicated\n  replicas: 3\n  pod:\n    containers:\n      - name: web\n        image: registry.example/shop/web:1\n        ports: [{ name: http, containerPort: 8080 }]\n  endpoint:\n    ports:\n      - { name: http, port: 80, targetPort: http, publish: ingress, publishedPort: 30080 }\n  update: { parallelism: 1, order: start-first, failureAction: rollback, monitor: 10s }\n```\n\n## Autoscaling and scale-to-zero\n\nA `replicated` Service can set `spec.autoscale` to adjust its replica count automatically between `min` and `max` using CPU, memory, and/or HTTP ingress traffic targets observed by Legion's built-in `Route` proxy:\n\n| Field | Default | Meaning |\n|---|---|---|\n| `min`, `max` | required | Replica bounds (`min: 0` enables scale-to-zero on stateless Services with an HTTP traffic target). |\n| `cpu`, `memory` | — | Target average utilisation percentage (1–100) across tasks requesting that resource. |\n| `rps` | — | Target HTTP requests per second per replica. |\n| `concurrency` | — | Target concurrent in-flight HTTP requests per replica. |\n| `p95Latency` | — | Target p95 HTTP response latency (for example `100ms` or `250ms`). |\n| `downDelay` | `5m` | Wait before shrinking after load drops. |\n| `idleTimeout` | `downDelay` | Idle window with zero HTTP traffic before scaling `1 → 0`. |\n| `wakeTimeout` | `30s` | Maximum time the ingress proxy holds a request while waking a scaled-to-zero Service (`504` on timeout). |\n| `maxWakeQueue` | `256` | Maximum held requests per ingress node while waking (`503` with `Retry-After: 1` when full). |\n\n```yaml\nspec:\n  mode: replicated\n  replicas: 1\n  autoscale:\n    min: 0\n    max: 10\n    rps: 50\n    concurrency: 20\n    p95Latency: 100ms\n    idleTimeout: 5m\n    wakeTimeout: 30s\n```\n\nWhen a Service scales to zero (`0/0 (idle)`), incoming HTTP/HTTPS requests to its `Route` are held transparently by the ingress proxy while a fast-path wake RPC signals the leader to start replicas and forward the first request as soon as a task is ready.\n\n## Placement\n\n`spec.placement` controls where tasks run:\n\n| Field | Meaning |\n|---|---|\n| `constraints` | Hard node filters such as `node.labels.disk == ssd` or `node.platform.arch == arm64`. |\n| `preferences` | Soft spread across label values (`spread: node.labels.zone`). |\n| `tolerations` | Allow scheduling on tainted nodes (`NoSchedule`, `PreferNoSchedule`, `NoExecute`). |\n| `affinity` / `antiAffinity` | Keep tasks near or away from another Service's tasks (soft, or hard with `required: true`). |\n| `maxReplicasPerNode` | Hard cap (`>= 1`) on how many tasks of this Service may run on any single node. Also checked by `legion node drain --dry-run`. |\n\n## Updates\n\nAny change to the spec is an update. The `update` part of the spec decides how tasks are replaced:\n\n| Field | Default | Meaning |\n|---|---|---|\n| `parallelism` | 1 | Tasks replaced at a time; 0 replaces all at once. |\n| `delay` | 0 | Wait between batches. |\n| `order` | `stop-first` | `stop-first` stops a task before its replacement starts; `start-first` starts the replacement first. |\n| `failureAction` | `pause` | What a failed new task does: `pause`, `continue` or `rollback`. |\n| `monitor` | 5s | How long a new task must stay running to count as updated. |\n| `snapshot` | false | Stateful only: snapshot each task's claimed Volumes before its new task runs; a rollback returns them to it. |\n| `rollOnDataChange` | false | Automatically roll tasks when any referenced Config or Secret changes (mounts, `env`, or VM cloud-init; ignores `imagePullSecrets`). |\n\n`maxUnavailable` limits how many slots may lack a ready task during an update or a drain.\n\n## Tasks\n\n### How to deploy a Service\n\nUse [Deploy](/deploy) for a Service from an image, [Import compose](/import) for a compose file, or [Apply YAML](/apply) for any spec. See [Deploy from an image](/docs/create/deploy).\n\n### How to scale a Service\n\n1. On the Service's page, type the count in **Replicas**.\n2. Choose **Scale**.\n3. If the count is above one, above the current one, and the pod mounts a Volume directly (not a stateful claim), the console asks first. Its tasks would share that Volume, which is fine for files only read and fatal for a database. Choose **Scale** to go on.\n\nThe message says `{name} scaled to {n}`, or `{name} already has {n}` if nothing changed. A global Service has no **Replicas** box: it runs a task on every node. An autoscaled one shows `Autoscaled, {min} to {max} tasks` instead, as its autoscaler sets the count; change `autoscale` to change that.\n\n### How to roll out a new image\n\n1. Open the **Rollout** tab.\n2. In the container's row, type the image in **New image**, for example `registry.example/web:2`.\n3. Choose **Roll out**.\n\nThe new spec is applied only over the version shown. If the Service changed meanwhile, the console says `The Service changed meanwhile; look at it again and roll out once more.` If the container already runs that image, it says so and changes nothing.\n\nTo build the image first, choose **Build a new image**. The [Builder](/docs/create/builder) opens for this Service and rolls the image out once it is pushed.\n\n### How to roll back an update\n\n1. Choose **Roll back**. It is disabled when there is no update to roll back.\n2. Confirm `Roll {name} back to the spec before its latest update?`.\n\n### How to restart a Service\n\n1. Choose **Restart**.\n2. Confirm. New tasks on the same spec replace the old ones, as an update replaces them.\n\nRestart also runs what a moved tag names now. To restart several Services, choose them on the list and choose **Restart** in the toolbar.\n\n### How to stop and start a Service\n\n1. Choose **Stop** and confirm `Stop {name}? Its tasks go until it is started.`\n2. The Service keeps its spec, the replica count included, but runs no tasks.\n3. Choose **Start** to run its tasks again. Start does not ask.\n\n### How to pause and resume a Service\n\n1. Choose **Pause** and confirm. Its tasks stay where they are but are frozen (a jail's processes stopped, a VM's virtual CPUs held), out of its endpoints, and their probes held.\n2. Choose **Resume** to let them go on where they were.\n\n**Pause** is disabled for a stopped Service: it has no tasks to pause. A task on a node whose agent is too old to pause it runs on.\n\n### How to delete a Service\n\n1. Choose **Delete**.\n2. The dialog checks what the deletion would do first and lists it. Its tasks are stopped and removed.\n3. Choose **Delete**.\n\nA stateful Service's claimed Volumes are kept when it goes.\n\n## Permissions\n\n| What | Role needed in the Service's namespace |\n|---|---|\n| See the list and pages, logs, events, charts | Any role |\n| Scale, roll out, roll back, restart, stop, start, pause, resume, edit, delete, build a new image | `edit` or `admin`, or the cluster admin |\n\nA user who may only look sees the buttons disabled, with the reason.\n\n## Troubleshooting\n\n| What you see | What it means |\n|---|---|\n| **Ready** `0/3` in red | No task is ready. Open **Tasks** on the Details tab and a task's **Message**, **Logs** and **Events**. |\n| **Latest update** `paused` | A new task failed. Fix the spec and apply it again, or choose **Roll back**. |\n| `not yet taken up` | The controller has not seen the latest spec yet; it usually does within a moment. |\n| **Roll back** disabled, `No update to roll back` | The Service has had no update. |\n| `{image} (tag moved)` | The tag now names another image. Choose **Restart** to run it. |\n| `The Service changed meanwhile` | Someone changed it after the page read it. Look again and roll out once more. |\n",s=`---
title: Stacks
summary: See the services a compose file became together, and stop, start or remove them as one.
pages: /stacks
order: 70
related: create/import, create/apps, create/templates, apps/services
---
A stack is the set of Services a compose file became, deployed from [Import compose](/docs/create/import), from [Apps](/docs/create/apps), or with \`legion stack deploy\`. Each object of a stack carries the label \`legion.stack: <stack>\`. The Stacks page groups the Services by that label, so you can see a whole application at once and stop, start or remove it together.

## Opening it

- In the side bar, choose **Applications** > **Stacks**. The address is \`/stacks\`.

The page shows the stacks of the namespace chosen at the top of the console, or of every namespace you can see with **All I can see**. It follows the Services live.

## What it shows

One section per stack, sorted by namespace and name:

| Element | What it is |
|---|---|
| Heading | The stack's name, its namespace, and its condition: \`running\` (no Service stopped), \`partly stopped\` or \`stopped\` (every Service stopped). |
| Summary | How many Services it has, and how many of their tasks are ready of those wanted, for example \`3 services, 4 of 5 tasks ready\`. |
| Service list | Each Service, a link to its page, with its ready count such as \`2/2\`, or \`stopped\`. |
| **Stop all** | Stops every Service of the stack. Disabled when all are stopped. |
| **Start all** | Starts every stopped Service of the stack. Disabled when none is stopped. |
| **Remove** | Removes the stack's Services, Secrets and Configs. |

The condition is green when every task wanted is ready, else amber.

## Tasks

### How to deploy a stack

1. Choose **Import a compose file** at the top of the page, or open [Import compose](/import).
2. Paste the compose file, name the stack, and choose **Deploy**. See [Import compose](/docs/create/import).

Each stack gets a namespace of its name unless you give another. Services find each other by their compose names in it.

### How to stop a stack

1. Choose **Stop all**.
2. Confirm \`Stop every service of {stack}?\`.

Each Service keeps its spec but runs no tasks, as **Stop** on a Service does. The page says \`{stack}: stopped\`.

### How to start a stack again

1. Choose **Start all**. It does not ask.
2. Each stopped Service runs its tasks again. The page says \`{stack}: started\`.

### How to remove a stack

1. Choose **Remove**.
2. The dialog asks \`Remove stack {stack}: its services, Secrets and Configs? Its Volumes and their data stay.\` It checks first what deleting each Service would do and lists what it finds.
3. Choose **Remove**.

The page says \`{stack} removed; its Volumes stay\`. To delete the Volumes too, delete them on the [Volumes](/docs/storage/volumes) page. The namespace the stack was deployed in is not deleted.

> **Note:** Remove tries every object labelled with the stack's name, even when one fails. If some could not be removed, the page names each with its error; choose **Remove** again once the cause is dealt with. **Stop all** and **Start all** do the same for the Services.

## Permissions

| What | Role needed in the stack's namespace |
|---|---|
| See the stacks | Any role |
| Stop all, Start all, Remove | \`edit\` or \`admin\`, or the cluster admin |

Without the role, the buttons are disabled with the reason on hover.

## Troubleshooting

| What you see | What it means |
|---|---|
| \`No stacks here yet.\` | No Service in the namespaces you look at has a \`legion.stack\` label. Services deployed from [Deploy](/deploy) or [Apply YAML](/apply) are not stacks unless you add the label. |
| A stack is missing | The namespace chooser at the top hides it. Choose **All I can see** or the stack's namespace. |
| \`partly stopped\` | Some of its Services were stopped one by one. Choose **Start all** to start them. |
| Ready count below what is wanted | A Service's tasks are not ready. Open the Service to see its tasks. |
`,c=`---
title: Tasks
summary: Look at the tasks Services and Jobs run: their state, node, logs and files, and a shell inside them.
pages: /k/Task, /k/Task/*
order: 60
related: apps/services, apps/jobs, apps/service-details, apps/resources, cluster/nodes
---
A task is one running copy of a Service's or a Job's pod: a FreeBSD jail (or a bhyve VM) on one node. Legion makes tasks; you do not write them. A task runs once. When it fails, ends or its node goes down, its owner makes a new task to take its place, and the old one stays listed for a while as ended.

The Tasks list and a task's page are the generic [resource pages](/docs/apps/resources). A task's page adds its logs, its files and a terminal.

## Opening it

- In the side bar, choose **Applications** > **Tasks**. The address is \`/k/Task\`.
- On a Service's or a Job's **Details** tab, choose a task in **Tasks**.
- On a Node's **Tasks** tab, choose a task.
- In log search results, choose the task that wrote a line.

## What it shows

### The list

| Column | What it is |
|---|---|
| **Name**, **Namespace** | The task. |
| **State** | The task's state, in colour; \`paused\` while its Service is paused. See [Task states](#task-states). |
| **Ready** | \`yes\` while its readiness probe passes. |
| **Node** | The node it runs on, a link to the node's page. Empty until the scheduler places it. |
| **IP** | The pod's address. |
| **Restarts** | How many times the agent restarted its containers under the restart policy. |
| **Message** | Why the task is in this state, for people. |

To see one Service's tasks, filter on its name, or open the Service. To see the tasks on one node, open the node's **Tasks** tab.

### Task states

| State | Meaning |
|---|---|
| \`pending\` | Waiting to be placed, for example for room on a node or for the namespace's quota. |
| \`assigned\` | Placed on a node. |
| \`accepted\` | The node's agent has taken it. |
| \`preparing\` | The agent is fetching images and making the jail's file system. |
| \`starting\` | Its containers are starting. |
| \`running\` | Its containers run. |
| \`complete\` | It ended and succeeded (a Job's task). |
| \`failed\` | It ended with an error. |
| \`rejected\` | The node could not run it, for example as its images offer nothing for the node's platform. |
| \`shutdown\` | Stopped on purpose, as by an update or a scale-down. |
| \`orphaned\` | Its node went down; its owner replaces it. |

The last five are final: the task will not run again.

### The detail page

A task's page has the tabs **Details**, **Telemetry**, **Logs**, **Files**, **Console**, **Events** and **YAML**. The tag at the top says **FreeBSD Jail**, or **bhyve VM** with its vCPUs, memory and boot loader.

The **Details** tab shows the list's fields, then **Service**, a link to the Service or Job that owns the task, then version, UID and labels.

The task's slot is in its spec (\`spec.slot\`), shown on the **YAML** tab: a replicated Service's replica number, from 1, or a stateful one's ordinal, from 0. A stateful task is named \`<service>-<ordinal>\`.

### The Logs tab

The task's output, as \`legion logs\` prints it: the last lines, then following it while the container runs. Lines written to standard error are shown in another colour.

| Control | What it does |
|---|---|
| **Container** | Which container's output to show. Only shown when the pod has more than one. |
| **Last** … **lines** | How many lines to start from: 100, 500 or 5000. |
| **Follow** | Keep reading new output as it comes. |
| Status | \`reading…\`, \`following\`, \`ended\`, or an error. |

The view stays at the end while you are there. Scroll up to read, and it stops moving; scroll back to the end and it follows again. The page keeps about the last 2 MB of output. A finished task's output is kept until the task is deleted.

### The Files tab

The files in the task's container, as \`legion files\` and \`legion cp\` reach them. The task's Volumes are there at their mount paths. Links are shown with their target, never followed.

| Element | What it is |
|---|---|
| **Container** | Which container to browse, when the pod has more than one. |
| Path | Where you are, as parts you can choose to go back up. \`/\` goes to the root. |
| **Refresh** | Reads the directory again. |
| Search box | Narrows the directory's entries by name. |
| **Name** | A directory (choose it to open it), a file (choose it to download it), or a link with its target. \`..\` goes up. |
| **Size**, **Mode**, **Modified** | The entry's size, permissions and time of change. |
| **Upload into {path}** | A file input and drop zone, and **Upload**. |

Directories stay above files whichever way the table is sorted.

### The Console tab

A terminal running a command in the task's container, as \`legion exec -it\` runs it.

| Control | What it does |
|---|---|
| **Container** | Which container to run in, when the pod has more than one. |
| **Command** | The command and its arguments, split on spaces. Default \`/bin/sh\`. |
| **Open** / **Start again** | Starts the command in the terminal. |
| **Close** | Ends the session. |

When the command exits, the terminal says \`the command exited with {exit}\`.

## Tasks

### How to follow a task's logs

1. Open the task and choose the **Logs** tab.
2. Choose **Last** to set how many lines to start from.
3. Leave **Follow** ticked to keep reading.

To keep the logs open while you go to other pages, choose **Keep logs open** at the top. They open in the workbench at the bottom of the console. To search the logs of all of a Service's tasks, use the Service's **Logs** tab. See [Log search](/docs/apps/service-details#log-search).

### How to open a shell in a task

1. Open a running task and choose the **Console** tab.
2. Change **Command** if you want something other than \`/bin/sh\`.
3. Choose **Open**. Type in the terminal.
4. Press **Shift+Esc** to leave the terminal and move the focus back to the page. **Esc** alone still reaches the command.
5. Choose **Close** to end it.

To keep a shell open while you go to other pages, choose **Keep a shell open** at the top. It is shown only while the task runs.

### How to download a file from a task

1. Open a running task and choose the **Files** tab.
2. Choose directories to go to the file.
3. Choose the file's name. The browser downloads it.

### How to upload a file into a task

1. On the **Files** tab, go to the directory to write into.
2. Choose a file in **Upload into {path}**, or drop it on the field.
3. Choose **Upload**.
4. If a file of that name is there, confirm \`Replace {path}?\`.

The page says \`{path} written ({size})\` and reads the directory again.

### How to see what a task uses

Open the **Telemetry** tab. See [Usage charts](/docs/apps/service-details#usage-charts).

### How to see a node's tasks

1. Open the node, from **Cluster** > **Nodes** or a task's **Node** link.
2. Choose the **Tasks** tab.

It shows three cards, **Allocatable** (the node's CPU and memory for tasks), **In use now** (CPU and memory of the tasks you can see) and **Tasks** (how many, and how many run), and a table of the node's tasks with **Task**, **Namespace**, **State**, **IP**, **CPU** and **Memory**. Use is reported with the nodes' heartbeats and followed as it comes.

## Permissions

| What | Role needed in the task's namespace |
|---|---|
| See the list and pages, logs, telemetry, events | Any role |
| Files: browse, download, upload | \`edit\` or \`admin\`, or the cluster admin |
| Console: open a shell | \`edit\` or \`admin\`, or the cluster admin |
| Delete a task | \`edit\` or \`admin\`, or the cluster admin |

Reading a task's files, even browsing or downloading them, takes the same role as a shell in it: the files hold the Secrets mounted in the task (under \`/run/secrets\`), and reading a Secret takes \`edit\`. Without it, the Files tab says why and points to the **Logs** tab, which any role reads, and the Console's **Open** is disabled.

## Troubleshooting

| What you see | What it means |
|---|---|
| State \`pending\` for long | The task has nowhere to run: no node with room, a placement constraint no node meets, or the namespace's quota reached. Read **Message**. |
| State \`rejected\` | The node could not run it. Read **Message**; an image with nothing for the node's platform keeps the Service's tasks off nodes of that platform. |
| **Restarts** going up | A container keeps exiting. Read **Logs**. |
| \`No output.\` | The container has written nothing yet, or the container chosen is not the one that writes. |
| \`A task's files are reached while it runs.\` | Files can be browsed only in a running task. |
| **Open** disabled, \`The task is not running\` | A shell can be opened only in a running task. |
| \`the command exited with 127\` | The command was not found in the container. Try \`/bin/sh\` or a full path. |
| A task deleted by hand comes back | Its owner made a new one. Scale or stop the Service instead. |
`,l=`---
title: Audit
summary: See who did what to which object, and whether it went through, filtered as legion audit filters it.
pages: /audit
order: 30
related: cluster/operations, config/access
---
The Audit page lists what callers did through the API: who acted, what they did, to which object, and whether it was allowed. Every manager records the requests it served, and the leader keeps them, so the log is the same whichever manager you ask.

## Opening it

- In the side bar, open **Cluster** and choose **Audit**.
- Or press Ctrl+K and type \`Audit\`.

The page is \`/audit\`. It loads the last hour once as it opens; after that it loads only when you select **Show**.

## What it shows

### Filters

| Field | What it narrows to |
|---|---|
| **who** | One caller, by the name in their certificate (or \`oidc:\` name). |
| **action** | One action: \`apply\`, \`delete\`, \`exec\`, \`logs\`, \`port-forward\`, \`init\`, \`join\`, \`join-token\`, \`issue-user\`, \`volume-backup\`, \`volume-restore\`, \`autolock\`. |
| **namespace** | Objects in one namespace. |
| **kind** | Objects of one kind, such as \`Service\`. |
| **any result** | \`ok\`, \`denied\` or \`error\`. |
| **Since** | \`last hour\`, \`last day\`, \`last week\` or \`all kept\`. |

At most 200 entries are fetched.

### The table

| Column | What it is |
|---|---|
| **When** | The time of the request, in your browser's time. |
| **Who** | The caller's name, or their kind (a manager, the admin) when it has none. |
| **Action** | What was asked. |
| **Object** | The kind, namespace and name of what it was done to, linked to its page. For an action on a whole kind, the kind's plural follows. |
| **Result** | \`ok\` (green), \`denied\` or \`error\` (red). |
| **Why** | The message: why it was refused or failed. |

The newest come first. Any column sorts, and the search box looks through the entries fetched.

## Tasks

### How to see who changed an object

1. Type its **kind** and **namespace**, and choose a **Since** far enough back.
2. Select **Show**.
3. Search for the object's name in the search box above the table.

### How to find refused requests

Choose \`denied\` under **any result** and select **Show**. **Why** says what role the caller had and what the action needed.

### How to read the audit from the command line

\`\`\`sh
legion audit --since 24h --actor alice
legion audit --namespace shop --kind Service --denied
\`\`\`

## How long entries are kept

The leader keeps entries for 30 days and at most 100 000 of them, by default. The daemon's \`--audit-retention-days\` and \`--audit-max-events\` change that.

## Permissions

Only the cluster admin may read the audit log.

## Troubleshooting

- **\`More matched than 200: the newest are left out. Narrow the filter or the time.\`** More entries matched than are fetched. Choose a shorter **Since** or add a filter.
- **\`Nothing matches.\`** No entry matches the filters in the time chosen, or the search hides them.
- **A refusal for a user who is not the cluster admin.** Only the cluster admin may read the audit log.
`,u=`---
title: Clusters
summary: Move between the consoles of several clusters and see who you are signed in as on each.
pages: /clusters
order: 50
related: cluster/settings, config/access, start/signing-in
---
Each Legion cluster serves its own console. Several clusters are "one console" by knowing each other: each lists the others in its [console settings](/docs/cluster/settings), and the side bar moves you between them. A console never holds another cluster's sessions or acts there for you.

- **Signed into separately.** Each console has its own session, by its own sign-in: a code from that cluster's CLI, or its own single sign-on.
- **Rights are each cluster's.** What you may do on a cluster comes from its own RoleBindings. Nothing is carried across.

## Opening it

- In the side bar, open **Clusters** and choose **All clusters**. The section is shown once the settings list other clusters.
- The page is \`/clusters\`.

The **Clusters** section also lists each other cluster by name. Selecting one opens the same page on that cluster: from the list of Services here to the list of Services there.

## What it shows

| Column | What it is |
|---|---|
| **Cluster** | The cluster's name, linked to its console. This one says \`(here)\`. |
| **Signed in as** | Your name on that cluster. |
| **Access** | What you may do there: \`admin everywhere\`, \`reads everywhere\`, \`no namespaces\`, or each namespace and your role in it, as \`shop: edit, web: view\`. |

For another cluster, the row may instead say:

| Shown | Meaning |
|---|---|
| \`Asking…\` | The console is asking that cluster who you are. |
| **Sign in** | You are not signed in there. Select it to sign in. |
| \`Cannot tell: WHY.\` with **Open it** | The cluster could not be asked: it is down, does not list this console back, or the browser kept the session from it. |

## Tasks

### How to set up several clusters

1. On each cluster's [Console settings](/settings), give it a **Cluster name**.
2. In **Other clusters**, list the other consoles, one a line, as \`Name | https://console-address\`.
3. Do the same on every cluster, so each lists the others back.

### How to sign in to another cluster

Select **Sign in** on its row, and sign in as that cluster asks. With single sign-on, the identity provider usually remembers you, so it is one click.

## Requirements

- **Listed back.** A console tells another who you are only if its own settings list that console.
- **One site.** The session cookie is \`SameSite=Strict\`. The Clusters page sees a session only where the consoles are on one site, such as \`a.console.example.org\` and \`b.console.example.org\`. Elsewhere, it shows **Sign in**.
- **Their own host names.** Browsers send cookies by host, not by port. Two clusters' consoles on one host would receive each other's cookies: give each its own host name.

## Permissions

Anyone signed in can open the page. What it shows for each cluster is what that cluster's bindings give you.

## Troubleshooting

- **No Clusters section in the side bar.** The console settings list no other cluster.
- **\`Cannot tell: ...\` for a cluster that is up.** That cluster's settings may not list this console back, or the two consoles are not on one site.
- **Always Sign in, though you signed in there.** The consoles are on different sites, so the browser does not send that session to this page. Use the link to open the cluster.
`,d=`---
title: Nodes
summary: See every machine in the cluster, its state, host and pools, and pause, drain, promote, demote, label, taint or remove it.
pages: /k/Node, /k/Node/*
order: 10
related: cluster/operations, concepts/high-availability, concepts/partitions, concepts/preferred-placement, observe/diagnostics
---
A node is one FreeBSD machine in the cluster. Its agent runs tasks in jails or bhyve VMs, and reports its host, its ZFS pools and what its tasks use. A node is a **manager**, which also keeps the cluster's state with Raft, or a **worker**, which only runs tasks.

Nodes are cluster-scoped. Only the cluster admin sees and changes them.

## Opening it

- In the side bar, open **Cluster** and choose **Nodes**.
- Or select the **Nodes** tile on the [Overview](/), or press Ctrl+K and type \`Nodes\`.
- To open one, select its name, or a node's name in any list (a task's **Node** column, a Volume's). Its page is \`/k/Node/_/<name>\`.

> **Tip:** The side bar's **Nodes** switch shows the cluster as a tree, by node, with what runs on each.

## What it shows

### The list

| Column | What it is |
|---|---|
| **Name** | The node's name. |
| **State** | \`ready\`, \`suspect\`, \`down\` or \`unknown\`, from its heartbeats. See [Node states](#node-states). |
| **Availability** | \`active\`, \`pause\` or \`drain\`: whether it takes tasks. See [Availability](#availability). |
| **Role** | \`manager\` or \`worker\`. |
| **Platform** | Its operating system and architecture, for example \`freebsd/amd64\`. |
| **Address** | Where managers and other nodes reach its agent. |
| **Host** | \`lacks ID, ...\` when a host check keeps new tasks off it; empty otherwise. |

The list is live. The arrow before a name opens the row on **Lately**, the node's latest events.

### Node states

Agents send a heartbeat every 2 s. The leader judges them:

| State | When | What it means |
|---|---|---|
| \`ready\` | Heard from. | It takes tasks, as its availability allows. |
| \`suspect\` | Silent for 10 s. | Its tasks leave the services' endpoints, so no new connections reach them. It gets no new tasks. Nothing is replaced yet. |
| \`down\` | Silent for 40 s. | Its tasks are orphaned and replaced on other nodes. |
| \`unknown\` | Not reported yet. | |

A node heard from again is \`ready\` again. A new leader marks nothing \`down\` until it has led for 40 s. See [When a cluster splits](/docs/concepts/partitions).

### Availability

| Availability | What it means |
|---|---|
| \`active\` | Takes new tasks. The default. |
| \`pause\` | Keeps its tasks but takes no new ones. |
| \`drain\` | Its tasks move to other nodes, and its Volumes' data with them. |

### Roles

- **manager**: keeps a copy of the cluster's state and votes in Raft. One manager leads. Managers also run tasks, unless started with \`--no-agent\`.
- **worker**: runs tasks only.

A witness is a manager that votes but runs no agent, so it has no Node and is not listed. See [High availability](/docs/concepts/high-availability#witnesses).

### A node's page

The top of the page shows the node's state as a coloured dot, and **Keep events open**, which docks the node's events in the bottom bar while you move about.

| View | What it shows |
|---|---|
| **Details** | Its facts, labels, taints, host checks, host and pools. |
| **Tasks** | Its capacity, what its tasks use now, and each task on it. |
| **Telemetry** | Charts of CPU and memory for the tasks on it. |
| **Events** | What happened to it: state changes, drains, errors. |
| **YAML** | The whole Node object. |

**Details** holds:

- The list's columns, then **Version**, **UID** and **Labels**.
- **Taints**: each taint as \`key=value:Effect\`, with **×** to remove it and a form to add one.
- **Host**: \`has what Legion needs\`, or each \`legion doctor\` check found lacking, as \`ID required\` or \`ID advised\`, its state (\`unmet\`, \`unsupported\`, \`unknown\`), what was found and \`fix: ...\`. When a required check is lacking, it says \`Takes no new tasks until this is put right; what runs here stays.\` **Also required here** lists advised checks this node treats as required.
- Tiles: **Host** (FreeBSD release, when it booted, load), **Storage health** (pools online, errors), **Capacity** (pool space used) and **Pool verification** (last scrub).
- **Host**: **FreeBSD** (release and kernel), **Boot** (\`UEFI\` or \`BIOS\`), **Load** (over 1, 5 and 15 minutes) and **Up since**.
- **Pools**: a row per ZFS pool with **Pool**, **Health** (\`ONLINE\`, \`DEGRADED\`, \`FAULTED\`...), **Used** (a meter and the space free), **Errors** (read, write and checksum, and how many were taken as seen) and **Last scrub**.
- Notes written on the node, kept as Configs in \`default\` (see [Notes](/docs/apps/resources#notes)). As the node is the cluster admin's, only the cluster admin adds or changes them here.

**Tasks** holds three cards, **Allocatable** (CPU and memory tasks may request), **In use now** (CPU and memory of the tasks you can see) and **Tasks** (how many, how many running), then a table with **Task**, **Namespace**, **State**, **IP**, **CPU** and **Memory**. It is live; CPU and memory come with the heartbeats.

## Tasks

### How to pause a node

On the node's page, select **Pause**. It keeps its tasks and takes no new ones. Select **Activate** to let it take tasks again. Neither asks first.

### How to drain a node

1. On the node's page, select **Drain**.
2. The confirmation says \`Drain NAME? Its tasks move to other nodes.\` and shows what the leader works out the drain would do: the Volumes that move, from where to where, and how much data; what blocks it; what to know first.
3. If something blocks it, the **Drain** button stays disabled: deal with what blocks it first. Otherwise select **Drain**.

The drain's progress shows in the bottom bar's activity. A replicated database's primary on the node is handed to a replica first. Select **Activate** to take the node back.

### How to hand leadership to a manager

On a manager's page that is not the leader, select **Lead** and confirm. The leader goes quiet while its lease runs out, then the manager you chose is elected. Nothing is placed or changed meanwhile; no node goes down and running tasks carry on. The toast says how long nothing was written.


To have a manager take leadership back by itself after a restart, label it \`legion.lead=true\`. See [Preferred leader and primary](/docs/concepts/preferred-placement).

### How to promote a worker to a manager

Select **Promote** on the worker's page and confirm. Its daemon takes the role up and starts again. The Overview's **Managers** tile then lists it, tagged \`learner\` until it votes.

### How to demote a manager to a worker

1. Select **Demote** on the manager's page.
2. The confirmation shows what it leaves the managers with: an election if it leads, fewer than three voters, only one manager left that may lead.
3. Demoting the last manager that may lead is refused. To move leadership, use **Lead** rather than demoting the leader.

### How to label a node

On **Details**, type \`key=value\` under **Labels** and select **Add**. Select **×** to remove one. Labels Legion reads:

| Label | Effect |
|---|---|
| \`legion.lead=true\` | The cluster prefers this manager as its leader. |
| \`legion.ingress=true\` | The node serves HTTPS routes. Once any node has it, only nodes with it may read routes' certificates. |

Services choose nodes by their labels in their placement constraints.

### How to taint a node

1. Under **Taints**, give a **key**, an optional **value**, and an **Effect** (see the table below).
2. Select **Add** and confirm. For \`NoExecute\`, the confirmation says \`Tasks without a toleration for it move away.\`

| Effect | What it does |
|---|---|
| \`NoSchedule\` | No new tasks, unless their Service tolerates the taint. |
| \`PreferNoSchedule\` | The node is a last choice. |
| \`NoExecute\` | Also moves running tasks away that do not tolerate it. |

To remove a taint, select **×** beside it and confirm.

### How to take pool errors as seen

When a pool's error counts rise, the \`pool-errors\` alert is raised. Once you have dealt with the cause, select **Take errors as seen** and confirm. Only more errors raise the alert again.

### How to scrub pools now or on a schedule

Select **Scrub now** on a pool row (or **Scrub all now** below the table) to start an immediate ZFS scrub on healthy idle pools.

To scrub on a recurring schedule, type a number of days in **Scrub every** and select **Set**. The node's agent scrubs its pools that often. Empty it and select **Set** for no scheduled scrubs. A pool unscrubbed longer than its schedule (35 days when none is set) raises \`scrub-overdue\`.

### How to remove a node

1. Drain it first, so its tasks and Volumes leave while it can still hand them over.
2. On its page, select **Delete**. The confirmation says \`It leaves the cluster: its tasks are placed elsewhere, and it has to join again to come back.\` and shows the leader's check of the removal.
3. Type the node's name and select **Delete**.

> **Important:** Removing a node is your word that it has stopped. Legion cannot stop a node it cannot reach. Before removing a node that is down but not drained, make sure it is off. See [When a cluster splits](/docs/concepts/partitions#removing-a-node).

## Permissions

Only the cluster admin may list, read, change or remove Nodes. A user sees the nodes their tasks run on by name only, and is refused the Nodes page (\`user NAME may not read Nodes: they are cluster-scoped\`).

## Troubleshooting

- **A node is \`suspect\` or \`down\`.** Its agent is not heard from. Check the machine, its network and its daemon (\`service legion status\`). See [Diagnostics](/docs/observe/diagnostics).
- **The Host column says \`lacks ID\`.** A required host check is lacking, and the node takes no new tasks. Open its page: **Host** says what is lacking and how to fix it.
- **\`Its agent has not said yet: it reads the host every 10 s.\`** The node has not reported its host. Its agent may be from an older build.
- **\`No pools reported: the host has none, or its agent has not read them yet.\`**
- **\`The node changed meanwhile (its heartbeat, perhaps); try again.\`** A taint was written over a version that changed. Try again.
- **The drain's button stays disabled.** The check found something that blocks it, such as work no other node would take, or a Volume that cannot move. Deal with it, or drain from the CLI with \`--force\`.
- **No Lead button on a manager.** It is already the leader, or the console does not know the leader yet.
`,f=`---
title: Operations
summary: Run the cluster as its admin: the certificate authority and its rotation, join tokens, autolock, backups of the control state, and users' credentials.
pages: /cluster
order: 20
related: cluster/nodes, concepts/high-availability, config/access, cluster/audit
---
The Operations page holds what the cluster admin runs the cluster with, as the CLI does it: the certificate authority (CA) and its rotation, the join tokens, autolock, a backup of the control state, and credentials for users.

The managers themselves (who leads, who votes, the witness) are shown on the [Overview](/) and handled on each manager's [Node](/docs/cluster/nodes) page. See [Managers and leadership](#managers-and-leadership) below.

## Opening it

- In the side bar, open **Cluster** and choose **Operations**.
- Or select **Operations** on the Overview's **Managers** tile, or press Ctrl+K and type \`Operations\`.

The page is \`/cluster\`. For anyone but the cluster admin it says \`Only an admin runs the cluster.\`

## What it shows

### Certificate authority

**Issuing:** gives the first 12 digits of the digest of the CA that signs certificates now. During a rotation it also says \`rotating from DIGEST since TIME: N of M moved\`.

A table lists every holder of a certificate:

| Column | What it is |
|---|---|
| **Holder** | The manager or node. |
| **Kind** | What kind of holder it is. |
| **Its CA** | The digest of the CA its certificate is from: green when it is the issuing one, amber while it still has the old one. |

The table can be searched and sorted, and is followed live during a rotation.

### Join tokens

One row each for \`worker\` and \`manager\`. The token is hidden (\`••••••••\`) until you select **Show**.

### Autolock

With autolock on, a manager that restarts starts only once it is given the key with \`legion unlock\`. After **Show**, the page says \`On; key:\` with the key, or \`Off.\`

### Backup

**Download a backup** saves the control state: every object, the Secrets, and the cluster's keys and join tokens, as \`legion restore\` takes it.

**Restoring the cluster from a backup** opens the steps for a restore, which is done on a manager's host, not here.

### Users

A form to create a user's credentials: **name**, a role (\`no role yet\`, \`view\`, \`edit\` or \`admin\`), **in namespace**, and **days** valid.

## Tasks

### How to rotate the CA

1. Under **Certificate authority**, select **Rotate the CA**.
2. Confirm. The confirmation says: \`Every node moves to a new CA by itself, the old one trusted until all have. Then users' certificates and copies of admin.pem from before are refused: issue them again.\`
3. Watch **Its CA** turn green for each holder. The button stays disabled until the rotation is done.

When every holder has moved, issue users' certificates again, and copy the new \`admin.pem\` where you use it.

### How to get or rotate a join token

- To see a token, select **Show** on its row.
- To make a new one, select **Rotate** and confirm. The one before stops working.

A node joins with the token:

\`\`\`sh
legion join LGN-1-... --manager n1.example.org:7470            # a worker or manager
legion join --witness --manager n1.example.org:7470 LGN-1-...  # a witness
\`\`\`

### How to turn autolock on or off

- **Show**: says whether autolock is on, and the key if it is.
- **Turn on**: asks first, then shows the key. Keep it safe: a manager restarted from then on starts only after \`legion unlock\` with it.
- **New key**: asks first; the key before stops working.
- **Turn off**: asks first; managers then start without the key.

### How to back up the control state

Select **Download a backup**. Keep the file as safe as the CA's key: it holds the Secrets and join tokens.

A backup does not hold each manager's keys (keep each manager's \`pki\` directory) nor any Volume's data (back those up from each Volume's page).

### How to restore the cluster from a backup

A restore replaces a stopped manager's store, so it is done on that manager's host:

1. Stop its daemon: \`service legion stop\`
2. Restore the backup into its data directory: \`legion restore legion-backup-….json --data-dir /var/db/legion\` (add \`--unlock-key-file\` with autolock on; the old store is kept beside the new one).
3. Start its daemon: \`service legion start\`. It is now the cluster's only manager.
4. Have the other managers join it again, each from an empty data directory, with a manager join token from it.

### How to create credentials for a user

1. Under **Users**, type the user's **name** (a DNS label, such as \`alice\`).
2. To give them a role now, choose it and type the namespace. A role and a namespace go together. Choose \`no role yet\` to make a RoleBinding later.
3. Optionally, type how many **days** the certificate is valid. Empty, it is 90 days.
4. Select **Create credentials**.

The browser saves \`NAME.pem\`, and the page says how long it is valid and which RoleBinding was made. Hand the file to the user for \`--identity\`. It is not shown again, and nothing keeps it.

## Managers and leadership

The console shows the managers in three places:

- **The top bar** shows \`quorum\` while there is a leader, \`no leader\` while there is none. Its tooltip says how many managers vote, the Raft term and the store version.
- **The Overview's Managers tile** says \`Leader elected\` or \`No leader\`, and lists each manager by address, tagged \`leader\`, \`learner\` (not voting yet) or \`witness\`.
- **Each manager's Node page** has **Lead**, to hand leadership to it, and **Demote**. A worker's has **Promote**.

What is done where:

| To | Do |
|---|---|
| Hand leadership to another manager | **Lead** on its Node page, or \`legion node lead NAME\`. |
| Make a worker a manager | **Promote** on its Node page. |
| Make a manager a worker | **Demote** on its Node page, checked first. |
| Prefer a manager as leader | Label its Node \`legion.lead=true\`. |
| Add a manager or a witness | \`legion join\` on the new machine, with a manager token from this page. |
| Remove a manager | Drain it, then **Delete** on its Node page. |
| Remove a witness | **Remove** beside it on the Overview's **Managers** card, or \`legion delete node NAME\` from the CLI: a witness has no Node page. |
| Find single points of failure | The [Availability](/availability) page, or \`legion ha\`. |

### Upgrading

The console has no upgrade function. Upgrade one machine at a time: the managers first, then the workers. Before upgrading or rebooting the leader's machine, hand leadership to another manager with **Lead**, so nothing waits on an election. Label the manager meant to lead \`legion.lead=true\`, and it leads again once it is back and has caught up.

## Permissions

Everything on this page is the cluster admin's alone. For anyone else its buttons are disabled, with the reason in their tooltip, and the API refuses the requests (\`only the cluster admin may\`).

## Troubleshooting

- **\`Only an admin runs the cluster.\`** You are not signed in as the cluster admin.
- **Rotate the CA stays disabled.** A rotation is under way. Wait for every holder to move.
- **A holder stays amber.** That node has not taken its new certificate. It may be down: check it on the Nodes page.
- **\`a role and a namespace go together\`.** Give both, or neither.
- **\`user name: ...\`.** The name is not a DNS label: use lowercase letters, digits and \`-\`.
`,p=`---
title: Plugins
summary: Add pages of your own to the console, as a Config holding one HTML page, which reads its namespace as the user and changes nothing.
pages: /plugins/*/*
order: 60
related: config/configs, config/access, create/apply
---
A plugin is a page for something Legion does not know about, shown inside the console: a team's runbook, a view of their Services laid out their way. It is a [Config](/docs/config/configs) holding one self-contained HTML page, labelled \`legion.console-plugin: page\`. The Config's name is the page's name in the menu.

A plugin is fenced in:

- It runs in a sandbox of its own origin: no cookie, no session, none of the console's storage.
- Its scripts reach no address (\`connect-src 'none'\`). Only the console may frame it.
- It asks the console for what it reads, in messages. The console answers as the user, for the plugin's own namespace alone, and reads only: no writes, no cluster-wide kinds.

So a plugin learns nothing its author could not read already, and acts for no one.

## Opening it

- In the side bar, open **Plugins** and choose the plugin. The section lists the plugins in the namespaces you may read; with **All I can see**, each is followed by its namespace in brackets. With a namespace chosen, only that namespace's are listed.
- The page is \`/plugins/<namespace>/<name>\`.

## What it shows

The title is the plugin's name, \`plugin in NAMESPACE\`. Under it the console says: \`A page added in NAMESPACE. It reads that namespace as you, and nothing else; it cannot change anything.\` The plugin's page fills a frame below.

## Tasks

### How to add a plugin

1. Write one HTML page, with its scripts and styles inline. Images and fonts may be \`data:\` URIs. The whole page may be at most 500 KiB, a Config's limit.
2. Put it in a Config labelled \`legion.console-plugin: page\`, in the namespace it is for:

\`\`\`yaml
apiVersion: legion/v1
kind: Config
metadata:
  name: services-at-a-glance
  namespace: shop
  labels:
    legion.console-plugin: page
spec:
  text: |
    <!doctype html>
    <html lang="en">
    <meta charset="utf-8">
    <title>Services at a glance</title>
    <ul id="list"></ul>
    <script>
      addEventListener('message', (e) => {
        const m = e.data;
        if (m?.legion !== 1) return;
        if (m.op === 'hello') parent.postMessage({ legion: 1, id: 1, op: 'list', kind: 'Service' }, '*');
        if (m.id === 1 && m.ok) {
          for (const s of m.result) {
            const li = document.createElement('li');
            li.textContent = s.metadata.name;
            document.getElementById('list').append(li);
          }
        }
      });
    <\/script>
\`\`\`

3. Apply it with [Apply YAML](/apply) or \`legion apply -f\`. It appears in the side bar of anyone who may read the namespace.

Legion's repository has a fuller example in \`examples/console-plugin/plugin.yaml\`: the namespace's Services and their ready tasks, refreshed every 10 seconds.

### How a plugin talks to the console

When the frame has loaded, the console sends:

\`\`\`
{legion: 1, op: "hello", namespace, language}
\`\`\`

The plugin asks with \`postMessage\` to its parent:

| Request | Answer's \`result\` |
|---|---|
| \`{legion: 1, id, op: "list", kind}\` | The objects of that kind in the plugin's namespace. |
| \`{legion: 1, id, op: "get", kind, name}\` | One object. |
| \`{legion: 1, id, op: "me"}\` | \`{name, role}\`: the user, and their role in the namespace. |

Each answer is \`{legion: 1, id, ok: true, result}\`, or \`{legion: 1, id, ok: false, error}\`. \`kind\` must be a namespaced kind, such as \`Service\`, \`Task\`, \`Volume\` or \`Config\`.

### How to change or remove a plugin

It is a Config: open it under **Configs**, select **Edit YAML** to change the page, or **Delete** to remove it.

## Permissions

| To | Takes |
|---|---|
| See and open a plugin | \`view\` in its namespace |
| Add, change or remove one | \`edit\` in its namespace (writing Configs) |

What the plugin reads is what the user opening it may read: a \`view\` user's plugin cannot read Secrets.

## Troubleshooting

- **The frame stays empty or says it is waiting.** The page may wait for \`hello\` before it does anything: check it listens for \`message\` events with \`legion: 1\`.
- **\`no such kind\`.** The request named a kind Legion does not have.
- **\`a plugin reads its own namespace only\`.** The request named a cluster-wide kind, such as \`Node\`.
- **\`which object?\`.** A \`get\` had no \`name\`.
- **\`no such request\`.** The \`op\` was not \`list\`, \`get\` or \`me\`.
- **\`no such plugin\`.** The Config is missing, does not carry the label \`legion.console-plugin: page\`, or its value is not readable.
- **A script tries to fetch something and fails.** Plugins reach no address. Ask the console for objects instead, or put what the page needs in the page itself.
`,m=`---
title: Console settings
summary: Set this cluster's console for everyone using it: its name, a banner, side-bar links, other clusters, the default namespace and the session length.
pages: /settings
order: 40
related: cluster/clusters, cluster/plugins, start/signing-in
---
Console settings apply to everyone using this cluster's console. They are the same settings \`legion console configure\` sets, and are kept in the cluster, so every manager's console shows them.

Settings that are your own, not everyone's (the colour theme, the density, pinned pages, the language), are kept in your browser and set where they are shown: the top bar and the side bar.

## Opening it

- In the side bar, open **Cluster** and choose **Console settings**.
- Or press Ctrl+K and type \`Console settings\`.

The page is \`/settings\`. The form is shown once the settings are read, so nothing typed before then is overwritten.

## What it shows

| Field | What it sets |
|---|---|
| **Cluster name** | This cluster's name, at the top of the side bar and in every page's title, for example \`Services · prod-east · Legion\`. Up to 500 characters. |
| **Banner**: **Text** | A line shown above every page, the sign-in page included. Empty for none. Up to 500 characters. |
| **Banner**: **Level** | \`info\`, \`warning\` or \`danger\`: the banner's colour. |
| **Links** | Links in the side bar's **Links** section, one a line, as \`Label \\| https://address\`. They open in a new tab. |
| **Other clusters** | Other clusters' consoles, one a line, as \`Name \\| https://console-address\`. They appear in the side bar's **Clusters** section and on the [Clusters](/clusters) page. |
| **Default namespace** | The namespace users start in, if they may read it. |
| **Session length** | How long a console session lasts, from \`5m\` to \`168h\`. Empty for 12h. |

A session never lasts longer than the certificate it was signed in with.

## Tasks

### How to name the cluster and set a banner

1. Type the **Cluster name**.
2. Type the banner's **Text** and choose its **Level**, for example a \`warning\` banner saying \`Production: changes are audited\`.
3. Select **Save**.

The banner shows at once for you, and on the next page others load.

### How to add side-bar links

In **Links**, write one link a line:

\`\`\`
Runbook | https://wiki.example.org/runbook
Grafana | https://grafana.example.org
\`\`\`

Select **Save**. The last \`|\` on a line separates the label from the address.

### How to list other clusters

In **Other clusters**, write one console a line:

\`\`\`
prod-west | https://west.console.example.org
staging | https://staging.console.example.org
\`\`\`

Select **Save**. For the Clusters page to show who you are on another cluster, that cluster's settings must list this one back. See [Clusters](/docs/cluster/clusters).

### How to change the session length

Type a length such as \`8h\` or \`30m\` in **Session length** and select **Save**. New sessions last as long as set here; sessions already open keep theirs.

### How to set the settings from the command line

\`\`\`sh
legion console settings            # print them
legion console configure -f console.yaml
\`\`\`

## Permissions

Anyone signed in can read the settings. Only the cluster admin may save them: for others, **Save** is disabled with \`only an admin changes what is cluster-wide\`.

## Troubleshooting

- **\`link line N: write Name | https://address\`** or **\`cluster line N: write Name | https://address\`.** Line N has no \`|\`, or nothing before it.
- **The form stays greyed out.** The settings could not be read; the error is shown under the form.
- **A user does not start in the default namespace.** They have no role in it, so they start in **All I can see**.
- **A session ended sooner than the length set.** Sessions open before the change keep their old length, and none outlasts its certificate.
`,h=`---
title: High availability
summary: How managers keep the cluster's state with Raft, how a leader is elected and handed on, what a witness is, and how lost nodes are found and replaced.
order: 10
related: concepts/partitions, concepts/preferred-placement, concepts/replication, concepts/volume-replication, cluster/nodes, observe/availability
---
A highly available cluster loses any one machine, a manager or a worker, and carries on: every workload still serving, no data lost. Legion does most of it on its own. The rest is how the cluster is laid out, which the [Availability](/availability) page and \`legion ha\` check.

## Managers and Raft

Managers keep the cluster's state (every object) with Raft. A change is made once a majority of the voting managers has it. So a cluster survives losing a minority of its managers.

| Voting managers | May lose |
|---|---|
| 1 | none: while it is gone nothing is placed, moved or changed; running tasks carry on |
| 2 | none: one of two is not a majority |
| 3 | 1 |
| 5 | 2 |

An even number survives no more than the odd number below it.

One manager is the **leader**. It alone decides: it places tasks, judges nodes' heartbeats, runs failovers and writes every change. Other managers pass requests on to it.

Without a majority, nothing can be written: no changes through the API, no scheduling, no replacing tasks of lost nodes. Writes give up after 30 s, saying the write may still apply. Running tasks carry on, and agents keep trying.

### Learners

A manager joins as a **learner**: it receives the state but does not vote. It is made a voter once it has caught up. The Overview marks it \`learner\` until then.

### Witnesses

A **witness** is a manager that votes, so the quorum counts it, but runs no tasks and never stands for leader. It needs no ZFS, no pf and little memory: any small FreeBSD machine both managers reach. Two managers and a witness survive losing either manager.

\`\`\`sh
legion join-token manager                                     # on a manager
legion join --witness --manager n1.example.org:7470 LGN-1-...  # on the witness
service legion start
\`\`\`

- A witness has no Node, so it is not on the Nodes page. The Overview's **Managers** tile marks it \`witness\`.
- The managers open the connections to a witness; it opens none. So it may sit where it reaches no manager, such as a small server on the internet, as long as the managers reach it. Such a witness cannot serve clients: point the CLI, the console and agents at the full managers.
- A cluster needs two managers that may lead. Three voters of which only one is a full manager survive losing the witness, but not that manager.
- A witness whose machine is gone for good is removed by name: **Remove** beside it on the Overview's **Managers** card, or \`legion delete node NAME\`. Join its replacement first, so the cluster never drops to two voters.

## Elections

When the leader is lost, the others elect another once they stop hearing it:

- A follower waits a random 10 to 20 s.
- It refuses to vote while it still trusts the old leader's lease (20 s).
- So an election comes about 20 to 40 s after the leader went, as a vote can be split and stood again. Nothing is decided meanwhile; running tasks carry on. A node's agent answered by no leader asks the managers where leadership stands: while most of them have heard from no leader, no node is counted silent, so pods with \`onPartition: stop\` run on. Only a node cut off from most managers stops them, after 40 s.

A leader that stops cleanly (\`service legion stop\`, a reboot) does not leave the cluster to elect: it hands leadership on first, as below, to the manager furthest along, and stops about 21 s later. A restart (\`service legion restart\`) keeps leadership: the leader is back within its lease. Only a leader that crashes or loses power leaves an election to be held.

### A manager out of reach does not stand

A manager that cannot reach a majority of the voters, itself counted, does not stand for election. It tries to connect to each voter every 2 s, and stands again as soon as it reaches a majority. Without this, a manager cut off for hours stood every few seconds, a term higher each time, and on coming back made the healthy leader step down.

So a manager coming back after a long time away rejoins as a follower and does not unseat the leader.

### Handing leadership on

A leader stopping does this by itself. To choose the manager, or to have it done before the machine goes down, hand leadership to another manager: **Lead** on that manager's [Node](/docs/cluster/nodes) page, or \`legion node lead NAME\`. The leader goes quiet until every lease on it has run out (about 20 s), then asks the manager named to stand, which is elected. Nothing is placed or changed meanwhile; no node is marked down, and running tasks carry on. A witness cannot be named.

Leadership otherwise stays where the last election left it. To have one manager lead whenever it can, label its Node \`legion.lead=true\`. See [Preferred leader and primary](/docs/concepts/preferred-placement).

### Demoting or removing a manager

**Demote** and **Delete** on a manager's page are checked first. The confirmation says what the change leaves: an election if it leads (20 to 30 s with no leader), fewer than three voters, only one manager left that may lead. Leaving only witnesses is refused.

### A silent manager

A manager the leader has not heard from for 30 s raises the \`manager-silent\` alert: critical when the cluster can then lose no other manager, a warning while it can.

## Nodes that run tasks

Agents send a heartbeat every 2 s. The leader judges them:

| Silent for | Node state | What happens |
|---|---|---|
| 10 s (5 heartbeats) | \`suspect\` | Its tasks leave the services' endpoints, so no new connections reach them. It gets no new tasks. Nothing is replaced. |
| 40 s (20 heartbeats) | \`down\` | Its tasks are orphaned and replaced on other nodes. |

These times tolerate a stalling link, such as Wi-Fi, without failing workloads over.

A new leader counts nodes' silence only from when it took over. So it replaces the old leader's node's tasks no sooner than 40 s after the election: about a minute after the leader's machine was lost.

### Agents return to their own manager

A node's agent talks to one manager. When that manager restarts, the agent moves to another. Afterwards, on every heartbeat 30 s apart, it tries its own manager first (for 3 s at most), and stays once it answers. So a manager node's own agent does not keep reaching the cluster through another host.

## What makes workloads available

- **Stateless services** with two replicas or more, on different nodes, lose only open connections when a node goes. One replica is down until it starts elsewhere: 40 s at least. Keep replicas apart with \`placement.antiAffinity\`.
- **Global services** run on every node.
- **Clients** should use a load balancer address (\`endpoint.loadBalancer\`), which CARP moves to a ready node, not one node's published port.
- **Data** on a ZFS Volume is on one node. Keep a [replica](/docs/concepts/volume-replication) on another node, or [replicate the database](/docs/concepts/replication) itself.

## How it shows in the console

| Where | What |
|---|---|
| Top bar | \`quorum\` while there is a leader, \`no leader\` while there is none. Its tooltip: voting managers, term, store version. |
| [Overview](/) | The **Managers** tile: \`Leader elected\` or \`No leader\`, each manager tagged \`leader\`, \`learner\` or \`witness\`; the **Nodes** tile: how many are ready. |
| [Availability](/availability) | Every single point of failure, each with a **Fix**. |
| [Nodes](/k/Node) | Each node's state: \`ready\`, \`suspect\` or \`down\`. |
| [Alerts](/alerts) | \`manager-silent\`, \`node-down\` and the others. |
`,g=`---
title: When a cluster splits
summary: What Legion does when nodes cannot reach the managers, when managers lose their majority, and how pods that must not run twice are stopped.
order: 20
related: concepts/high-availability, concepts/volume-replication, concepts/replication, cluster/nodes
---
A network can split: a node cut off from the managers, managers cut off from each other. Legion **fails open**: a workload keeps running when the control plane cannot reach it. The cost is that a workload can run twice for a while, once on each side of a split.

A pod that must never run twice says so with \`onPartition: stop\`, and **fails closed** instead: it stops on its own when its node is cut off.

## A node cut off from the managers

### What the managers see

| Silent for | Node state | What happens |
|---|---|---|
| 10 s | \`suspect\` | Its tasks leave the services' endpoints. It gets no new tasks. Nothing is replaced. |
| 40 s | \`down\` | Its tasks are marked \`orphaned\` and told to stop, and their slots are filled elsewhere. |

The leader checks once a second. A new leader marks nothing \`down\` until it has led for 40 s. A leader that did not run for a while (its machine paused or overloaded) counts silence from when it ran again: the nodes were not silent, it was not listening.

### What happens to its tasks

| Kind of task | What happens once the node is down |
|---|---|
| Replicated service | Each task is replaced on another node. |
| Global service | It stays while the node is \`suspect\`. Once the node is \`down\` its slot goes with it, and comes back with the node. |
| Job | It is retried elsewhere, not counted as a failure. |
| Task bound to its Volume (ZFS, iSCSI) | Its replacement waits, \`Pending\` with "volume on another node", until the node is back or removed, unless the Volume's replica takes over. |
| Task on a shared Volume (NFS) | It is replaced like any other. |

### What the agent does

On its own account, nothing. It keeps running every task it was last given, keeps its pf rules and mesh peers, and tries a manager every 500 ms.

### When it is back

The manager sends it its full set of tasks, the orphaned ones now told to stop. The agent stops those. A replacement is a new task with a new identity, so an orphaned task is never started again.

## Managers without a majority

A cluster keeps working while a majority of its managers reach each other. Without one, nothing can be written: no API changes, no scheduling, no replacing tasks on down nodes, no certificate renewals. Writes give up after 30 s, saying the write may still apply. Agents keep running their pods.

A leader cut off from the majority stops answering heartbeats, so its agents know they are cut off, as from all managers.

## Pods that must not run twice

\`\`\`yaml
pod:
  onPartition: stop        # the default is run
  stopGracePeriod: 10s
  containers: [...]
\`\`\`

A pod with \`onPartition: stop\` fails closed:

1. Its node's agent stops it once the managers have not answered a heartbeat for as long as the leader takes to mark the node down: 40 s.
2. The managers replace it only once its stop grace period and 5 s more have passed since they orphaned it.
3. So the old pod is gone before its replacement is placed.

The price: cut off, such a pod does not run at all, even if it could still serve the clients on its side.

### Self-fencing

Pods outlive the daemon, so it can be restarted or upgraded under them. A daemon that dies leaves no agent to stop them, so the stop does not rest on the agent alone. Each time the managers answer a heartbeat, the agent renews a lease. Each container of an \`onPartition: stop\` pod has a supervisor, which outlives the daemon and reads the lease every second. Once the lease has run out, the supervisor stops the container, writes why to its log, and kills it once its stop timeout has passed.

A daemon restarted within the 40 s renews the lease in time, so an upgrade still adopts these pods.

## Removing a node

\`legion delete node NAME\`, or **Delete** on the node's page, is your word that the node has stopped. Legion has no power switch over it, so the word is taken on trust:

- The node's certificates are refused from then on.
- Its tasks are orphaned with "was removed", and replaced.
- A Volume bound to it is let go, and its tasks can start elsewhere.
- If the node is in fact still running, its agent keeps running its pods, except those with \`onPartition: stop\`.

> **Important:** Before removing a node that is down rather than drained, make sure it has stopped: power it off, or stop \`legion\` on it and check that \`jls\` lists none of its pods. Otherwise two pods may write the same data. A drained node has already released its Volumes and needs none of this.

## Where a workload can run twice

1. Any task of a node cut off but still running, from 40 s after the split until the node is back.
2. A task on a shared (NFS) Volume, the same way, both copies writing the same files.
3. A removed node that is in fact still running.
4. A node whose agent reaches only a cut-off manager.
5. A node whose daemon died but whose pods run on, except \`onPartition: stop\` pods, which their supervisors stop.

A task bound to a Volume used by one node at a time does not run twice: its replacement waits for the Volume.

## A Volume handed to its replica

A ZFS Volume can keep a replica on another node. With \`failover: automatic\`, the leader hands the Volume to its replica only when nothing can still write to the old copy: once the node is down and every task there using the Volume has \`onPartition: stop\` and has been orphaned for its stop grace period plus 5 s. See [Volume replication](/docs/concepts/volume-replication).

## How it shows in the console

- **Nodes**: the node's state, \`suspect\` or \`down\`.
- **Tasks**: an orphaned task's state, and its replacement on another node.
- **A Service's details**: its tasks, old and new.
- **Alerts**: \`node-down\`.
`,_=`---
title: Preferred leader and primary
summary: Have leadership return to one manager, and a replicated database's primary return to one member, after a failover moved them away.
order: 50
related: concepts/high-availability, concepts/replication, cluster/nodes, cluster/operations
---
A failover moves the leader to another manager, or a database's primary to another member, and there it stays. After the machine meant to lead restarts (a deploy, a reboot), another one goes on leading for good. Two labels say where you want them, and Legion hands them back once that is safe:

| Label | On | Hands back |
|---|---|---|
| \`legion.lead=true\` | A manager's Node | Raft leadership, to that manager. |
| \`legion.primary: "<ordinal>"\` | A replicated Service | The primary, to that member. |

Both are labels, not fields. Managers from before ignore them, so setting them never breaks a rolling upgrade.

## A preferred leader

Label the Node of the manager that should lead:

\`\`\`sh
legion node label n1 legion.lead=true
\`\`\`

Or open the node's page in the console, type \`legion.lead=true\` under **Labels** and select **Add**.

### How it works

- Every 15 s, the leader looks for preferred managers.
- If the leader is preferred itself, nothing happens.
- Otherwise it takes the first preferred manager by name that is ready, a voter, not a witness, and caught up with the log.
- Once that manager has been so for 60 s, the leader hands leadership to it, as **Lead** does: it goes quiet until its lease runs out (about 20 s), then the preferred manager is elected. Nothing is placed or changed meanwhile; no node is marked down, and running tasks carry on.
- A handover that fails is tried again after 5 minutes.

The minute's wait means a manager back from a restart settles first, and one that comes and goes never takes over.

A witness never leads, labelled or not.

### How to stop preferring a manager

Remove the label: **×** beside it on the node's page, or \`legion node label n1 legion.lead-\`.

## A preferred primary

Label a replicated Service with the ordinal of the member that should be primary:

\`\`\`yaml
apiVersion: legion/v1
kind: Service
metadata:
  name: pg
  namespace: data
  labels:
    legion.primary: "0"
spec:
  mode: stateful
  replicas: 2
  replication:
    plugin: postgres
    # ...
\`\`\`

Or open the Service's page, type \`legion.primary=0\` under **Labels** and select **Add**.

### How it works

- The member must be a healthy replica, streaming from a healthy primary, and within 16 MiB of it: never while it is further behind. The switchover then waits for it to hold everything the primary wrote.
- Once it has been so for 60 s, the leader starts a planned switchover to it, as \`legion replication switchover --to\` would. Writes fail for the few seconds the switchover takes; nothing committed is lost.
- No switchover starts while another change of primary is under way.
- A new leader counts the 60 s anew.

A label naming an ordinal that is not a member, or the member that is already primary, does nothing.

### How it shows

On the Service's **Replication** tab, the switchover shows as a change under way, then as the **Last change**, with the reason \`pg-0 is the preferred primary (legion.primary)\`. The **Primary** card names the member again.

### How to stop preferring a member

Remove the label from the Service. The primary then stays wherever the next failover leaves it.

## Permissions

- Labelling a Node takes the cluster admin, as Nodes are cluster-wide.
- Labelling a Service takes \`edit\` in its namespace.

## When to use them

- Use \`legion.lead=true\` on the manager with the best link and the most room, so the leader is there whenever it is up. It also helps before an upgrade: leadership comes back by itself after the machine restarts.
- Use \`legion.primary\` when one member's node is better placed for writes (faster disks, closer to the clients), so the primary returns there after a failover.
`,v="---\ntitle: Database replication\nsummary: How a stateful Service replicates a database among its members, one primary and the others replicas, and how Legion fails it over.\norder: 30\nrelated: concepts/preferred-placement, concepts/volume-replication, concepts/partitions, apps/service-details, observe/topology\n---\nA stateful Service can have its members replicate a database among themselves: one **primary**, which takes writes, and **replicas**, which stream its log. Losing the primary then loses seconds of writes (asynchronous) or none (synchronous), and replicas can serve reads.\n\nLegion decides which member is primary, and records it in the cluster's state. A **replication plugin** does the database's part: it makes a data directory ready, reports where the member stands, and promotes and re-points members. Legion ships four plugins: `postgres` (PostgreSQL), `mysql` (MySQL 8.0 / 8.4), `mariadb` (MariaDB 10.11 / 11.4+), and `redis` (Redis / Valkey). Anyone can write one for another database, to a published contract (SPI v1).\n\n> **Note:** A Volume's ZFS replica is a different thing: a copy of the data taken every so often, unusable until it takes over. For a database, replicating the database itself loses less. See [Volume replication](/docs/concepts/volume-replication). A member's claim may not have both.\n\n## The replication spec\n\n```yaml\napiVersion: legion/v1\nkind: Service\nmetadata:\n  name: pg\n  namespace: data\nspec:\n  mode: stateful\n  replicas: 3\n  replication:\n    plugin: postgres          # postgres, mysql, mariadb, redis — or command: [PATH, ARGS...]\n    container: postgres       # default: the pod's only container\n    options:\n      replicationPasswordFile: /run/secrets/pg-replication\n    failover: automatic       # automatic (the default) or manual\n    failoverAfter: 30s        # a primary not ready this long, its node up, counts as lost\n    maximumLag: 64Mi          # automatic failover passes over a replica further behind\n    synchronous: 1            # replicas that must confirm each commit; 0 is asynchronous\n    read: true                # a pg-read address over the replicas\n    reclone: deny             # allow: a member that cannot follow is emptied and copied anew\n    # seedFromSnapshot: true  # omitted = auto when plugin advertises seedFromSnapshot; false disables\n  pod:\n    onPartition: stop         # required with failover: automatic\n    # containers, the Secret mounted at /run/secrets/pg-replication, a claim for the data...\n```\n\n| Field | What it does |\n|---|---|\n| `plugin` | A plugin from the node's plugin directory (`/usr/local/libexec/legion/replication`), mounted read-only into the container. `postgres`, `mysql`, `mariadb` and `redis` are shipped with Legion. |\n| `command` | Or an executable in the image, with its arguments. |\n| `options` | Passed to the plugin as given. Secrets go in as files the pod mounts, named here. |\n| `failover` | `automatic`: the leader promotes a replica when the primary is lost. `manual`: it fences the primary, reports and waits for you. |\n| `failoverAfter` | How long a primary whose node is up may be unready before it counts as lost. 30 s by default, at least 5 s. |\n| `maximumLag` | Automatic failover passes over a replica further behind the primary than this. |\n| `synchronous` | How many replicas must confirm each commit. Fewer than `replicas`. |\n| `read` | A second address and name, `<service>-read`, over the ready replicas. |\n| `reclone` | What becomes of a member whose data cannot follow the primary: `deny` waits for you; `allow` empties its data directory and copies the primary anew. |\n| `seedFromSnapshot` | ZFS-native replica seeding: when omitted, Legion automatically seeds new replicas from a crash-consistent ZFS snapshot whenever the plugin advertises `seedFromSnapshot: true` (`postgres`, `mysql`, `mariadb`) and a healthy donor exists. Set `false` to disable, or `true` to hold initial replicas until member 0 is up. |\n\nAdmission refuses `replication` outside `mode: stateful`, `failover: automatic` without `onPartition: stop`, a claim that also has a ZFS `replica`, and `synchronous` of `replicas` or more.\n\n## Members and routing\n\nEach member is a task `<service>-<ordinal>` with its own Volume, on its own node. The first time, member 0 starts first and becomes primary.\n\n- **Writes**: the Service's own address and name (`<service>.<namespace>`) go to the primary alone, and only while it is ready and its plugin reports it primary and healthy. During a change of primary the address has no endpoint, so connections fail fast rather than reach an old primary.\n- **Reads**: with `read: true`, `<service>-read.<namespace>` goes to the ready replicas, or to the primary while none is ready.\n- **One member**: `<service>-<n>.<service>.<namespace>` reaches member n.\n\n## ZFS snapshot seeding (`seedFromSnapshot`)\n\nWhen scaling up a `postgres`, `mysql` or `mariadb` Service, replacing a lost replica's Volume, or adding replicas to a restored Service, Legion avoids streaming a full logical dump or basebackup from the primary:\n\n1. The leader picks a healthy donor member — **preferring a healthy streaming replica** so the primary takes zero extra I/O, falling back to the primary when no replica is available.\n2. It takes a temporary crash-consistent ZFS snapshot (`@legion-seed-<volume>`) on the donor's node and streams it directly to an eligible target node via resumable `zfs send | zfs receive -s`.\n3. Once transferred, temporary snapshots are removed on both nodes, the new Volume is registered on the target node, and the replica's `prepare` runs with `seeded: true` so the plugin cleans stale donor identity/PID files, completes crash recovery if needed, and joins via WAL or GTID streaming.\n4. If ZFS snapshot seeding cannot run (non-ZFS storage or repeated transfer errors), Legion automatically falls back to the plugin's native clone (`pg_basebackup`, MySQL `CLONE`, or `mariadb-dump`).\n\nActive seeding progress appears in `legion replication status` and in a live banner on the Service's **Replication** tab.\n\n## Asynchronous and synchronous\n\n- **Asynchronous** (`synchronous: 0`): the primary commits without waiting. A failover can lose what the promoted replica had not received yet, up to `maximumLag`.\n- **Synchronous** (`synchronous: k`): each commit waits for k replicas to confirm it. The primary waits only for replicas that are healthy and streaming, so a lost replica never stops it taking writes; with none left, it runs on without waiting. A failover promotes only a replica of that set, and waits until enough of them have reported to be sure it holds every confirmed commit.\n\n## Failover\n\nThe leader handles a lost primary in four steps:\n\n1. **The primary is lost**: its node is down and its task orphaned, or its node is up but the task has not been ready, or healthy, for `failoverAfter`.\n2. **Fence it**: on a node that is up, its task is stopped and the stop confirmed. On a node that is down, every task of the Service there must have `onPartition: stop` and have been orphaned for its stop grace period plus 5 s. Otherwise Legion waits and says why.\n3. **Pick a replica**: the one furthest ahead, which reported in the last 15 s from a ready node and is within `maximumLag`. Ties go to the lowest ordinal. A member waiting to start, told no primary (all of them restarted, say), reports how far its data goes, and counts too. If the old primary comes back first, waiting to start, and is at least as far ahead as the member that would be picked, which is also waiting, it is named primary again: it holds everything it wrote, so nothing is lost. A replica that is running is always preferred to it.\n4. **Record, then act**: the new epoch and primary are recorded first, then the replica is promoted and the others told to follow it.\n\nWith `failover: manual`, Legion stops after step 2 and waits for you to name a member.\n\n### The old primary comes back\n\nThe old primary's task starts again as a replica. Before it starts, its plugin makes the data follow the new primary: `postgres` rewinds it with `pg_rewind`, `mysql` and `mariadb` rejoin via GTID auto-position when there are no errant transactions, and `redis` resynchronises via PSYNC2. If the history cannot follow and `reclone: allow` is set, the data directory is replaced; with `reclone: deny`, the member is marked `diverged` and waits for you.\n\nA rewind or a copy can take a while on a large database. Meanwhile the task's status says how far it has come, e.g. `replication: preparing as replica: pg_rewind: 1024000/3400000 kB (30%) copied`, updated every 10 s.\n\n### Planned changes hand over first\n\nA drain of the primary's node, a rolling update, and a scale-down past the primary switch over to a healthy replica first, so the primary is never simply stopped. A rolling update replaces the replicas first and the primary last.\n\n## Switchover and manual failover\n\nOn the Service's **Replication** tab, under **Change the primary**:\n\n1. Choose the **Kind**, **Switchover (planned, loses nothing)** or **Failover (the primary is lost)**. See the table below.\n2. Choose **To**: a member, or for a switchover **the replica furthest ahead**.\n3. For a failover only, **Force (pass over lag and synchronous checks)** promotes the member however far behind it is. Commits it lacks are lost.\n4. Review the change and select **Ask for the switchover** or **Ask for the failover**.\n\n| Kind | What happens |\n|---|---|\n| Switchover | The primary is stopped cleanly, and the target promoted once it holds all the primary wrote. Writes fail for the few seconds this takes. |\n| Failover | The primary is stopped, or waited for to stop, then the member chosen is promoted. It is refused while that member is further behind than `maximumLag`, or not one the primary waited for, unless forced. |\n\nThe request is written into the Service's spec, and the leader acts on it once. The tab then says `Asked for; not yet taken up.`, `Taken up.`, or `Refused: WHY`. While a change is under way, no new one can be asked for.\n\nFrom the command line:\n\n```sh\nlegion replication status pg -n data\nlegion replication switchover pg -n data --to pg-1\nlegion replication failover pg -n data --to pg-2 --force\nlegion replication restore pg-then --from pg --to 2026-12-05T10:00:00Z -n data\n```\n\n## Which member is primary\n\nMember names give the ordinal, not the role: after a failover, `pg-1` may be the primary. To tell:\n\n| Where | What it shows |\n|---|---|\n| The Service's **Replication** tab | The **Primary** card names it, with the epoch, database engine and capabilities. In the members table it is tagged `named primary`; the **Role** column says what each member's database reports. |\n| [Topology](/topology) | Each member's pod is tagged `primary` or `replica`, with an arrow from the primary to each replica: solid while streaming, with its lag; dashed while not. |\n| `legion replication status SVC` | Each member's role, health, position and lag, active ZFS snapshot seeding, archive/restore progress, and the primary Legion names. |\n\n## The Replication tab\n\nThe tab is shown on a Service that has `replication`, or had it.\n\n| Part | What it shows |\n|---|---|\n| **Primary** | The member named primary, epoch, database engine (`PostgreSQL`, `MySQL`, `MariaDB`, `Redis / Valkey`) and plugin capability tags (`ZFS snapshot seeding`, `synchronous`, `rewind`, `PITR`). |\n| **Phase** | `forming`, `healthy`, `degraded` (a replica missing, unhealthy or behind), `failing-over` or `split` (a member called a replica says it is primary), and why. |\n| **Synchronous** | How many replicas confirm each commit and which, or `async` with the failover mode. |\n| Seeding banner | Shown while new replicas are seeded from a donor's ZFS snapshot (member, phase, donor, target node and bytes transferred). |\n| Members | **Member**, **Role** (and `streaming`), **Healthy**, **Position** (term/offset plus engine detail such as GTID set, semi-sync clients, or Redis link status), **Lag**, **Heard**, **Task**, and `diverged` or the last error. |\n| Archive / Restore | With `archive`, where the log is shipped and when it was last shipped and pruned. On a restored Service, where the backup restore and log replay stand. |\n| **Last change** | The last failover or switchover: from, to, how long ago and why. |\n\n## Shipped plugins\n\n| Plugin | Engine | Capabilities | Native seeding fallback |\n|---|---|---|---|\n| `postgres` | PostgreSQL 13+ | `synchronous`, `readableReplicas`, `rewind`, `seedFromSnapshot`, `probe`, `archive`, `restore` | `pg_basebackup -X stream` |\n| `mysql` | MySQL 8.0 / 8.4 | `synchronous` (AFTER_SYNC semi-sync), `readableReplicas`, `seedFromSnapshot`, `probe`, `archive`, `restore` | `CLONE INSTANCE` |\n| `mariadb` | MariaDB 10.11 / 11.4+ | `synchronous` (AFTER_SYNC semi-sync), `readableReplicas`, `seedFromSnapshot`, `probe`, `archive`, `restore` | `mariadb-dump --single-transaction --gtid` |\n| `redis` | Redis 6.2+ / Valkey 7+ | `synchronous` (`min-replicas-to-write` + `WAIT`), `readableReplicas`, `probe` | PSYNC2 / diskless RDB sync |\n\nFor full per-plugin option tables and SPI v1 details, see `docs/REPLICATION.md` in the repository.\n\n## Alerts\n\n| Alert | When |\n|---|---|\n| `database-degraded` | A replica is missing, unhealthy or behind (warning). |\n| `database-split` | A member called a replica says it is primary (critical). |\n| `database-stalled` | A change of primary has been under way for over 3 minutes (critical). |\n| `archive-late` | Three runs of log archiving in a row failed. |\n\n## Related settings\n\n- To have one member back as primary after a failover, label the Service `legion.primary: \"0\"`. See [Preferred leader and primary](/docs/concepts/preferred-placement).\n- `replication.archive` ships the database's log (WAL for `postgres`, binary logs for `mysql` and `mariadb`) to a BackupTarget, and `legion replication restore` restores it to a point in time.\n",y=`---
title: Volume replication
summary: How a ZFS Volume keeps a copy of its data on another node, and how that copy takes over when the node holding the data is lost.
order: 40
related: storage/volume-replicas, storage/volume-protection, concepts/partitions, concepts/replication, concepts/high-availability
---
A ZFS Volume's data lives on one node. If that node is lost, so is the data, and whatever uses it waits. A **replica** keeps a copy of the data on another node, sent every so often with ZFS, and can take over when the node holding the data is lost.

What a replica can lose is what was written since its last copy: at most the interval between copies.

> **Note:** For a database, replicating the database itself loses less, and lets replicas serve reads. See [Database replication](/docs/concepts/replication). A member's claim may not have both.

## The replica spec

On a Volume, or on a stateful Service's claim:

\`\`\`yaml
apiVersion: legion/v1
kind: Volume
metadata:
  name: data
  namespace: shop
spec:
  driver: zfs
  size: 10Gi
  replica:
    everySeconds: 30          # between copies; 300 by default, at least 10
    failover: automatic       # manual (the default) or automatic
    node: n2                  # where to keep it; unset, the leader picks one
\`\`\`

\`\`\`yaml
pod:
  onPartition: stop           # required for failover: automatic
  stopGracePeriod: 10s
  volumes:
    - name: data
      claim: { size: 10Gi, replica: { everySeconds: 30, failover: automatic } }
\`\`\`

| Field | What it does |
|---|---|
| \`everySeconds\` | Seconds between copies: what may be lost with the node. 300 by default, at least 10. The console's form offers 10 s to an hour. |
| \`failover\` | \`manual\`: you hand the Volume over. \`automatic\`: the leader does, once it is safe. |
| \`node\` | The node keeping the copy. It may not be the node holding the data. |

Replicas are for ZFS Volumes only. NFS and iSCSI Volumes live off the nodes, as available as what serves them.

The easiest way to set one is the Volume's **Protection** tab. See [Volume protection](/docs/storage/volume-protection).

## How copies are sent

- The first copy is whole; later ones send only what changed.
- Sends are compressed as the pool stores the blocks.
- A copy cut short (a dropped link, a restarted daemon, a change of leader) is kept where it got to, and the next attempt sends only the rest.

## Replica states

| State | Meaning |
|---|---|
| \`pending\` | No copy yet. The first starts once a node can keep it. |
| \`ready\` | The last copy is recent. |
| \`stale\` | The last copy is three intervals old or more, whatever the attempts since. Raises \`replica-stale\`. |
| \`failed\` | Attempts are failing, before the copy is stale. The message says why. |

## Failover

### By hand

With \`failover: manual\`, the Volume waits with its node. To hand it to the replica:

- Select **Promote the replica** on the Volume's **Replica** tab, and type the Volume's name, or run \`legion volume promote NAME\`.
- Or remove the node holding the data (\`legion delete node\`, or **Delete** on the node's page), your word that it has stopped.

Promoting by hand is refused while the node may still be heard from (\`ready\` or \`suspect\`), and needs a copy of that node's data on a node ready and active. You answer for nothing writing to the old copy any more.

### On its own

With \`failover: automatic\`, the leader hands the Volume over only when nothing can still write to the old copy:

1. The node is \`down\`.
2. Every task there using the Volume has \`onPartition: stop\`, and has been orphaned for its stop grace period plus 5 s. By then its node's agent, or its container's supervisor, has stopped it.
3. The replica's node is ready and active, and its copy is of this node's data.

Then the Volume carries on from the replica's last copy, and its task starts there. \`status.promoted\` says from what copy and that it was automatic. Until then, the Replica tab says \`Blocked\` with each reason it would not fail over now.

A claim asking for automatic failover without \`onPartition: stop\` is refused.

### When the old node comes back

It starts nothing again for the Volume, and drops its old copy.

## How it shows in the console

| Where | What |
|---|---|
| The Volumes list | The **Replica** column: its state, the node keeping it, and when the last copy was taken (or \`no copy yet\`). |
| The Volume's **Replica** tab | The state, where it is kept, every how often, how it fails over, how far the last copy is toward stale, whether it would fail over now and why not, and the last ten copies. See [Volume replicas](/docs/storage/volume-replicas). |
| [Topology](/topology) | An arrow from the Volume to the node keeping its copy, and \`copy on NODE\` on its card. |
| [Availability](/availability) | \`no-replica\` for a Volume without one, \`manual-failover\` for one that fails over only by hand. |
| [Alerts](/alerts) | \`replica-stale\`. |
`,b=`---
title: Access and roles
summary: Give users and groups the view, edit or admin role in a namespace with RoleBindings, and see how the console decides what you may do.
pages: /k/RoleBinding, /k/RoleBinding/*
order: 40
related: config/workload-identity, config/namespaces, cluster/operations, cluster/clusters, start/signing-in
---
Legion has two kinds of callers:

- **The cluster admin** (and the managers themselves) may do everything, in every namespace and on cluster-wide objects.
- **A user** may act only in namespaces where a RoleBinding gives them, or a group of theirs, a role. A user never changes cluster-wide objects: Nodes, Namespaces, ImagePolicies, AlertReceivers and BackupTargets.

Rights live in the RoleBindings, not in a user's certificate. Deleting a binding takes its rights away at once.

## Roles

Each role includes the ones before it.

| Role | May |
|---|---|
| \`view\` | Read every object in the namespace except Secrets. |
| \`edit\` | Also read Secrets, and create, change and delete objects. |
| \`admin\` | Also create, change and delete the namespace's RoleBindings. |

When several bindings name a user in one namespace (their own and their groups'), the highest role counts.

## Opening it

- In the side bar, open **Configuration and access** and choose **RoleBindings**.
- Or press Ctrl+K and type \`RoleBindings\`.
- To open one, select its name. Its page is \`/k/RoleBinding/<namespace>/<name>\`.

## What it shows

### The list

| Column | What it is |
|---|---|
| **Name** | The binding's name. |
| **Namespace** | The namespace it gives a role in. |
| **User** | The user it names, if it names one. |
| **Group** | The group it names, if it names one. |
| **Role** | \`view\`, \`edit\` or \`admin\`. |

A binding names a user or a group, never both. The list is live.

### A RoleBinding's page

**Details** shows the user or group and the role, the version, UID and labels, and any notes. **YAML** shows the whole object.

## Who a binding names

- **A certificate user**: the name in their certificate, a DNS label such as \`alice\`.
- **A single sign-on user**: \`oidc:\` followed by what the identity provider calls them, by default their verified e-mail, for example \`oidc:alice@example.com\`.
- **A group**: as the identity provider names it, for example \`Shop Team\`. Groups match exactly, case included. A user's groups are those of their last sign-in.
- **A workload identity**: \`service:<namespace>/<service>\`, \`job:<namespace>/<job>\`, or \`cronjob:<namespace>/<cronjob>\` for pods with [workload identity](/docs/config/workload-identity) enabled.

## Tasks

### How to give a user a role

1. Open [Apply YAML](/apply).
2. Write the binding, in the namespace the role is for:

\`\`\`yaml
apiVersion: legion/v1
kind: RoleBinding
metadata:
  name: alice-edit
  namespace: shop
spec:
  user: alice
  role: edit
\`\`\`

3. Apply it. Alice's next request has the role; a console she has open shows it after she reloads.

For a group:

\`\`\`yaml
apiVersion: legion/v1
kind: RoleBinding
metadata:
  name: shop-team
  namespace: shop
spec:
  group: Shop Team
  role: view
\`\`\`

### How to make a user with credentials and a role at once

The cluster admin can do both on the [Operations](/cluster) page, under **Users**: give a name, a role and a namespace, and select **Create credentials**. The console saves \`NAME.pem\` and makes the RoleBinding. See [Operations](/docs/cluster/operations#how-to-create-credentials-for-a-user).

### How to change or take away a role

- To change it, open the binding, select **Edit YAML**, change \`role\` and apply.
- To take it away, open the binding and select **Delete**. The user's next request is refused. A stream they have open (a watch, a console page) ends within 5 s.

## How the console decides what you may do

When you sign in, the console asks who you are (\`/api/me\`): your name, whether you are the cluster admin, and your role in each namespace. From that:

- **The side bar.** The **Cluster** section (Nodes, Namespaces, ImagePolicies, AlertReceivers, Operations, Audit, Console settings) is shown only to the cluster admin.
- **The namespace picker** lists the namespaces where you have a role. **All I can see** shows them all together.
- **Buttons.** Where you may not change something, its buttons stay on the page but are disabled, and the page says \`Read only:\` and why (see the table below). Hovering a disabled button shows the reason too.
- **Lists across namespaces** show only what you may read. A \`view\` user sees no Secrets there.

| Reason shown | Meaning |
|---|---|
| \`your role in NS is view\` | You may look in NS, not change. |
| \`you have no role in NS\` | No binding gives you a role in NS. |
| \`only an admin changes what is cluster-wide\` | The object is cluster-wide: only the cluster admin changes it. |
| \`not signed in\` | Your session ended. Sign in again. |

The console's check is a guide. The API decides every request again, on the leader, and refuses what the role does not allow, with a message such as \`user alice has role view in namespace shop; to change Services takes edit\`.

> **Note:** The console asks for the role the API does: \`edit\` to change most objects and to read Secrets, \`admin\` to change RoleBindings. A button you may not use is disabled, with the reason in its tooltip.

## Permissions

| To | Takes |
|---|---|
| List and read RoleBindings | \`view\` in the namespace |
| Create, change or delete them | \`admin\` in the namespace |
| Issue a user's certificate | the cluster admin |

## Troubleshooting

- **\`user NAME has no role in namespace NS\`.** No binding names them or their groups there.
- **\`user NAME has role edit in namespace NS; to change RoleBindings takes admin\`.** Ask a namespace admin or the cluster admin.
- **name exactly one of user and group.** A binding gave both, or neither.
- **\`user: must be 1 to 256 characters on one line\`.** An \`oidc:\` name or group was empty, too long, or held a line break.
- **A single sign-on user's group binding does nothing.** Groups match exactly, including case, and are read at sign-in: the user signs in again after their groups change.
`,x=`---
title: Alert receivers
summary: Send chosen alerts out of the cluster by webhook, ntfy or mail, once as each is raised and once as it clears.
pages: /k/AlertReceiver, /k/AlertReceiver/*
order: 60
related: observe/alerts, config/secrets
---
An AlertReceiver sends alerts out of the cluster: to a webhook, an [ntfy](https://ntfy.sh) topic or a mail address. The leader sends each alert the receiver chooses once as it is raised and once as it clears. A new leader carries on from what was sent, so nothing is sent twice or missed when leadership moves.

AlertReceivers are cluster-scoped. The [Alerts](/alerts) page links here with **Where they are sent**.

## Opening it

- In the side bar, open **Cluster** and choose **AlertReceivers**. The section is shown only to the cluster admin.
- Or select **Where they are sent** on the Alerts page.
- To open one, select its name. Its page is \`/k/AlertReceiver/_/<name>\`.

## What it shows

### The list

| Column | What it is |
|---|---|
| **Name** | The receiver's name. |
| **Sends by** | \`webhook\`, \`ntfy\` or \`mail\`. |
| **Chooses** | Which alerts it sends: \`critical only\` or \`every severity\`, then the namespaces it is limited to (\`the cluster\` for the cluster's own alerts), then the alert kinds it is limited to. |
| **Delivered** | When it last delivered an alert, or \`not yet\`. |
| **State** | \`ready\`, or \`failing\` while its last attempt failed. |
| **Why** | Why the last attempt failed, until one succeeds. |

### A receiver's page

**Details** shows the same fields, with the version, UID, labels and notes. **YAML** shows the whole object.

## The spec

Exactly one of \`webhook\`, \`ntfy\` and \`smtp\` says where the alerts go.

\`\`\`yaml
apiVersion: legion/v1
kind: AlertReceiver
metadata:
  name: ops-phone
spec:
  ntfy:
    url: https://ntfy.sh/example-topic
    secret: { namespace: default, name: ntfy-token }   # optional access token
  severity: critical          # warning (every alert, the default) or critical
  namespaces: ["", shop]      # "" is the cluster's own alerts; none means all
  kinds: [node-down, pool-degraded]                    # none means all
\`\`\`

A webhook gets each alert as JSON in an HTTP POST:

\`\`\`yaml
spec:
  webhook:
    url: https://hooks.example.org/legion
    secret: { namespace: default, name: hook-token }   # sent as Authorization: Bearer
\`\`\`

A mail goes through an SMTP server:

\`\`\`yaml
spec:
  smtp:
    server: mail.example.org:587
    tls: starttls             # starttls (the default), tls (port 465) or none
    from: legion@example.org
    to: [ops@example.org]
    username: legion          # with secret: its password
    secret: { namespace: default, name: smtp-password }
\`\`\`

| Field | What it is |
|---|---|
| \`severity\` | The least severe alert sent: \`warning\` sends every alert, \`critical\` only critical ones. |
| \`namespaces\` | The namespaces whose alerts are sent. The empty string \`""\` names the cluster's own alerts (a node down, a pool degraded). Empty: every namespace and the cluster. |
| \`kinds\` | The alert kinds sent, such as \`node-down\` or \`pool-degraded\`. Empty: all. |
| \`secret\` | A Secret, by namespace and name, whose whole value is the token or password. |

## Tasks

### How to add a receiver

1. If it needs a token or password, make a [Secret](/docs/config/secrets) holding it.
2. Open [Apply YAML](/apply), write the receiver and apply it.
3. Open its page and select **Send a test**.

### How to test a receiver

On the receiver's page, select **Send a test**. It sends a test through the receiver now, as it sends alerts. The console says \`NAME took the test\` when it was delivered, or shows the error beside the buttons.

From the command line: \`legion alerts test NAME\`.

### How to change or remove a receiver

- Open its page, select **Edit YAML**, change it and apply.
- Select **Delete** to stop sending through it.

## Permissions

Only the cluster admin may list, read, create, change, test or delete AlertReceivers.

## Troubleshooting

- **State \`failing\`.** Read **Why**: the server's answer or the connection error. It stays until an attempt succeeds. Use **Send a test** after you fix it.
- **\`exactly one of webhook, ntfy and smtp says where the alerts go\`.** Give one of the three.
- **\`webhook.url: an http:// or https:// URL\`** or **\`ntfy.url: the topic's URL: https://ntfy.sh/my-topic\`.** The URL must start with \`http://\` or \`https://\`.
- **\`smtp.server: host:port, e.g. mail.example.com:587\`.** Give the port.
- **\`smtp.username: a login needs both a username and a secret holding its password\`.** Give both, or neither.
- **\`kinds[N]: an alert's kind: ...\`.** The message lists every kind there is; use one of them.
- **Nothing arrives, and the state is \`ready\`.** The receiver may not choose those alerts: check **Chooses** against the alert's severity, namespace and kind.
`,S=`---
title: Configs
summary: Keep configuration files and settings in the cluster and hand them to containers as read-only files or environment variables.
pages: /k/Config, /k/Config/*
order: 20
related: config/secrets, cluster/plugins, apps/services, create/apply
---
A Config holds one value: a configuration file, a setting, a short script. Containers get it as a read-only file or as an environment variable. A Config belongs to one namespace, and only containers of that namespace can use it.

A Config works as a [Secret](/docs/config/secrets) does, but anyone with the \`view\` role can read it. Put passwords and keys in Secrets, not Configs.

The console also keeps two things of its own as Configs:

- **Notes.** A note written on an object's page is a Config labelled \`legion.note: <Kind>/<name>\`.
- **Plugins.** A Config labelled \`legion.console-plugin: page\` is a page added to the console. See [Plugins](/docs/cluster/plugins).

## Opening it

- In the side bar, open **Configuration and access** and choose **Configs**.
- Or press Ctrl+K and type \`Configs\`.
- To open one Config, select its name in the list. Its page is \`/k/Config/<namespace>/<name>\`.

The list follows the namespace chosen at the top of the page.

## What it shows

### The list

| Column | What it is |
|---|---|
| **Name** | The Config's name. Select it to open its page. |
| **Namespace** | The namespace it belongs to. |

The count beside the filter says how many rows pass the filter, out of all listed. The list is live.

### A Config's page

- **Details**: the version and generation, the UID and the labels. For a note, **A note on** links to the object the note is about.
- **YAML**: the whole object. The value is in \`spec.data\`, base64-encoded.

## Tasks

### How to create a Config

1. Open [Apply YAML](/apply), or select **Write one** on an empty list.
2. Write the Config, with the value as \`text\` (or \`data\` in base64):

\`\`\`yaml
apiVersion: legion/v1
kind: Config
metadata:
  name: nginx-conf
  namespace: shop
spec:
  text: |
    server {
      listen 80;
      root /usr/local/www;
    }
\`\`\`

3. Apply it.

A value may be at most 500 KiB. Exactly one of \`text\` and \`data\` must be set. Legion stores it as \`data\`.

### How to use a Config in a container

\`\`\`yaml
containers:
  - name: web
    image: ghcr.io/example/web:1.0
    configs:
      - name: nginx-conf
        target: /usr/local/etc/nginx/nginx.conf
    env:
      - name: GREETING
        config: greeting
\`\`\`

Without \`target\`, the file is at \`/run/configs/<name>\`. It is mounted read-only.

### How to change a Config

1. Open the Config's page and select **Edit YAML**.
2. Change the value and apply.

The change is written only over the version you opened. Running tasks keep the file they started with until they are replaced: restart the Service to give them the new value. See [Services](/docs/apps/services).

### How to add a note to an object

Notes are written on the object's own page, not here:

1. Open the object (a Service, a Node, a Volume).
2. On **Details**, select **Add a note**.
3. Write it in Markdown, check **Preview**, and select **Save note**.

The note is kept as the Config \`note-<kind>-<name>\` in the object's namespace, or in \`default\` for a Node. It is listed here like any other Config.

### How to add or remove a label, find or delete Configs

These work as for every list. See [Secrets](/docs/config/secrets#tasks) for the filter, the labels and deleting several rows at once.

## Permissions

| Role in the namespace | What you can do |
|---|---|
| \`view\` | List and read Configs. |
| \`edit\` | Also create, change and delete them, and write notes. |
| \`admin\` | As \`edit\`. |

The cluster admin may do everything. See [Access and roles](/docs/config/access).

## Troubleshooting

- **The buttons are disabled with \`Read only: your role in NS is view\`.** You may read Configs there but not change them.
- **spec: set exactly one of data and text**, **\`spec.data: not valid base64\`**, or a size above 512000 bytes: as for [Secrets](/docs/config/secrets#troubleshooting).
- **A Config you did not write appears in the list.** It may be a note (label \`legion.note\`) or a plugin's page (label \`legion.console-plugin\`). Deleting it removes the note or the plugin.
`,C=`---
title: Image policies
summary: Run images from chosen repositories only when they carry a good cosign signature, and optionally signed attestations such as an SBOM.
pages: /k/ImagePolicy, /k/ImagePolicy/*
order: 50
related: storage/images, apps/services, storage/builds
---
An ImagePolicy says that images from some repositories run only with a good signature: one made as \`cosign sign --key\` makes it, by one of the policy's public keys. It can also require attestations signed by those keys, such as an SPDX SBOM or SLSA provenance.

ImagePolicies are cluster-scoped. Every policy whose patterns match an image must be met.

## Opening it

- In the side bar, open **Cluster** and choose **ImagePolicies**. The section is shown only to the cluster admin.
- Or press Ctrl+K and type \`ImagePolicies\`.
- To open one, select its name. Its page is \`/k/ImagePolicy/_/<name>\`.

## What it shows

### The list

| Column | What it is |
|---|---|
| **Name** | The policy's name. |
| **Images** | Its repository patterns. |
| **Keys** | How many public keys it trusts. |
| **Mode** | \`enforce\` (the default) or \`warn\`. |
| **Attestations** | The attestation types each image must also carry, as URIs without \`https://\`. |

### A policy's page

**Details** shows the same fields, the version, UID, labels and notes. **YAML** shows the whole object, keys included.

## The spec

\`\`\`yaml
apiVersion: legion/v1
kind: ImagePolicy
metadata:
  name: our-images
spec:
  images:
    - ghcr.io/example/**
    - registry.example.org:5000/shop/*
  keys:
    - |
      -----BEGIN PUBLIC KEY-----
      MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE...
      -----END PUBLIC KEY-----
  mode: enforce
  attestations: [spdx]
\`\`\`

| Field | What it is |
|---|---|
| \`images\` | Repository patterns: \`registry[:port]/path\`. \`*\` matches within one path segment; \`**\` matches any number of whole segments, none included. A pattern starts with a registry and holds no tag or digest. Docker Hub images are matched as \`docker.io/library/NAME\`. |
| \`keys\` | ECDSA P-256 public keys, PEM (\`-----BEGIN PUBLIC KEY-----\`), as \`cosign generate-key-pair\` makes them. At least one. |
| \`mode\` | \`enforce\`: a pod whose image has no good signature gets no tasks. \`warn\`: it runs, and its owner's status says what was found. |
| \`attestations\` | Predicate types each image must also carry, signed by one of the keys (\`cosign attest --key\`): \`spdx\`, \`cyclonedx\`, \`slsaprovenance\`, \`slsaprovenance1\`, \`vuln\`, or an \`https://\` URI. |

## What happens to a workload

The leader checks each image a policy covers as it resolves the pod, against the exact digest that will run:

- **A good signature** is recorded with the Service's resolved images (\`status.images.verified\`). Scaling, restarts and replacements reuse it.
- **Under \`enforce\`**, an image unsigned, badly signed, or whose signatures cannot be read (the registry down) holds the pod with no tasks. The Service's status says which image and why. An update waits with its old tasks still running. The check is tried again every 30 s, so a signature added later is found.
- **Under \`warn\`**, the pod runs, and the status says what was found.

A signature names the repository it was made for: an image copied to a mirror under another name fails the check.

The [Images](/docs/storage/images) page's registry search shows \`verified signature\` or \`unsigned / no matching ImagePolicy\` for an image it inspects.

## Tasks

### How to add a policy

1. Make a key pair with \`cosign generate-key-pair\`, and sign your images with \`cosign sign --key cosign.key IMAGE@DIGEST\`.
2. Open [Apply YAML](/apply) and write the policy with the public key, \`cosign.pub\`.
3. Apply it. Start with \`mode: warn\` to see what would be held, then change it to \`enforce\`.

### How to change or remove a policy

- To change it, open its page, select **Edit YAML**, change it and apply.
- To remove it, select **Delete** on its page and confirm. Images it covered then run without the check.

## Permissions

Only the cluster admin may list, read, create, change or delete ImagePolicies. A user may not read them (\`they are cluster-scoped\`), but sees on their Service why an image is held.

## Troubleshooting

- **\`"PATTERN" does not start with a registry (a host such as ghcr.io or registry.lab:5000)\`.** Begin the pattern with the registry host.
- **bad segment ...** The message goes on: a repository's lowercase name, \`*\` or \`**\`; no tag or digest. Remove the tag or digest, and use lowercase.
- **\`a policy names at least one pattern\`** or **\`a policy names at least one key\`.** \`images\` and \`keys\` may not be empty.
- **\`not a PEM public key (-----BEGIN PUBLIC KEY-----)\`.** Paste the public key, not the private one.
- **\`spdx, cyclonedx, slsaprovenance, slsaprovenance1, vuln or an https:// URI\`.** An attestation type was not one of these.
- **A Service has no tasks after a policy was added.** Its image has no good signature by the policy's keys. Read the Service's status, sign the image, or set the policy to \`warn\` while you do.
`,w=`---
title: Namespaces
summary: Divide the cluster into namespaces, each with its own objects, access, network isolation, quota and allowed jail loosenings.
pages: /k/Namespace, /k/Namespace/*
order: 30
related: config/quotas, config/access, network/network-policies
---
A namespace groups a team's or an application's objects: its Services, Jobs, Volumes, Secrets, Configs, Routes, NetworkPolicies and RoleBindings. Names are unique within a namespace, rights are given per namespace, and a namespace's tasks are by default reachable only from its own tasks.

A \`Namespace\` object holds what applies to the whole namespace:

- **Isolation**: which tasks may reach its tasks without a NetworkPolicy.
- **Quota**: how much its tasks and Volumes may take. See [Quotas](/docs/config/quotas).
- **Security**: which loosenings of the jail its containers may use.

Namespaces are cluster-scoped, so only the cluster admin creates, changes or deletes them. The namespace \`legion-system\` is reserved for Legion and never listed.

## Opening it

- In the side bar, open **Cluster** and choose **Namespaces**. The **Cluster** section is shown only to the cluster admin.
- Or press Ctrl+K and type \`Namespaces\`.
- To open one, select its name. Its page is \`/k/Namespace/_/<name>\`.

The namespace picker at the top of every page is not this list: it chooses which namespace the console shows. For the admin it lists the Namespace objects; for a user it lists the namespaces where they have a role. **All I can see** shows every one of them at once.

> **Tip:** The side bar's **Namespaces** switch shows the cluster as a tree, by namespace.

## What it shows

### The list

| Column | What it is |
|---|---|
| **Name** | The namespace. Select it to open its page. |

There is no namespace column: Namespaces are cluster-scoped.

### A Namespace's page

| View | What it shows |
|---|---|
| **Details** | Version and generation, UID, labels, and notes written on it. |
| **Quota** | Each resource its quota limits, with a bar and \`used of limit (percent)\`. See [Quotas](/docs/config/quotas). |
| **YAML** | The whole object, with its spec. |

## The spec

\`\`\`yaml
apiVersion: legion/v1
kind: Namespace
metadata:
  name: shop
spec:
  isolation: namespace        # namespace (the default), open or locked
  quota:
    cpu: "4"
    memory: 8Gi
    tasks: 20
    volumes: 5
    storage: 100Gi
  security:
    allow: [sysvipc]
\`\`\`

### Isolation

| Value | Which tasks may reach this namespace's tasks without a policy |
|---|---|
| \`namespace\` | Tasks of the same namespace. The default. |
| \`open\` | Every task in the cluster. |
| \`locked\` | None: only what NetworkPolicies allow. |

The nodes themselves (probes, published ports) always may. See [Network policies](/docs/network/network-policies).

### Security

\`security.allow\` lists what the namespace's containers may loosen in their jails. A Service asking for something its namespace does not allow is refused, and says why.

| Value | Allows |
|---|---|
| \`rawSockets\` | Raw sockets (ping, some network tools). |
| \`chflags\` | Changing file flags. |
| \`mlock\` | Locking memory. |
| \`sysvipc\` | System V IPC (needed by some databases). |
| \`securelevel\` | A \`securelevel\` below 2. |
| \`enforceStatfs\` | \`enforceStatfs: 1\`. |
| \`vm\` | bhyve virtual machines. bhyve runs on the host, outside any jail. |
| \`nfsVolumes\` | Volumes the host mounts over NFS. |
| \`iscsiVolumes\` | Volumes the host mounts from an iSCSI LUN. |
| \`pluginVolumes\` | Volumes an operator's plugin makes. |

> **Note:** VM pods need \`vm\` in their namespace's \`security.allow\`. A Service with a VM container is refused until its namespace allows it; VM tasks already running carry on.

## Tasks

### How to create a namespace

1. Open [Apply YAML](/apply).
2. Write the Namespace, as above. A bare one needs only its name:

\`\`\`yaml
apiVersion: legion/v1
kind: Namespace
metadata:
  name: shop
\`\`\`

3. Apply it.

Then give people access with RoleBindings in it. See [Access and roles](/docs/config/access).

### How to set or change a quota, isolation or security

1. Open the Namespace's page and select **Edit YAML**.
2. Change \`spec.quota\`, \`spec.isolation\` or \`spec.security\` and apply.

A tighter quota or security setting holds for what comes next. The **Quota** view shows the new limits at once.

### How to delete a namespace

A namespace is deleted only when it holds nothing. Holding anything, **Delete** is refused with what it holds, for example \`namespace shop holds 3 Services, 2 Volumes and 1 Secret\`: deleted alone, its Services would run on without its quota, isolation and allowances.

An empty namespace:

1. Open its page and select **Delete**.
2. Type the namespace's name to go on.

A namespace with everything in it:

1. Open its page and select **Delete with everything in it**.
2. The confirmation lists what goes, by kind with the names, and says which Volumes' data is destroyed. Type the namespace's name and choose **Delete everything**.
3. Legion deletes its CronJobs, Jobs and Services first, so nothing uses its data any more; then its Routes, NetworkPolicies, Builds, Configs, Secrets and RoleBindings; then its Volumes, once their tasks have gone and their nodes have let go of them; then the namespace. It shows under way in the workbench's **Activity**, and the page waits for it: a minute or two with running tasks.

If something cannot be deleted (a Volume still held after ten minutes), it stops and says what is left; select it again once that is dealt with. Volume replicas and backups already sent to a backup target stay.

With the CLI: \`legion delete namespace shop --with-contents\` lists what goes and asks for the name typed (\`--yes\` to skip).

To delete several empty namespaces, choose their rows in the list and select **Delete**; the confirmation asks for their names typed.

> **Important:** Deleting cannot be undone. A Volume's data goes with it, unless it was backed up or replicated elsewhere.

### How to add a label or a note

On **Details**, add a label with **New label** (\`key=value\`) and **Add**, or write a note with **Add a note**.

## Permissions

Only the cluster admin may list, read, create, change or delete Namespace objects. A user who opens \`/k/Namespace\` is refused (\`user NAME may not read Namespaces: they are cluster-scoped\`). A user still works in the namespaces where they have a role, through the namespace picker.

## Troubleshooting

- **\`Read only: only an admin changes what is cluster-wide.\`** Only the cluster admin changes Namespaces.
- **\`namespace legion-system is reserved for Legion\`.** Choose another name.
- **A Service is refused for its namespace's security.** Add what it asks for to the Namespace's \`security.allow\`, or change the Service not to need it.
- **A task stays pending, held by the quota.** See [Quotas](/docs/config/quotas#troubleshooting).
`,T=`---
title: Quotas
summary: Limit how much CPU, memory, tasks, Volumes and storage a namespace may take, and see how much of it is used.
order: 70
related: config/namespaces, observe/overview, apps/tasks
---
A quota limits what one namespace may take from the cluster. It is set on the [Namespace](/docs/config/namespaces), so only the cluster admin sets it. A namespace without a quota is not limited.

The console shows quotas in two places:

- The **Quota** view of a Namespace's page, for that namespace.
- The **Quotas** section of the [Overview](/), for the namespace chosen at the top, or every namespace you can see.

## What a quota limits

| Resource | What counts | Shown as |
|---|---|---|
| \`cpu\` | The CPU requests of the namespace's placed tasks, in all. | cores, for example \`1.50 cores\` |
| \`memory\` | The memory requests of its placed tasks, in all. | Gi |
| \`tasks\` | Tasks placed on nodes at once. | a count |
| \`volumes\` | Volumes it holds. | a count |
| \`storage\` | The sizes of its Volumes, in all. | Gi |

Only the resources the quota names are limited and shown.

\`\`\`yaml
apiVersion: legion/v1
kind: Namespace
metadata:
  name: shop
spec:
  quota:
    cpu: "4"          # or 4000m
    memory: 8Gi
    tasks: 20
    volumes: 5
    storage: 100Gi
\`\`\`

Snapshots count against a Volume's size, and so against \`storage\` through it.

## What happens at the limit

- **Admission** refuses a Service or Volume whose desired state would take the namespace over its quota, saying which limit, for example \`cpu 4500m of 4\`.
- **The scheduler** holds a task that would take the namespace over. The task waits, pending, until there is room.

## What it shows

Each limited resource is one row:

| Part | What it is |
|---|---|
| Name | The resource: \`cpu\`, \`memory\`, \`tasks\`, \`volumes\` or \`storage\`. |
| Bar | How much of the limit is used. Amber from 75 %, red from 90 %. |
| Figures | \`used of limit (percent)\`, so the bar is never read alone. |

On the Overview, each namespace's rows come under its name, which links to its Namespace page.

The figures are fetched again half a second after any task or Volume of the namespace changes, so they follow tasks being placed and ending.

## Tasks

### How to set a quota

1. Open the Namespace: **Cluster**, **Namespaces**, then its name.
2. Select **Edit YAML**.
3. Add or change \`spec.quota\` and apply.
4. Open the **Quota** view to see the new limits against what is used.

### How to remove a limit

Remove its line from \`spec.quota\` and apply. Remove the whole \`quota\` to lift every limit.

### How to see quotas from the command line

\`\`\`sh
legion quota            # every namespace you may read
legion quota -n shop
\`\`\`

## Permissions

- Anyone with a role in a namespace sees its quota and use, on the Overview.
- Only the cluster admin sets quotas, as they are part of the Namespace.

## Troubleshooting

- **\`NAMESPACE has no quota.\`** The Namespace sets none. Nothing in it is limited.
- **\`No namespace you can see has a quota.\`** None of the namespaces you may read sets one.
- **A task stays pending though nodes have room.** Its namespace may be at its quota: open the namespace's **Quota** view, then lower what its Services request, scale one down, or raise the limit.
- **A Service or Volume is refused with a resource \`of\` a limit.** The new desired state would go over the quota. Ask the cluster admin to raise it, or ask for less.
`,E="---\ntitle: Secrets\nsummary: Keep passwords, keys and tokens in the cluster and hand them to containers as read-only files or environment variables.\npages: /k/Secret, /k/Secret/*\norder: 10\nrelated: config/configs, config/access, apps/services, create/apply\n---\nA Secret holds one opaque value: a password, a private key, a token, a registry login. Containers get it as a read-only file or as an environment variable. A Secret belongs to one namespace, and only containers of that namespace can use it.\n\nA Secret is like a [Config](/docs/config/configs) in every way but one: reading a Secret takes the `edit` role, while reading a Config takes only `view`.\n\n## Opening it\n\n- In the side bar, open **Configuration and access** and choose **Secrets**.\n- Or press Ctrl+K and type `Secrets`.\n- To open one Secret, select its name in the list. Its page is `/k/Secret/<namespace>/<name>`.\n\nThe list follows the namespace chosen at the top of the page. With **All I can see**, it lists the Secrets of every namespace where you may read them.\n\n## What it shows\n\n### The list\n\n| Column | What it is |\n|---|---|\n| **Name** | The Secret's name. Select it to open the Secret's page. |\n| **Namespace** | The namespace it belongs to. |\n| **Source** | `static`, or the external provider (`vault`, `aws`, `s3`, `age`). |\n| **State** | For external Secrets: `synced`, `pending`, or `error`. |\n| **Last sync** | When the leader last synced the value from its source. | The count beside the filter (for example `3 of 3, live`) says how many rows pass the filter. The list is live: a Secret made or deleted elsewhere appears or goes at once.\n\n\n\n### A Secret's page\n\nThe page has two views:\n\n- **Details**: the version (the store's version of the last write, and the generation, which counts changes to the spec), the UID, and the labels.\n- **YAML**: the whole object, as `legion get secret NAME -o yaml` prints it.\n\n> **Important:** The value is stored base64-encoded in `spec.data`, not encrypted on the page. The YAML view shows it to anyone who may read Secrets in the namespace. Base64 is an encoding, not protection.\n\nSecrets have no notes section on their page, unlike most kinds.\n\n## Tasks\n\n### How to create a Secret\n\n1. Open [Apply YAML](/apply). An empty list's **Write one** link opens it too.\n2. Write the Secret. Give the value as `text`, or as `data` in base64 for binary values:\n\n```yaml\napiVersion: legion/v1\nkind: Secret\nmetadata:\n  name: db-password\n  namespace: shop\nspec:\n  text: change-me\n```\n\n3. Apply it. Legion stores the value as `data` (base64) whichever way it was given.\n\nA value may be at most 500 KiB. Exactly one of `text` and `data` must be set.\n\nThe Images page can also save a registry login as a Secret (**Save GHCR / Registry Credentials Secret**). See [Images](/docs/storage/images).\n\n### How to use a Secret in a container\n\nName it in the container's `secrets` to get it as a file, or in an `env` entry to get it as a variable:\n\n```yaml\ncontainers:\n  - name: app\n    image: ghcr.io/example/app:1.0\n    secrets:\n      - name: db-password            # at /run/secrets/db-password\n      - name: tls-key\n        target: /usr/local/etc/app/key.pem\n    env:\n      - name: DB_PASSWORD\n        secret: db-password\n```\n\nThe file is mounted read-only. Without `target`, it is at `/run/secrets/<name>`.\n\n### How to change a Secret\n\n1. Open the Secret's page.\n2. Select **Edit YAML**. The editor opens with the Secret as it is stored.\n3. Change `data`, or replace it with `text`, and apply.\n\nThe change is written only over the version you opened. If someone changed the Secret meanwhile, nothing is written and you are told.\n\nA running task keeps the value it started with. The node reads Secrets once, as a pod starts, so restart the Service—or set `spec.update.rollOnDataChange: true` on the Service to roll tasks automatically whenever a referenced Config or Secret changes. On the node, the files are kept on a memory file system of the task's own, never on disk.\n\n### External and `age`-encrypted Secrets\n\nInstead of storing static plaintext in `spec.text` or `spec.data`, a Secret can set `spec.external` so the Raft leader keeps `spec.data` synced from an upstream provider or decrypts an `age` v1 ciphertext committed in Git:\n\n- **Vault / OpenBao** (`spec.external.vault`): `addr`, `path`, optional `key`, `authSecret`, optional `namespace` and `caSecret`.\n- **AWS Secrets Manager** (`spec.external.aws`): `region`, `secretId`, optional `key`, `versionStage`, `authSecret`, optional `endpoint`.\n- **S3-compatible object** (`spec.external.s3`): cluster `BackupTarget` via `target` (requires `BackupTarget` read RBAC) or inline `endpoint`/`bucket`/`authSecret`, plus object `key`.\n- **`age` decryption** (`spec.external.age`): `keySecret` (same-namespace Secret holding the X25519 private key) and `ciphertext` (ASCII-armored or base64 binary).\n\nUse `legion secret age-keygen`, `legion secret encrypt --recipient age1... --name NAME -n NS --key-secret KEY`, and `legion secret sync NAME [-n NS] [--wait]` (or **Sync now** on the Secret's page) to manage them. If a remote provider is unreachable, Legion retains the last successfully synced value, raises the `external-secret-sync-failed` alert, and retries with exponential backoff.\n\n### How to add or remove a label\n\nOn the **Details** view, type `key=value` in the **New label** field and select **Add**. Select **×** beside a label to remove it. Each label links to the list of Secrets that carry it.\n\n### How to delete Secrets\n\n- One Secret: on its page, select **Delete** and confirm.\n- Several: in the list, select the check box of each row (or the one in the header for every row shown), then select **Delete** in the toolbar. The confirmation names each one.\n\n### How to find Secrets\n\nType in the filter box above the list:\n\n- A word matches names (and `namespace/name`).\n- `key=value` matches a label, `key!=value` its absence or another value, and `!key` objects without that label.\n\nAll terms must hold. The filter is kept in the page's address, so a reload or a shared link keeps it.\n\n## Permissions\n\n| Role in the namespace | What you can do |\n|---|---|\n| `view` | Nothing: Secrets are not listed, and opening one is refused. |\n| `edit` | List, read, create, change and delete Secrets. |\n| `admin` | As `edit`. |\n\nThe cluster admin may do everything. See [Access and roles](/docs/config/access).\n\n## Troubleshooting\n\n- **Secrets in some namespaces are not shown.** Reading Secrets takes `edit`. Where you have only `view`, the list says so and names those namespaces.\n- **`user NAME has role view in namespace NS; to read Secrets takes edit`.** You chose a namespace where you have `view`. Ask a namespace admin for `edit`.\n- **The buttons are disabled with `Read only: ...`.** Your role does not let you change objects there. The reason is the text after `Read only:`.\n- **spec: set exactly one of data and text.** The Secret gave both, or neither.\n- **`spec.data: not valid base64`.** Encode the value with `base64`, or give it as `text`.\n- **`spec: N bytes is above the 512000-byte limit`.** The value is larger than 500 KiB.\n- **`namespace legion-system is reserved for Legion`.** Legion keeps its own Secrets (console sessions, settings, join tokens) there. Choose another namespace.\n",D="---\ntitle: Workload identities\nsummary: Give pods short-lived, auto-rotated SPIFFE X.509 certificates and optional OIDC JWTs on tmpfs for pod-to-pod mTLS, Legion API RBAC, and external federation.\npages: /k/Service/*, /k/Job/*, /k/CronJob/*\norder: 45\nrelated: config/access, config/secrets, storage/images, network/network-policies\n---\nA pod can opt in to a **workload identity**: a short-lived X.509 client/server certificate signed by the cluster CA (and optionally a signed ES256 OIDC JWT), generated per pod on the node agent and rotated automatically before expiry without restarting containers.\n\nPrivate keys live only in the pod's private `0700` `tmpfs` and never touch ZFS disk.\n\n## Enabling workload identity\n\nAdd `identity` under `spec.pod` (or `spec.template.pod` for a CronJob):\n\n```yaml\napiVersion: legion/v1\nkind: Service\nmetadata:\n  name: api\n  namespace: shop\nspec:\n  replicas: 2\n  pod:\n    identity:\n      enabled: true\n      ttl: 24h            # optional; 1m .. 168h (default 24h)\n      mountPath: /var/run/legion/identity\n      token: true         # optional; also write signed OIDC JWT\n      audiences:          # optional; defaults to the cluster OIDC issuer\n        - https://vault.example\n    containers:\n      - name: app\n        image: registry.example/api:1\n```\n\n## Mounted files and environment variables\n\nEvery init and app container receives `<mountPath>` mounted read-only:\n\n| File | Contents |\n|---|---|\n| `cert.pem` | Short-lived leaf X.509 certificate with SPIFFE URI SAN and service DNS SANs. |\n| `key.pem` | Private key generated on the node agent (never leaves RAM). |\n| `ca.pem` | Cluster CA trust bundle (includes both CAs during CA rotation). |\n| `bundle.pem` | Combined PEM (`cert.pem` + `key.pem` + `ca.pem`) usable directly by `legion`. |\n| `spiffe-id` | The workload's SPIFFE ID (e.g. `spiffe://legion.local/ns/shop/svc/api`). |\n| `token` | Signed ES256 OIDC JWT (present only when `token: true`). |\n\nThe agent also injects default environment variables (unless already set on the container): `LEGION_IDENTITY_DIR`, `LEGION_IDENTITY` (`<mountPath>/bundle.pem`), `LEGION_SPIFFE_ID`, and `LEGION_SERVER`.\n\n## Auto-rotation without restarts\n\nThe node agent rotates the keypair, certificate, and JWT at two-thirds of `ttl`, and immediately whenever the cluster CA rotates. Files are updated via an atomic `..data` symlink swap inside the mounted directory so running processes observe rotated credentials with no gap and no container restart.\n\n## Access control (RBAC)\n\nA workload certificate carries zero Legion API or built-in cluster registry rights by default. Grant rights in a namespace with a [RoleBinding](/docs/config/access) naming the workload:\n\n- **Service**: `service:<namespace>/<service>` (SPIFFE ID `spiffe://<trust-domain>/ns/<namespace>/svc/<service>`)\n- **Job**: `job:<namespace>/<job>` (SPIFFE ID `spiffe://<trust-domain>/ns/<namespace>/job/<job>`)\n- **CronJob**: `cronjob:<namespace>/<cronjob>` (SPIFFE ID `spiffe://<trust-domain>/ns/<namespace>/cronjob/<cronjob>`)\n\n```yaml\napiVersion: legion/v1\nkind: RoleBinding\nmetadata:\n  name: api-reader\n  namespace: shop\nspec:\n  user: service:shop/api\n  role: view\n```\n\nDeleting or changing the RoleBinding takes effect immediately for both the Legion API and the built-in cluster OCI registry. Workloads can never access cluster-wide objects or sign in to the web console.\n\n## OIDC discovery and federation\n\nWhen the HTTPS console gateway is enabled, managers serve unauthenticated read-only OIDC metadata for workload JWTs:\n\n- `GET /.well-known/openid-configuration`\n- `GET /.well-known/jwks.json`\n\nExternal systems (Vault, AWS STS, GCP Workload Identity, custom services) can verify the mounted `token` file against those endpoints. Set `--trust-domain` on `legion daemon` to change the SPIFFE trust domain from `legion.local`.\n",O=`---
title: Apply YAML
summary: Write, paste or edit objects as YAML, see the server's diff of what would change, and apply them.
pages: /apply
order: 50
related: create/deploy, create/import, apps/resources, apps/services
---
Apply YAML takes one or more objects as \`legion apply\` takes them, any kind the API knows, and applies them. Before you apply, it shows what the server would store, as a unified diff against what is stored now, so you see each change before it is made. The same page edits one object that is there: **Edit YAML** on any object's page opens it here.

## Opening it

- In the side bar, choose **Create** > **Apply YAML**. The address is \`/apply\`.
- On an object's page, choose **Edit YAML**. The page opens on \`/apply?kind=<Kind>&namespace=<ns>&name=<name>\`, filled with that object's manifest.
- On an empty list of Jobs, CronJobs, Volumes, Secrets, Configs, Routes or NetworkPolicies, choose **Write one**.
- Drop a \`.yaml\`, \`.yml\` or \`.json\` file anywhere in the console, away from a field that takes files. It opens here. (A file named like \`compose.yaml\` or \`docker-compose.yml\` opens on [Import compose](/docs/create/import) instead.)

## What it shows

The heading is **Apply YAML**, or **Edit** and the object's kind and name (a link to its page) when you edit one.

| Element | What it is |
|---|---|
| **Insert starter:** | Buttons that fill the editor with an example: **Service**, **ZFS Volume** and **GHCR Build**, in the namespace chosen at the top of the console (or \`default\`). Not shown when you edit an object. |
| Editor | The YAML. Objects are separated by \`---\`. Drop a text file on it to read the file in. |
| **Show changes** | Asks the server what applying would do (a dry run). |
| **Apply** | Applies the YAML. |
| **Live dry-run diff** | Ticked (the default), the preview is asked for again about half a second after you stop typing. |
| Preview | **Dry-run preview** after a dry run, **Apply result** after an apply. |

The preview lists each object by its key, \`Kind/namespace/name\`, with what happened or would happen to it:

| Result | Meaning |
|---|---|
| \`created\` | The object is new. |
| \`updated\` | The object was there and changes. |
| \`unchanged\` | The object is there as written. |

After a dry run it says \`would be {result}\`; after an apply, \`{result}, version {version}\`. Under each is the diff, lines added in green and removed in red, or \`No manifest changes.\`

When you edit an object, the line under the heading says \`Applied only over version {version}: if it changes meanwhile, nothing is written.\`

### The starters

\`\`\`yaml
apiVersion: legion/v1
kind: Service
metadata:
  name: web
  namespace: default
spec:
  replicas: 2
  pod:
    containers:
      - name: web
        image: ghcr.io/daemonless/nginx:latest
        ports:
          - name: http
            containerPort: 80
\`\`\`

The **ZFS Volume** starter is a 10Gi Volume named \`pgdata\`. The **GHCR Build** starter is a Build of an inline Containerfile, pushed to \`ghcr.io/your-org/jail-app:v1\`; change the image to a repository you can push to. See [Builder](/docs/create/builder).

## Tasks

### How to apply objects

1. Open **Create** > **Apply YAML**.
2. Paste or write the objects, or choose a starter. Give each its \`apiVersion: legion/v1\`, \`kind\`, \`metadata\` (\`name\`, and \`namespace\` for kinds in one) and \`spec\`.
3. Read the preview. With **Live dry-run diff** ticked it follows your typing; else choose **Show changes**.
4. Choose **Apply**.

The server checks every object by the same rules as \`legion apply\`. If one is refused, the message names the field and why, for example \`spec.replicas: a global service runs one task per node and takes no replica count\`.

### How to edit an object

1. On the object's page, choose **Edit YAML**.
2. Change the YAML. The preview shows the diff against what is stored.
3. Choose **Apply**.

The change is written only over the version you opened. If someone changed the object since, nothing is written, and the page says \`It changed after you opened it; reload the page to edit what is stored now.\` Reload the page, make your change again on what is stored now, and apply.

### How to check YAML without applying it

1. Untick **Live dry-run diff** if you do not want a preview while you type.
2. Choose **Show changes**. Nothing is written.

### How to open a file

Drop the file on the editor, or anywhere in the console. Text files up to 2 MB are read into the editor.

## Permissions

To apply, you need the \`edit\` or \`admin\` role in at least one namespace, or to be the cluster admin. The server then checks each object against your role in its namespace. Cluster-wide kinds need the cluster admin. A user with only \`view\` roles sees \`Read only: your roles let you look, not change.\`, and the buttons are disabled.

## Troubleshooting

| What you see | What it means |
|---|---|
| \`Write or paste YAML on the left to preview the unified server diff before applying.\` | The editor is empty, or no preview has been asked for yet. |
| An error naming a field | The server refused the object. Change that field. |
| A message ending \`It changed after you opened it; reload the page to edit what is stored now.\` | Someone changed the object while you edited it. Reload. |
| A permission error for one object | Your role does not let you write in that object's namespace. |
| The preview does not change as you type | **Live dry-run diff** is unticked, or the YAML is what you last applied. Choose **Show changes**. |
`,te=`---
title: Apps
summary: Pick a ready-to-deploy FreeBSD application from the daemonless catalog and deploy it as a stack.
pages: /apps
order: 20
related: create/import, apps/stacks, create/templates, storage/images
---
The Apps page lists FreeBSD applications from the daemonless catalog, ready to deploy as a [stack](/docs/apps/stacks). Each app is a compose file of FreeBSD-native OCI images, with what it asks for (its variables) described. Choosing an app opens it on [Import compose](/docs/create/import) with its variables filled in, so you look it over before anything is deployed.

The catalog is read from \`https://catalog.daemonless.io/v1/daemonless\` by the manager each time the page opens. Nothing of it is bundled with Legion or kept.

## Opening it

- In the side bar, choose **Create** > **Apps**. The address is \`/apps\`.

## What it shows

| Element | What it is |
|---|---|
| Search box | **Search by name or what it does…**: narrows the apps to those whose id, name, category or description hold every word typed. |
| Category buttons | **All**, then one button per category in the catalog. Choose one to show only its apps. |
| Count | How many apps are shown, of how many. |
| App cards | One per app, sorted by name, 24 to a page. |
| Pager | Under the cards when there are more than 24. |

Each card shows:

| Part | What it is |
|---|---|
| Badge and name | The app's first letter and its name. |
| Category and version | The app's category in the catalog, and its version when the catalog gives one. |
| Description | What the app does. |
| **Its site** | The app's own web site, in a new tab, when the catalog gives one. |
| **Deploy** | Opens the app on [Import compose](/import). |

## Tasks

### How to find an app

1. Open **Create** > **Apps**.
2. Type part of its name or what it does in the search box.
3. Or choose a category.

### How to deploy an app

1. Choose **Deploy** on the app's card.
2. [Import compose](/import) opens with the app's compose file, the stack named as the app, and each variable filled in with its default. A secret the app asks for (a password, a key) was made up for you.
3. Note any secret before you deploy. A new visit to the page makes up another.
4. Change **Namespace** if you want another than the stack's name, and change any variables.
5. Choose **Show changes**, then **Deploy**.

The app's data goes on the Volumes its compose file names. Removing the stack later keeps them.

## Permissions

Any signed-in user can see the catalog. To deploy an app, you need the \`edit\` or \`admin\` role in the namespace it goes to, or to be the cluster admin. See [Import compose](/docs/create/import#permissions).

## Troubleshooting

| What you see | What it means |
|---|---|
| \`Reading the catalog…\` | The manager is fetching the catalog. |
| \`The catalog could not be read: {why}\` | The manager could not fetch or read \`catalog.json\`, for example as it has no access to the internet. The catalog is read by the manager, not by your browser. |
| \`Nothing matches.\` | No app holds every word of the search in the category chosen. Choose **All** or change the search. |
`,k=`---
title: Builder
summary: Build a jail or VM image on a builder node from Git or a Containerfile, push it, sign it, roll it out, or launch a bhyve VM Service.
pages: /build
order: 60
related: storage/builds, storage/images, apps/services, config/secrets, config/image-policies
---
The Builder is a four-step wizard. It makes a \`Build\` object: an image built with \`legion local\` on a builder node, pushed to a registry, optionally signed, and, if you choose a Service, rolled out to it pinned to the digest pushed. A Build runs once; building again is another Build. The wizard can also launch a bhyve VM Service from a VM image that is there.

Builds run only on nodes the operator labels \`legion.builder\`. See [Builds](/docs/storage/builds) for the list of builds.

## Opening it

- In the side bar, choose **Create** > **Builder**. The address is \`/build\`. The heading is **Builder Wizard**.
- On a Service's page, choose **Build a new image**. The wizard opens for that Service (\`/build?namespace=<ns>&service=<name>\`), with the heading **Build a new image for {service}**. The push destination starts as the Service's image repository, and the image is rolled out to the Service once pushed.

## What it shows

The steps are buttons at the top. You can go back to any step; a later step opens only once the earlier ones are filled in.

### Step 1: Workload type

| Choice | What it is |
|---|---|
| **FreeBSD Jail Image** | Build an OCI jail image from Git source or a Containerfile, push it, and optionally roll out a Service. |
| **bhyve Virtual Machine** | Build a VM OCI image (\`/disk.img\`), or deploy a bhyve VM Service from one. |

### Step 2: Source

For a VM, first choose **Build VM OCI image** or **Deploy existing VM image**. Opened for a Service (its **Build a new image** button), the wizard only builds: it makes that Service a new image, and offers no deploy of another.

To build, choose the source type:

| Source | Fields |
|---|---|
| **Build from source (Git)** | **Git repository URL** (required), **Branch or tag** (empty: the default branch), **Subdirectory** (empty: the repository root). It is built from the Containerfile in that directory, which holds what it COPYs. |
| **Containerfile** | A Containerfile written in the box. It is built with nothing beside it. **Templates:** fill the box with a start: **Minimal runtime**, **FreeBSD pkg** (nginx from packages) and **Rust multi-stage** for a jail, **VM disk.img** for a VM. Drop a file on the box to read it in. |

To deploy a VM image, give the **Service name** and the **VM OCI image** (containing \`/disk.img\`). The page shows the CLI command that packages a local disk or root directory into such an image:

\`\`\`
legion build vm -t localhost/myvm:1 --rootfs ./guest-root --size 512m
\`\`\`

### Step 3: Destination & signing

For a build:

| Field | What it is |
|---|---|
| **Namespace** | Where the Build is made. Not shown when the wizard was opened for a Service. |
| **Push to** | Where to push, \`registry/repository:tag\`. Required. |
| **The registry's login** | A Secret of the namespace with the registry's login (a Docker config, or a GHCR token). **none** for a registry that needs none. |
| **Signing key** | A Secret of the namespace with a P-256 private key. The image is signed with it (cosign), with SLSA provenance and an SPDX SBOM attested, as an [image policy](/docs/config/image-policies) can require. **none** to leave it unsigned. |
| **Roll out to Service** | A Service of the namespace to run the image once pushed, or **none (build and push only)**. Not shown when the wizard was opened for a Service. |
| **Container** | Which of the Service's containers runs the image, when it has more than one. |

For a VM Service: **Namespace**, **vCPUs** (1 to 64), **Memory** (such as \`512Mi\`) and **Boot loader**: **FreeBSD loader (bhyveload)** or **UEFI (cloud-init)**. FreeBSD's cloud-init disk images need UEFI; the **VM disk.img** template chooses it.

### Step 4: Review & launch

A summary of the choices: **Workload**, **Namespace**, and **Source**, **Push to** and **Rollout Service** for a build, or **Service**, **Image** and **Resources** for a VM. Then **Start Build** or **Deploy VM**.

## Tasks

### How to build an image from Git

1. Open **Create** > **Builder**.
2. Choose **FreeBSD Jail Image** and **Next: Source**.
3. Choose **Build from source (Git)**. Type the **Git repository URL**, and the branch and subdirectory if needed.
4. Choose **Next**.
5. Choose the **Namespace**. Type **Push to**, for example \`ghcr.io/owner/app:1\`. Choose **The registry's login** and, to sign it, a **Signing key**.
6. To run it at once, choose a Service in **Roll out to Service**.
7. Choose **Next: Review**, check the summary, and choose **Start Build**.

The console makes the Build, named after the Service (or \`build\`) and a time stamp, and opens its page on the **Log** tab.

### How to build from a Containerfile

1. On step 2, choose **Containerfile**.
2. Write it, or choose a template and change it.
3. Continue as for Git.

An inline Containerfile has no build context. If it COPYs or ADDs files from beside it, the page says so and will not go on: fetch them in a \`RUN\`, copy them from an earlier stage (\`COPY --from=\`), or build from a Git repository that holds them. \`ADD\` of an \`http://\`, \`https://\` or \`git://\` URL and heredocs are allowed.

### How to build a new image for a Service

1. On the Service's page, choose **Build a new image**.
2. Choose the source and fill in step 3. **Push to** starts with the Service's image repository; add the tag.
3. Choose **Start Build**.

Once the image is pushed, the Service's container runs it, pinned to the digest pushed. Follow the update on the Service's **Rollout** tab.

### How to build a VM image

1. On step 1, choose **bhyve Virtual Machine**. The Containerfile box gets the **VM disk.img** template: it fetches FreeBSD's cloud-init disk image, checks its SHA-256, and copies it to \`/disk.img\` in an image labelled \`legion.vm.image=true\`.
2. On step 2, keep **Build VM OCI image** and the source.
3. Fill in step 3 and choose **Start Build**.

### How to launch a VM Service

1. On step 1, choose **bhyve Virtual Machine**.
2. On step 2, choose **Deploy existing VM image**. Type the **Service name** and the **VM OCI image**.
3. On step 3, choose the **Namespace**, **vCPUs**, **Memory** and **Boot loader**.
4. Choose **Deploy VM**.

The console applies a Service of one replica with one container named \`vm\`, and opens the Service's page.

### How to follow a build

The Build's page opens on its **Log** tab after **Start Build**. The log is followed while the build runs.

| Line over the log | Meaning |
|---|---|
| \`Waiting for a builder node.\` | The Build is \`Pending\`: no builder node has taken it yet. |
| \`following\` | The build is running; new output shows as it comes. |
| \`The build succeeded.\` | It ended and the image was pushed. |
| \`The build failed: {message}\` | It ended with an error. |

Once a build has ended, the end of its log (the last 32 KiB) is kept in its status. To keep the log open while you go to other pages, choose **Keep build log open**.

## Permissions

To start a build or deploy a VM, you need the \`edit\` or \`admin\` role in the namespace, or to be the cluster admin. Without it, **Start Build** and **Deploy VM** are disabled and the reason shows beside them. The Secrets lists show the Secrets of the namespace chosen; you need to be able to list them.

## Troubleshooting

| What you see | What it means |
|---|---|
| **Next** disabled on step 2 | A required field is empty, or the Containerfile COPYs from a build context it does not have. |
| \`Choose a namespace\` beside the launch button | No namespace is chosen. Go back to step 3. |
| \`Waiting for a builder node.\` for long | No node is labelled \`legion.builder\`, or none is ready. Ask the operator to label one. |
| The build fails on push | **Push to** names a repository the login cannot write, or no login was chosen for a registry that needs one. |
| The Secrets lists are empty | The namespace has no Secrets, or you may not list them. Make one on [Secrets](/docs/config/secrets). |
| The VM does not get an address | A cloud-init disk needs **UEFI (cloud-init)**, which gives the guest its address. |
`,A=`---
title: Deploy from an image
summary: Make a jail or bhyve VM Service from an image with a form that writes its YAML as you fill it in.
pages: /deploy
order: 10
related: apps/services, create/apply, create/import, storage/images, storage/volumes, storage/volume-replicas
---
The Deploy page makes a Service from an image without writing YAML. You can deploy either a **FreeBSD/Linux jail container** or a **bhyve virtual machine** (\`container.vm\`). The YAML it becomes is shown beside the form as you type, and is what the console applies, as \`legion apply\` would. The form can also make a new Volume (\`volumeMode: filesystem\` for jails, or a ZFS \`zvol\` with \`volumeMode: block\` for bhyve VMs) and keep a replica of it on another node.

The form covers the common case: one container or VM, at most one port, one Volume. For anything else, start here and change the YAML further in [Apply YAML](/docs/create/apply).

## Opening it

- In the side bar, choose **Create** > **Deploy**. The address is \`/deploy\`.
- On the [Images](/docs/storage/images) page, deploy an image. The form opens with the image filled in, and a name made from the image's name.
- On an empty Services list, choose **Deploy one**.

## What it shows

The page has the form on one side and **What will be applied** on the other.

### The form

The form is in tabs (**Basic**, **Network**, **Environment** or **Cloud-init**, **Storage** or **VM disk**, plus **Resources** for jails). **Next** and **Back** buttons at the bottom move between them, named for the next and previous part. A dot on a tab marks that something on it is filled in.

| Tab | Field | What it does |
|---|---|---|
| **Basic** | **Workload** | Choose **Jail container** (default) or **bhyve VM**. A VM requires the namespace to allow \`vm\` (\`security.allow: [vm]\`). |
| | **Name** | The Service's name. Required. |
| | **Namespace** | The namespace to deploy in. Lists the namespaces you have a role in (for the cluster admin, every namespace). |
| | **Image** | The OCI image (for a VM, a disk image such as a FreeBSD or Linux cloud image). Required. |
| | **Replicas** | How many tasks to run. Default 1. |
| | **Command** | *(Jail)* Arguments replacing the image's command, one a line. Empty keeps the image's. |
| | **vCPUs / Guest memory / Boot** | *(bhyve VM)* Number of virtual CPUs, guest memory (e.g. \`512Mi\`, \`2Gi\`), and boot mode (**UEFI** or **FreeBSD**). |
| **Network** | **Container port** | The port the container or guest listens on. Empty: it listens on none. |
| | **Published on every node at** | A port on every node, through the routing mesh (\`publish: ingress\`). Empty: inside the cluster only. |
| | **Readiness probe** | **none**, **HTTP GET** or **TCP connect**, on the port. |
| | **Probe path** | For **HTTP GET**: the path to ask. Default \`/\`. |
| **Environment** | **Environment** | *(Jail)* Variables, \`NAME=value\` one a line. Lines starting with \`#\` are skipped. Drop a \`.env\` file on the field to fill it. |
| **Cloud-init** | **SSH authorized keys** | *(bhyve VM)* Public keys (one a line) written into a private tmpfs NoCloud \`cidata\` seed ISO attached at boot. |
| | **User-data Secret** | *(bhyve VM)* Optional Secret in the namespace holding cloud-init \`user-data\` (never written to ZFS). |
| | **Inline user-data** | *(bhyve VM)* Optional inline \`#cloud-config\` or script when no Secret is named. |
| **Storage** | **Mount a Volume at** | *(Jail)* The path to mount a Volume at, for example \`/data\`. Empty: no Volume. |
| | **Volume** | The Volume's name. Default the Service's name. |
| | **New Volume's size** | A size such as \`1Gi\` makes a new Volume. Empty uses a Volume that is there. |
| | **Copy to another node every** | For a new Volume: **never (no replica)**, **10 seconds**, **minute**, **5 minutes** or **hour**. |
| | **Failover** | With a replica: **manual: when its node is removed**, or **automatic: once its node is down and its tasks there stopped**. |
| **VM disk** | **Volume / New block Volume size** | *(bhyve VM)* Attaches a ZFS block Volume (\`volumeMode: block\`, \`zvol\`) via \`vm.disks\`. Give a size such as \`10Gi\` to create a new zvol, or name an existing block Volume. |
| | **Disk driver / Thin-provision** | *(bhyve VM)* Choose **virtio-blk** or **nvme**, and optionally thin-provision (\`sparse: true\`). Supports the same **Copy to another node** and **Failover** options as jail Volumes. |
| **Resources** | **Memory** | *(Jail)* Such as \`256Mi\`: the container's memory request and limit. Empty: no limit. |
| | **CPU** | *(Jail)* Such as \`500m\`: the container's CPU request. Empty: none asked for. |

### What will be applied

| Element | What it is |
|---|---|
| YAML | The objects the form describes, in the order they are applied: the new Volume first, if any, then the Service. While the form cannot describe them yet, the reason shows instead, for example \`give the service a name.\` |
| **Show changes** | Asks the server what applying would do (a dry run), and shows each object with \`would be created\` or \`would be updated\` and its diff. |
| **Deploy** | Applies the YAML. Each object is shown with its result and version, for example \`created, version 1\`. |
| **See {name} roll out** | After a deploy, opens the Service's page. |

### What the form writes

The form writes a \`replicated\` Service with one container named as the Service. A container port becomes a port named \`main\` on the container and on the Service's endpoint (\`vip\` mode). A published port adds \`publish: ingress\` with that \`publishedPort\`. A jail Volume is mounted as \`data\`; a VM block Volume (\`driver: zfs\`, \`volumeMode: block\`) is attached under \`vm.disks\`. An automatic failover also sets the pod's \`onPartition: stop\`.

\`\`\`yaml
apiVersion: legion/v1
kind: Service
metadata:
  name: web
  namespace: shop
spec:
  mode: replicated
  replicas: 2
  pod:
    containers:
      - name: web
        image: registry.example/web:1
        ports:
          - name: main
            containerPort: 8080
        probes:
          readiness:
            http:
              path: /
              port: main
  endpoint:
    mode: vip
    ports:
      - name: main
        port: 8080
        targetPort: main
        publish: ingress
        publishedPort: 30080
\`\`\`

## Tasks

### How to deploy a Service from an image

1. Open **Create** > **Deploy**.
2. On **Basic**, choose **Jail container** or **bhyve VM**, type the **Name** and **Image**, choose the **Namespace**, and set **Replicas** (plus **vCPUs**, **Guest memory**, and **Boot** for a VM).
3. Choose **Network** and give the **Container port** if the workload listens on one. To reach it from outside the cluster, give **Published on every node at**.
4. Fill in **Environment** / **Cloud-init**, **Storage** / **VM disk**, and **Resources** if you need them.
5. Read the YAML under **What will be applied**.
6. Choose **Show changes** to check it with the server.
7. Choose **Deploy**.
8. Choose **See {name} roll out** to follow the Service's tasks.

### How to give the Service a Volume

1. Choose the **Storage** tab (or **VM disk** for a bhyve VM).
2. For a jail, type the path in **Mount a Volume at**.
3. To use a Volume that is there, type its name in **Volume** and leave **New Volume's size** empty.
4. To make a new Volume, type a size in **New Volume's size**, such as \`10Gi\`. Its name is **Volume**, or the Service's name.

> **Important:** A Volume mounted by a Service of more than one replica is shared by its tasks. That is fine for files only read, and fatal for a database or VM disk, which cannot run twice over one data directory or block device. Keep **Replicas** at 1, or use a stateful Service with a claim per task in [Apply YAML](/apply).

### How to keep a copy of the Volume on another node

1. Make a new Volume, as above.
2. In **Copy to another node every**, choose how often it is copied.
3. Choose **Failover**, as the table below says.

| Failover | What happens when the Volume's node is lost |
|---|---|
| **manual** | A copy is kept on another node. Removing the lost node (\`legion delete node\`) carries the Volume on from the copy. |
| **automatic** | Its tasks stop where they are cut off from the cluster (\`onPartition: stop\`), so only one copy is ever written to. Once the node is down and its tasks there stopped, the Volume carries on from the copy on its own. |

Either way, what was written since the last copy is lost with the node. See [Volume replicas](/docs/storage/volume-replicas).

### How to fill in the environment from a file

1. Choose the **Environment** tab.
2. Drop a \`.env\` file on the **Environment** field. Its lines fill the field.

### How to start again

Choose **Start over** at the top. The form is emptied and its draft forgotten.

## Drafts

What you type is kept as a draft for this browser tab's session, so going to look at something else loses nothing. A dot beside **Deploy** in the side bar (**A draft is kept here**) marks that a draft is kept. The draft is kept in the browser's session storage: it is gone when the tab closes, and never sent anywhere.

The draft is forgotten when you deploy, when you choose **Start over**, or when the form is as blank. Opening the page with an image from the Images page starts a new form instead of the draft.

## Permissions

To deploy, you need the \`edit\` or \`admin\` role in the namespace chosen, or to be the cluster admin. Without it, **Show changes** and **Deploy** are disabled and the reason shows under them, for example \`your role in shop is view.\`

## Troubleshooting

| What you see | What it means |
|---|---|
| \`give the service a name.\` | **Name** is empty. |
| \`choose a namespace.\` | **Namespace** is empty. |
| \`give an image.\` | **Image** is empty. |
| \`a VM needs at least 1 vCPU.\` / \`give the VM guest memory.\` | Required VM sizing fields on **Basic** are empty. |
| \`environment line {line}: write NAME=value.\` | A line in **Environment** has no \`=\`, or starts with it. |
| \`a probe needs the port the container listens on.\` | A readiness probe is chosen but **Container port** is empty. |
| \`publishing needs the port the container listens on.\` | **Published on every node at** is set but **Container port** is empty. |
| \`a replica is kept of a Volume made here: give its size.\` | A replica is chosen for a Volume that is not new. |
| An error after **Deploy** | The server refused the YAML, for example a published port another Service holds, a namespace missing \`security.allow: [vm]\`, or a Volume that is not there. The message names the field. |
`,j=`---
title: Import compose
summary: Turn a compose file into Legion objects, look them over with what Legion cannot honour, and deploy them as a stack.
pages: /import
order: 40
related: apps/stacks, create/templates, create/apps, create/apply
---
Import compose takes a compose v3 file (\`docker-compose.yml\`) and shows the Legion objects it becomes, as \`legion stack deploy\` would apply them: Services, Volumes, Secrets and Configs. It says what in the file Legion cannot honour, gives each of the file's variables a field, and deploys the objects as a [stack](/docs/apps/stacks). A compose file can also be saved here as a [template](/docs/create/templates) to deploy again.

## Opening it

- In the side bar, choose **Create** > **Import compose**. The address is \`/import\`.
- On [Templates](/templates), choose **Use** on a template. The page opens with its compose file (\`/import?template=<name>\`).
- On [Apps](/apps), choose **Deploy** on an app. The page opens with the app's compose file and its variables filled in (\`/import?app=<id>\`).
- On the [Stacks](/stacks) page, choose **Import a compose file**.
- Drop a file named \`compose.yaml\`, \`compose.yml\`, \`docker-compose.yml\` (or with a part between, such as \`compose.prod.yaml\`) anywhere in the console. It opens here.
- On a Service using a Linux image, choose the native recipe's link.

## What it shows

The page has the inputs on one side and the objects on the other.

### Inputs

| Field | What it is |
|---|---|
| **Stack** | The stack's name. Every object made is labelled \`legion.stack: <stack>\`. Required. |
| **Namespace** | The namespace to deploy in. Empty: for the cluster admin, a namespace of the stack's name; for anyone else, the namespace chosen at the top, or the only one you may change. The hint beside the field says which. |
| **Variables** | A field for each \`\${NAME}\` the file uses, with its default as the placeholder. \`(required)\` marks one with no default. |
| Compose file | The file. Paste it, or drop a file on it. |
| **Save as a template** | **Name**, **In namespace** and **Save**: keeps the file as a template. |

When the page was opened from Apps, a card over the inputs shows the app's name and what it does, and says: \`From the daemonless catalog. Its data goes on the Volumes it names; a secret it asks for was made up here: note it before deploying.\`

### Objects

The file is converted again a moment after each change. The other side shows:

| Element | What it is |
|---|---|
| \`Not honoured: {warning}\` | Each part of the file Legion does not honour, such as a bind mount, \`depends_on\` or \`privileged\`. |
| Objects | The YAML of the objects the file becomes. |
| **Show changes** | A dry run: each object with \`would be created\` or \`would be updated\`, and its diff against what is stored. |
| **Deploy** | Applies the objects. Each is shown with its result and version; a Service's key links to its page. |

Files the compose file names (an \`env_file\`, a config's \`file\`) are not read here. Put their content in the compose file, for example as a config's \`content\`.

For what each compose key becomes, see \`docs/COMPOSE.md\` in the Legion source.

## Tasks

### How to deploy a compose file

1. Open **Create** > **Import compose**.
2. Paste the compose file in the editor, or drop it there.
3. Type the **Stack** name, for example \`site\`.
4. Leave **Namespace** empty to deploy into the namespace its hint names, or type another.
5. Fill in the **Variables**.
6. Read the warnings and the objects.
7. Choose **Show changes** to check with the server.
8. Choose **Deploy**.
9. Choose a Service's key to follow it, or open [Stacks](/stacks) to see the stack.

### How to deploy an app from the catalog

1. Open [Apps](/apps) and choose **Deploy** on the app.
2. Look over the variables. A secret the app needs was made up here: note it before you deploy.
3. Choose **Deploy**.

See [Apps](/docs/create/apps).

### How to save a compose file as a template

1. Under **Save as a template**, type the template's **Name**.
2. Type the namespace to keep it in under **In namespace**. Default the namespace chosen at the top, or \`default\`.
3. Choose **Save**.

The page says \`Saved as Config {namespace}/{name}.\` The file is kept as a Config labelled \`legion.template: compose\`, and shows on [Templates](/templates) from then on.

### Example

\`\`\`yaml
services:
  web:
    image: "\${IMAGE:-registry.example/site/nginx:1}"
    ports: ["30081:80"]
    deploy:
      replicas: 2
      update_config: { parallelism: 1, order: start-first }
      resources: { limits: { memory: 64M } }
\`\`\`

This file has one variable, \`IMAGE\`, with a default. It becomes a Service \`web\` of two replicas, its port 80 published on port 30081 of every node.

## Permissions

| What | Role needed |
|---|---|
| Convert and look at the objects | Any signed-in user |
| **Show changes** and **Deploy** | \`edit\` or \`admin\` in the target namespace (the one typed, or the one the empty field stands for), or the cluster admin |
| **Save** a template | \`edit\` or \`admin\` in the namespace typed under **In namespace** |

With **Namespace** empty, a user deploys into the namespace they work in. Type another to deploy there.

## Troubleshooting

| What you see | What it means |
|---|---|
| Nothing on the objects side | **Stack** or the compose file is empty. |
| An error over the objects | The file could not be converted, for example YAML that is not valid, a port range, or \`build\` without \`image\`. The message says where. |
| \`Not honoured: …\` | That part of the file is ignored. The rest deploys. Change the file if you need it. |
| \`no template {name}\` | The template asked for in the address is not there, or you may not read its namespace. |
| **Deploy** disabled with a reason | Your role does not let you write in the target namespace. |
| An error over the objects after opening an app | The manager could not fetch the app's manifest from the daemonless catalog. See [Apps](/docs/create/apps#troubleshooting). |
`,M=`---
title: Templates
summary: Deploy from the built-in example compose files, or from compose files saved as templates.
pages: /templates
order: 30
related: create/import, apps/stacks, create/apps, config/configs
---
Templates are compose files to deploy from. Every console has the examples that come with Legion. Compose files saved from [Import compose](/docs/create/import) are templates too: each is kept as a Config labelled \`legion.template: compose\`. Choosing a template opens it on Import compose, where its variables become fields to fill in before deploying.

## Opening it

- In the side bar, choose **Create** > **Templates**. The address is \`/templates\`.

## What it shows

One card per template:

| Part | What it is |
|---|---|
| Name | The template's name, a link to use it. |
| Where it is from | \`example\` for a built-in example, or \`saved in {namespace}\` for a saved one. |
| About | The first comment lines of the compose file, up to the first empty comment line. |
| **Use** | Opens the template on [Import compose](/import). |

The examples are:

| Example | What it deploys |
|---|---|
| \`counter\` | A hit counter: a web tier of two tasks counting in Redis, which keeps its count on a Volume. |
| \`node\` | Node.js from FreeBSD's packages: two tasks of a small HTTP server, its code from a Config, published on port 30083 of every node. |
| \`postgres\` | PostgreSQL 17 from FreeBSD's packages: one server, its data on a Volume, the superuser's password from a Secret made of \`POSTGRES_PASSWORD\`. The namespace must allow \`sysvipc\`. |
| \`python\` | Python 3 from FreeBSD's packages: two tasks of a small HTTP server, its code from a Config, published on port 30084 of every node. |
| \`redis\` | Redis from FreeBSD's packages, its data on a Volume, found by the other services of its namespace as \`redis\`. |
| \`static-site\` | Two nginx tasks behind one VIP, published on port 30081 of every node, the page and nginx's configuration from Configs. |

Each example's own **About** text on its card says more. Most take an \`IMAGE\` variable: where the image is, such as \`localhost/examples/nginx:1\` once loaded with \`legion image load\`, or a registry's reference.

## Tasks

### How to deploy from a template

1. Open **Create** > **Templates**.
2. Choose **Use** on the template.
3. On Import compose, the stack is named as the template. Fill in the **Variables** and the **Namespace**.
4. Choose **Show changes**, then **Deploy**.

### How to add a template

1. Open [Import compose](/import) and paste the compose file.
2. Under **Save as a template**, type a **Name** and the namespace to keep it **In namespace**.
3. Choose **Save**.

A Config applied with \`legion apply\` and labelled \`legion.template: compose\` is a template too. Begin the file with comment lines to give it an **About** text:

\`\`\`yaml
# A small web site: nginx serving one page.
#
services:
  web:
    image: "\${IMAGE:-localhost/examples/nginx:1}"
    ports: ["30081:80"]
\`\`\`

### How to remove a template

A saved template is a Config. Open **Configuration and access** > **Configs**, find it in the namespace it was saved in, and delete it. The examples cannot be removed.

## Permissions

Any signed-in user sees the examples. Saved templates show from the namespaces you may read. To save a template, you need the \`edit\` or \`admin\` role in its namespace.

## Troubleshooting

| What you see | What it means |
|---|---|
| A red message over the cards | The templates could not be listed. |
| A saved template is missing | It is in a namespace you may not read, or its Config is not labelled \`legion.template: compose\`. |
| \`no template {namespace}/{name}\` on Import compose | The template was removed, or the link names one you may not read. |
`,N=`---
title: Network policies
summary: List and inspect the NetworkPolicies that let more traffic reach a namespace's services, and limit what they send.
pages: /k/NetworkPolicy, /k/NetworkPolicy/*
order: 30
related: network/network, network/routes, config/namespaces, apps/services, create/apply
---
A **NetworkPolicy** changes who may reach a namespace's tasks, and what they may send. By default, a namespace's tasks are reached only by its own tasks, by the nodes and through published ports. The namespace's \`isolation\` can make that \`open\` (every task in the cluster) or \`locked\` (not even its own). A policy then adds to that:

- **Ingress** rules let more sources in.
- **Egress** rules, when given, limit what the selected tasks send. DNS to their node's resolver always works.

The nodes enforce policies with pf, on the node of the destination. Check the result on the [Network](/docs/network/network) page.

A policy has these fields:

| Field | What it does |
|---|---|
| \`services\` | Labels. The policy selects the Services of its namespace whose labels include all of these. Empty selects them all. |
| \`ingress\` | A list of rules. Each has \`from\` (peers) and \`ports\`. |
| \`ingress[].from\` | Peers by \`namespace\` (the policy's own when not given) and \`services\` labels (all when empty). No peers: every task in the cluster. |
| \`ingress[].ports\` | The tasks' ports, as \`{ port, protocol }\` (\`tcp\` by default). Empty: all ports. |
| \`egress\` | Not given: the policy limits nothing. Given: the selected tasks may send only what one of the egress rules of their policies allows. \`egress: []\` allows nothing more than DNS. |
| \`egress[].to\` | Destinations: tasks by \`namespace\` and \`services\` labels, or IPv4 addresses as \`cidr\`. Empty: anywhere. |
| \`egress[].ports\` | The destination's ports (a task's, not a load balancer's). Empty: all. |

## Opening it

In the side bar, choose **Network**, then **NetworkPolicies**.

The list is at \`/k/NetworkPolicy\`. A policy's page is at \`/k/NetworkPolicy/<namespace>/<name>\`.

## What it shows

### The list

| Column | What it shows |
|---|---|
| **Name** | The policy's name, linked to its page. |
| **Namespace** | Its namespace. |
| **Services** | The labels it selects Services by, as \`key=value\`, or **all**. |
| **Ingress rules** | How many ingress rules it has. |
| **Egress** | **not limited** when it has no \`egress\`, else how many egress rules, for example "2 rules". |

The filter takes words, which match names, and labels as \`key=value\`, \`key!=value\` or \`!key\`. The list updates live. Click a heading to sort. Tick rows to delete several at once.

### A policy's page

The **Details** tab shows notes, then **Services**, **Ingress rules**, **Egress**, **Version**, **UID** and **Labels**. The **YAML** tab shows the rules themselves. **Edit YAML** opens the policy in [Apply YAML](/docs/create/apply), and **Delete** deletes it.

## Tasks

### How to let another service reach a database

This policy lets the tasks of Services labelled \`app: api\` reach those labelled \`app: db\` on port 5432:

\`\`\`yaml
apiVersion: legion/v1
kind: NetworkPolicy
metadata:
  name: db-in
  namespace: shop
spec:
  services: { app: db }
  ingress:
    - from: [{ services: { app: api } }]
      ports: [{ port: 5432 }]
\`\`\`

1. On the empty list, choose **Write one**, or open [Apply YAML](/apply).
2. Paste the policy, change the names and labels, and apply it.
3. Open the [Network](/network) page and check the cell from \`api\` to \`db\`.

### How to let another namespace in

Name the namespace in the peer:

\`\`\`yaml
  ingress:
    - from: [{ namespace: monitoring }]
      ports: [{ port: 9187 }]
\`\`\`

### How to limit what a service sends

This policy lets \`app: api\` send only to \`app: db\` on port 5432, and to one outside network on port 443:

\`\`\`yaml
apiVersion: legion/v1
kind: NetworkPolicy
metadata:
  name: api-out
  namespace: shop
spec:
  services: { app: api }
  egress:
    - to: [{ services: { app: db } }]
      ports: [{ port: 5432 }]
    - to: [{ cidr: 192.0.2.0/24 }]
      ports: [{ port: 443 }]
\`\`\`

A task may use a load balancer or service address only if its egress allows that service too.

### How to change or delete a policy

1. Open the policy's page.
2. Choose **Edit YAML** to change it, or **Delete** and confirm to delete it.

Rules take effect on the nodes as soon as the change is stored.

## Permissions

Any role in a namespace lets you see its policies. Creating, changing, labelling and deleting them needs the \`edit\` or \`admin\` role in the namespace, or cluster admin. Otherwise the buttons are disabled with the reason.

## Troubleshooting

**"No NetworkPolicies here yet."** No policy is in this namespace. Choose **Write one** to make one.

**A policy has no effect.** Its \`services\` labels must match labels on the destination Service, not on its tasks. Check the Service's labels on its page.

**A service can no longer reach anything.** A policy selecting it gives \`egress\`. Once any policy gives \`egress\`, only what the egress rules allow is sent. Add a rule, or remove \`egress\` from the policy.

**Applying is refused.** The API checks the policy as \`legion apply\` does. The message names the field, for example a peer namespace that is not a valid name, or a \`cidr\` that is not \`a.b.c.d/n\`.
`,P=`---
title: Network
summary: See which sources may reach each service of a namespace, on which ports, and which node holds each load balancer address.
pages: /network
order: 10
related: network/network-policies, network/routes, config/namespaces, observe/topology, apps/services
---
The **Network** page shows, for one namespace, who may reach whom. For each service it shows which sources may reach its tasks, and on which ports. The API works this out from the namespace's isolation and its [NetworkPolicies](/docs/network/network-policies), both ingress and egress, as the nodes enforce them. It is the same answer \`legion reach\` gives.

The page also lists the namespace's load balancer addresses and the node that holds each one now.

## Opening it

- In the side bar, choose **Network**, then **Network**.
- Press \`g\` then \`n\`.
- Open the command palette and type \`Network\`.

The page shows the namespace chosen in the side bar, or else the first namespace you have. Its title reads **Network: shop**.

## What it shows

### The reach matrix

The matrix has one column per service of the namespace (**to**), and one row per source (**from**):

- The first row, **other namespaces**, stands for the tasks of every other namespace.
- Each other row is a service of this namespace.

Each cell says what the source may reach of that service's tasks:

| Cell | Meaning |
|---|---|
| **all** | Every port of the service's tasks. |
| A list such as \`5432/tcp, 9187/tcp\` | Only those ports. |
| \`—\` | Nothing. |

Service names in the headings link to the Service's page.

The matrix covers traffic between tasks. The nodes themselves may always reach tasks, for health probes and published ports.

What decides a cell:

- The namespace's **isolation**. By default (\`namespace\`), a namespace's tasks are reached only by its own tasks. \`open\` lets every task in the cluster in. \`locked\` lets in nothing, not even the namespace's own tasks, unless a policy allows it. See [Namespaces](/docs/config/namespaces).
- **Ingress** rules of the policies that select the destination service. They let more sources in.
- **Egress** rules of the policies that select the source service. Once a policy gives \`egress\`, the source may send only what its egress rules allow.

The matrix follows the cluster: it is read again whenever the namespace's Services, Jobs or NetworkPolicies change, or (for the cluster admin) a Namespace's isolation. A Job has a row of its own, labelled **Job NAME**: its tasks send under its egress rules, but nothing reaches a Job by an address, so it has no column.

### Load balancer addresses

This table appears when the namespace has Services with a load balancer address. The nodes share each address with CARP, which moves it on its own when a node fails. The table is followed live.

| Column | What it shows |
|---|---|
| **Service** | The Service, linked to its page. |
| **Address** | The address, and its CARP \`vhid\`. |
| **Held by** | The node that holds it now (CARP \`master\`), or **no node**. |
| **Nodes that may hold it** | Each node that may hold it, with its CARP state as it last reported it: \`master\`, \`backup\` or \`init\`, or **not reported**. |

A search box above the table filters it. Click a heading to sort.

## Tasks

### How to check whether one service can reach another

1. Open the Network page for the namespace.
2. Find the source service's row, and the destination service's column.
3. Read the cell. **all** or a port list means the connection is allowed on those ports. \`—\` means it is refused.

### How to look at another namespace

1. Type its name in the **another namespace** field at the top.
2. Choose **Show**.

Or pick the namespace in the side bar.

### How to let one service reach another

1. Write a NetworkPolicy that selects the destination and lets the source in. See [Network policies](/docs/network/network-policies).
2. Apply it. The Network page shows the new cell within a second or so.

### How to find which node holds a load balancer address

Read the **Held by** column of **Load balancer addresses**. If it says **no node**, look at **Nodes that may hold it** for their states.

## Permissions

Any role in a namespace lets you see its matrix and its load balancer addresses. The page changes nothing.

## Troubleshooting

**"No services in shop."** The namespace has no Services, or you typed a namespace that does not exist.

**An error replaces the matrix.** The API could not work out the reach, for example because you have no role in that namespace.

**A cell shows \`—\` though a policy should allow it.** Check that the policy's \`services\` labels match the destination Service's labels, and that its \`from\` names the right namespace and labels. Also check the source's egress: a policy selecting the source with \`egress\` limits what it sends.

**A connection is refused though the cell allows it.** The matrix covers the tasks' own ports. Check the Service's target ports, and that a task is ready.
`,F="---\ntitle: Routes\nsummary: List, create, and inspect the Routes that send HTTP and HTTPS requests for a host and path to one or more Services, with canary weights, rewrites, rate limits, headers, and CORS.\npages: /k/Route, /k/Route/*\norder: 20\nrelated: network/network, network/network-policies, apps/services, config/secrets, observe/topology, create/apply\n---\nA **Route** sends HTTP requests for a host and a path to one or more Services of its namespace. Every node started with `--ingress-listen` runs a proxy that serves the Routes. With `--ingress-tls-listen`, it serves HTTPS too.\n\nA Route has these fields:\n\n| Field | What it does |\n|---|---|\n| `host` | The request's host, in lower case, without a port. `*.example.org` matches any one label in front of `example.org`. |\n| `path` | A path prefix of whole segments, `/` by default. `/shop` matches `/shop` and `/shop/cart`, not `/shopping`. |\n| `service` | Single backend Service of the Route's namespace (mutually exclusive with `backends`). |\n| `port` | The Service's port. Needed when the Service has more than one TCP port. |\n| `backends` | Weighted backend pool (`[{ service, port, weight }]`, up to 16 entries) for canary and blue/green traffic splits via smooth weighted round-robin. |\n| `matches` | Ordered header/cookie match rules (`[{ headers, cookies, service, port }]`) evaluated before the weighted pool to pin canary testers or internal traffic to a specific Service. |\n| `stripPrefix` | Remove the matched `path` prefix before forwarding (`/api/users` with `path: /api` forwards as `/users`). Mutually exclusive with `rewritePath`. |\n| `rewritePath` | Replace the matched `path` prefix with a new prefix (`/api/users` with `path: /api`, `rewritePath: /v2` forwards as `/v2/users`). Preserves query strings. |\n| `rateLimit` | Token-bucket rate limit (`requestsPerSecond`, optional `burst`, `by: clientIp | route`). Requests over the limit get `429 Too Many Requests` with `Retry-After`. ACME HTTP-01 challenges are never rate-limited. |\n| `headers` | Custom response headers (`responseSet` to set/overwrite, `responseRemove` to strip headers like `Server` or `X-Powered-By`). |\n| `cors` | Cross-Origin Resource Sharing (`allowOrigins`, `allowMethods`, `allowHeaders`, `exposeHeaders`, `allowCredentials`, `maxAgeSeconds`). Answers browser `OPTIONS` preflights directly with `204`. |\n| `protocol` | How the proxy talks to the backend: `http1` (default) or `h2c` (alias `grpc`, HTTP/2 in the clear with trailers preserved for gRPC). |\n| `retries` | How many other ready tasks to try when a backend refuses or resets a connection before sending headers (up to `5`). Unset retries safe empty-body `GET`/`HEAD`/`OPTIONS` once; `0` disables retries; `1..=5` also retries `PUT`/`DELETE` with bodies up to 64 KiB. `POST` is never retried. |\n| `tls.secret` | A Secret of the namespace holding the certificate chain and private key in PEM, for HTTPS. |\n| `tls.acme` | Have the leader get and renew the certificate from an ACME authority (Let's Encrypt by default), validated over HTTP-01 on port 80, or over DNS-01 when `tls.acme.dns` is set (required for `*.` wildcards and private routes). |\n\nA request goes to the Route that matches its host with the longest path. An exact host wins over a wildcard. If any `matches` rule matches the request's headers and cookies, that backend is chosen; otherwise the proxy selects a backend from `backends` (or `service`) using smooth weighted round-robin and sends it to that Service's ready tasks in turn. The backend sees the client in `X-Forwarded-For`. WebSockets work over both HTTP/1.1 and HTTP/2 (RFC 8441).\n\n## Opening it\n\n- In the side bar, choose **Network**, then **Routes**.\n- On the [Topology](/topology) page, open a Route's menu and choose **Open**.\n\nThe list is at `/k/Route`. A Route's page is at `/k/Route/<namespace>/<name>`.\n\n## What it shows\n\n### The list\n\n| Column | What it shows |\n|---|---|\n| **Name** | The Route's name, linked to its page. |\n| **Namespace** | Its namespace. |\n| **Host** | The host it serves. |\n| **Path** | The path prefix, `/` when the Route names none. |\n| **Backends** | The single backend Service (linked to its page) or weighted backends with percentages (e.g. `web-v1 (90%), web-v2 (10%)`). |\n| **Controls** | Summary of active traffic controls: match rule count, `stripPrefix` / `→ rewritePath`, rate limit (`rps`), `CORS`, and `headers`. |\n| **Protocol** | Backend protocol: `http1` (muted) or `h2c` for HTTP/2 cleartext and gRPC backends. |\n| **TLS** | For HTTPS, the Secret holding the certificate: **Secret shop-cert**, **ACME, in Secret shop-cert** (HTTP-01), or **ACME DNS-01, in Secret shop-cert**. Empty for plain HTTP. |\n| **Certificate** | For a Route with `tls.acme`: **pending** before the first order, **validating** while the authority checks the host, **valid until** a date (amber within a week of it), **expired**, or **failing** in red when the last order failed. |\n\nThe filter takes words, which match names, and labels as `key=value`, `key!=value` or `!key`. The count beside it reads \"n of total, live\": the list updates as Routes change. Click a heading to sort. Tick rows to delete several at once.\n\n### A Route's page\n\nThe **Details** tab shows notes on the Route, then **Host**, **Path**, **Backends**, **Controls**, **Port**, **Protocol**, **Retries**, **TLS** and **Certificate**. For a Route with `tls.acme` it also shows:\n\n- **ACME challenge**: **HTTP-01** or **DNS-01** with the configured provider (`cloudflare`, `rfc2136`, or `webhook`).\n- **ACME authority**: Let's Encrypt, or the directory the Route names, and the account's email if it gives one.\n- **Why**: why the last order failed, and how many failed in a row.\n- **Next try**: when the leader orders again after a failure.\n\nBelow the facts card, **Traffic controls** provides live canary controls:\n\n- On a single-service Route, click **Start canary split** to pick a second Service and begin a `90/10` weighted split.\n- On a weighted Route, drag the weight sliders or use the **90 / 10**, **50 / 50**, and **10 / 90** presets and click **Apply weights**, or click **Promote 100%** / **Abort canary** to return cleanly to a single-service Route and clear temporary match rules.\n- Active **Header / cookie match rules**, **Path rewrite**, **Rate limit**, **Response headers**, and **CORS** rules are summarized in the same panel.\n\nThe **YAML** tab shows the whole Route. Its `status.acme` holds the same certificate state: `notAfter`, `error`, `failures` and `retryAt`.\n\n**Edit YAML** opens the Route in [Apply YAML](/docs/create/apply). **Delete** deletes it.\n\nA Service's page lists its Routes as links under **Open**, as `http://host/path`, or `https://` for a Route with TLS (including weighted percentages or match-rule indicators).\n\n## Tasks\n\n### How to create a Route\n\n1. On the Routes list (`/k/Route`), choose **New Route** (or **Create one** on an empty list) to open the guided form with live YAML preview.\n2. Fill in **Name**, **Namespace**, **Host**, **Path prefix**, and choose **Single Service** or **Weighted / Canary split** (autocomplete lists Services in the chosen namespace).\n3. Expand **Traffic controls** to add header/cookie canary matches, path rewrites (`stripPrefix` or `rewritePath`), rate limiting, custom response headers, or CORS.\n4. Choose **Backend protocol** (`http1` or `h2c`), **Retries**, and **TLS / HTTPS** (existing Secret, ACME HTTP-01, or ACME DNS-01).\n5. Choose **Show changes** to dry-run and review the diff, then **Create Route**.\n6. Or open [Apply YAML](/apply) and apply the YAML directly:\n\n```yaml\napiVersion: legion/v1\nkind: Route\nmetadata:\n  name: shop\n  namespace: shop\nspec:\n  host: shop.example.org\n  path: /api\n  stripPrefix: true\n  backends:\n    - service: api-v1\n      weight: 90\n    - service: api-v2\n      weight: 10\n  matches:\n    - headers:\n        x-canary: \"true\"\n      service: api-v2\n  rateLimit:\n    requestsPerSecond: 100\n    burst: 200\n    by: clientIp\n  headers:\n    responseSet:\n      X-Frame-Options: DENY\n    responseRemove:\n      - Server\n  cors:\n    allowOrigins:\n      - https://shop.example.org\n    allowMethods: [GET, POST]\n```\n\n### How to serve a Route over HTTPS\n\nWith a certificate you have, put the chain and the key in a Secret of the namespace, then name it:\n\n```yaml\napiVersion: legion/v1\nkind: Route\nmetadata:\n  name: shop\n  namespace: shop\nspec:\n  host: shop.example.org\n  service: web\n  tls:\n    secret: shop-cert\n```\n\nTo have the leader get the certificate from Let's Encrypt, add `acme`:\n\n```yaml\n  tls:\n    secret: shop-cert\n    acme:\n      email: ops@example.org\n```\n\nApplying a Route with `acme` accepts the authority's terms. With HTTP-01 (the default), the host's name must lead to a node serving port 80. For a wildcard host (`*.example.org`) or a private host not reachable on port 80, add `acme.dns` with one provider (`cloudflare`, `rfc2136`, or `webhook`) referencing a Secret of the Route's namespace:\n\n```yaml\n  host: \"*.example.org\"\n  tls:\n    secret: wildcard-cert\n    acme:\n      email: ops@example.org\n      dns:\n        cloudflare:\n          apiTokenSecret: cf-dns-token\n```\n\n### How to run a canary rollout\n\n1. Deploy the new version as a separate Service (for example, `web-v2`) alongside the stable Service (`web-v1`).\n2. Open the Route's page and click **Start canary split**, select `web-v2`, and apply the `90 / 10` split.\n3. Shift traffic with the sliders or presets (`50 / 50`, `10 / 90`) as telemetry looks healthy.\n4. Click **Promote 100%** on `web-v2` to switch the Route cleanly to single-service mode (`spec.service: web-v2`), or **Abort canary** to return 100% to `web-v1`.\n\n### How to change a Route\n\n1. Open the Route's page and use **Traffic controls** for live canary weights, or choose **Edit YAML**.\n2. Change it and apply.\n\n### How to delete a Route\n\n1. On its page, choose **Delete**, and confirm \"Delete Route shop/shop?\".\n2. Or tick it in the list and choose **Delete**.\n\nThe host is no longer routed to the Service.\n\n## Permissions\n\nAny role in a namespace lets you see its Routes. Creating, changing, labelling and deleting them needs the `edit` or `admin` role in the namespace, or cluster admin. Otherwise the buttons are disabled, with the reason, for example \"Read only: your role in shop is view.\"\n\n## Troubleshooting\n\n**\"No Routes here yet.\"** No Route is in this namespace. Choose **Create one** or **Write YAML** to make one.\n\n**Requests get 404.** No Route matches the request's host and path. Check the host, in lower case and without a port, and the path prefix.\n\n**Requests get 429 Too Many Requests.** The Route's `rateLimit` token bucket was exhausted for that client IP (or the whole Route when `by: route`). Wait the number of seconds in the `Retry-After` header or raise `requestsPerSecond` / `burst`.\n\n**Requests get 503.** The chosen backend Service has no ready task.\n\n**Requests get 502 or 504.** A task does not answer, or did not answer within 5 seconds.\n\n**The HTTPS handshake fails.** The node has no certificate for the host. Check that the Secret holds a certificate and a key in PEM. If nodes are labelled `legion.ingress=true`, only those nodes can read certificates, so HTTPS works only on them.\n\n**The ACME certificate does not arrive.** Read **Why** on the Route's **Details** tab, or `status.acme.error` on the **YAML** tab. After a failure the leader waits 10 minutes, then twice as long each time, up to a day. A changed Route is tried again at once.\n\n**Applying is refused because another namespace has the host.** A host, and a `*.` host covering it, belong to one namespace's Routes.\n",I=`---
title: Alerts
summary: The list of what to act on now, as the managers work it out, with each alert's severity, cause and how long it has stood.
pages: /alerts
order: 20
related: observe/overview, config/alert-receivers, observe/availability, storage/volume-protection
---
The Alerts page lists what needs acting on now: Tasks that keep crashing, nodes down, lost Volumes, late copies and backups, ZFS pools in trouble, managers that stopped answering, a CA near its expiry, and more. The managers work alerts out from what they hold and the console follows them as a stream, so the page, the count in the side bar and the Overview change as soon as an alert starts or ends. It is the same list \`legion alerts\` prints.

An alert ends by itself when its cause is gone. There is nothing to acknowledge or close.

## Opening it

Click **Alerts** in the **Observe** section of the side bar, or press **g** then **a**. The side bar entry shows the number of open alerts: red when any is critical, amber otherwise. The [Overview](/) also lists the first five.

## What it shows

| Column | What it is |
|---|---|
| **Severity** | **critical** (red): something is down or data is at risk now. **warning** (amber): it carries on, but needs a look. |
| **What** | The alert's kind, for example \`crash-loop\` or \`node-down\`. See [Kinds of alert](#kinds-of-alert). |
| **About** | What it is about, as \`namespace/Kind/name\` or \`Kind/name\`, or **the cluster**. A link to its page. |
| **For** | How long the alert has stood, in seconds, minutes or hours. |
| **Message** | What is wrong and, often, what to do. |

The table is sorted with critical alerts first, by default. Click a column heading to sort on it. Type in the search box to keep only the alerts whose severity, kind, object or message contain what you type.

With a namespace chosen in the top bar, the page shows that namespace's alerts and the cluster's own. With **All I can see**, it shows every alert you may see.

### Where the About link goes

| Alert about | Link opens |
|---|---|
| A Task, Volume, Service or Node | That object's page. |
| A manager | The [Availability](/availability) page, as a manager that is a witness has no Node page. |
| The cluster itself | [Operations](/cluster). |

## Kinds of alert

| Kind | Severity | Raised when |
|---|---|---|
| \`no-leader\` | critical | No manager leads: the cluster takes no changes until a majority of managers reach each other. |
| \`no-quorum\` | critical | The leader has not heard from a majority of managers for some seconds. |
| \`manager-silent\` | critical or warning | A manager has not answered the leader. Critical when the cluster can now lose no other manager, or a majority no longer answers; a warning when there is still a manager to spare or the silent one does not vote. |
| \`node-down\` | critical | A node is down; its Tasks are being placed elsewhere. |
| \`node-suspect\` | warning | A node missed its heartbeats; it gets no new Tasks. |
| \`crash-loop\` | critical | A Task restarted many times in a few minutes. |
| \`volume-lost\` | critical | A Volume was lost with its node. Restore a backup into it on another node. |
| \`volume-nearly-full\` | warning | A Volume is nearly at its quota. Raise its quota or prune data. |
| \`replica-stale\` | warning | A Volume's replica was last copied longer ago than it should have been. |
| \`snapshot-late\` | warning | A Volume's last scheduled snapshot is older than its schedule. |
| \`backup-late\` | warning | A Volume was not backed up to its target as often as asked, or not yet at all. |
| \`pool-degraded\` | warning or critical | A node's ZFS pool lacks a device (warning while it still serves, critical when it does not). |
| \`pool-errors\` | warning | A pool had read, write or checksum errors. \`legion node errors-seen\` marks them as seen. |
| \`pool-nearly-full\` | warning or critical | A pool is 80% full or more (critical from 90%). ZFS slows as a pool fills. |
| \`scrub-overdue\` | warning | A pool was not scrubbed within its schedule, or never. |
| \`version-skew\` | warning | The nodes run different builds of Legion. Finish the upgrade. |
| \`database-degraded\` | warning | A replicated database Service is degraded. |
| \`database-split\` | critical | A replicated database is split. |
| \`database-stalled\` | critical | A change of primary has been under way too long, with no primary taking writes. |
| \`archive-late\` | warning | A replicated database's log has not been archived for its last runs. |
| \`ca-expiring\` | warning or critical | The cluster's CA expires soon. Rotate it with \`legion ca rotate\`. |
| \`external-secret-sync-failed\` | warning | An external or \`age\`-encrypted Secret failed to sync; the last known good value is kept until it recovers. |

For replicated databases, see [Database replication](/docs/concepts/replication). For Volume replicas, snapshots and backups, see [Volume protection](/docs/storage/volume-protection).

## Tasks

### How to act on an alert

1. Read **Message**. Most messages say what to do.
2. Click the link in **About** to open what the alert is about.
3. Put the cause right. The alert ends on its own once the managers see it is gone.

### How to send alerts somewhere

Alerts can be sent by webhook, ntfy or mail (SMTP), once as each is raised and once as it clears. If you are the cluster admin, click **Where they are sent** in the page's header to open the AlertReceivers. See [AlertReceivers](/docs/config/alert-receivers).

## Permissions

Anyone signed in can open the page. You see the alerts of the namespaces you may read, and the cluster's own alerts. **Where they are sent** shows only for the cluster admin.

## Troubleshooting

| What you see | What it means |
|---|---|
| **Nothing to act on.** | There are no open alerts in what you see. |
| **Nothing matches.** | The search box has text that no alert contains. Clear it. |
| An error above the table, and **watch degraded** in the top bar | The alert stream failed. The list may be out of date. The console tries again on its own; the error says why it failed. |
| An alert stays after you fixed its cause | The managers check again on their own schedule. Wait a little. If it stays, read its message again: the cause may be something else. |
`,L=`---
title: Availability
summary: The cluster's single points of failure, what would stop or lose data if one machine were lost, and how to put each right from the page.
pages: /availability
order: 30
related: concepts/high-availability, storage/volume-protection, concepts/volume-replication, cluster/nodes, observe/alerts
---
The Availability page answers one question: if any one machine were lost, what would stop, or lose data? Each answer is a *finding*: a single point of failure, with what would happen and how to put it right. Many findings can be fixed from the page itself. The managers work the findings out from what they hold; it is the same check \`legion ha\` makes.

Unlike the Alerts page, this page does not change by itself. It is checked when you open it, when you choose another namespace, after you save a fix, and when you click **Check again**.

## Opening it

Click **Availability** in the **Observe** section of the side bar. The **Availability** card on the [Overview](/) shows the count of findings and links here with **What and how to fix**. An alert about a manager also links here.

## What it shows

### The scope

With a namespace chosen in the top bar, the page shows that namespace's findings and the cluster's own, and says **Namespace … and the cluster.** To see every namespace, choose **Every namespace** after it, or **All I can see** in the namespace selector; both do the same. With **All I can see**, it shows every namespace you may read.

### The cards

| Card | What it shows |
|---|---|
| **Managers** | How many managers vote, and how many of them are witnesses (or **No witness**). Green from three voting managers, red under three. |
| **Nodes running tasks** | How many nodes take Tasks. Green from two, red under two. Links to **All nodes**. |
| **Risks** | How many findings are risks: losing one machine stops something, or loses data. |
| **Warnings** | How many findings are warnings: it carries on, but slowly, by hand, or only for some clients. |

The **Managers** and **Nodes running tasks** cards show only when the report includes the managers.

### The findings

Risks come first, then warnings; the cluster's findings before those about objects.

| Column | What it is |
|---|---|
| **Severity** | **risk** (red) or **warning** (amber). |
| **About** | What the finding is about, for example \`Service shop/web\` or \`Volume shop/data\`, a link to its page; or **the cluster**. |
| **What would happen** | What losing one machine would do. |
| **How to put it right** | The change that removes the single point of failure. |
| **Fix** | Opens the fix under the row. Click **Close** to put it away. After **Save**, the fix closes, a message at the bottom of the screen says \`Saved Service …\`, and the page is checked again. |

If some findings are in namespaces you may not read, a line under the table says how many.

## The findings and their fixes

| Finding | Severity | What the Fix button offers |
|---|---|---|
| One manager | risk | The commands to join more managers or a witness. See [How to add a manager or a witness](#how-to-add-a-manager-or-a-witness). |
| Two managers: losing either leaves no quorum | risk | The same commands: add a third, a manager or a witness. |
| An even number of managers (four or more) | warning | The same commands. An odd number survives as many losses as one more would. |
| Only one manager may lead, the others being witnesses | risk | The same commands: join another full manager, without \`--witness\`. |
| Only one node runs tasks, or none is ready | risk | The commands to join another worker, and a **Nodes** button to make a drained or paused node active. |
| A Service with one replica | risk | A **Replicas** field, then **Review the change**. If its data is on a Volume it mounts, no field: see below. |
| All of a Service's tasks run on one node | warning | **Never two on one node (otherwise only preferred)**, then **Review the change**. |
| A Service published on every node's port, with no load balancer address | warning | **Load balancer address** and **CARP vhid (1 to 255)** fields, then **Review the change**. |
| A ZFS Volume whose data is on one node, with no replica | risk (warning if it is backed up) | **Add a replica**, which opens the Volume's **Protection** tab with a replica filled in. |
| A Volume whose replica takes over only by hand | warning | **Fail over on its own**, which opens the Volume's **Protection** tab with automatic failover filled in. |

Services that are stopped, paused, want no replicas, or run in global mode are not checked for replicas.

## Tasks

### How to fix a finding

1. Click **Fix** on the finding's row.
2. Fill in what the fix asks, if anything.
3. Click **Review the change**. The console asks the API what it would store, without storing it, and shows **What would change** as a diff, with notes on what the change does.
4. Click **Save** to make the change, or **Change it** to go back to the fields.
5. The page checks again. The finding goes once it is put right.

If the Service changed since the form read it, saving fails with **It changed meanwhile: review the change again.** Review it again and save.

### How to give a Service more replicas

For the finding "One replica: if its node is lost, it is down until it starts on another":

1. Click **Fix**.
2. In **Replicas**, enter 2 or more.
3. Click **Review the change**, check the diff, and click **Save**.

More Tasks start beside the one there is. Each needs its requests met on some node. If the Service scales on its own, the fix raises its least number of replicas instead.

A stateful Service (a database, for example) gives each replica its own data. A second replica helps only if the application replicates between them. See [Database replication](/docs/concepts/replication).

### When a Service's data is on a Volume

If a Service with one replica mounts a Volume, the fix offers no **Replicas** field. A second replica would share the Volume's data, and a database cannot survive two copies over one data directory. Keep it at 1. Instead:

1. Click **Protect Volume …** for each Volume it mounts. The Volume's **Protection** tab opens with a replica filled in.
2. Save the replica there. See [Volume protection](/docs/storage/volume-protection).
3. For no loss at all, run the application's own replication: a second Service with a Volume of its own.

### How to spread a Service's tasks over nodes

For "All its tasks run on node …":

1. Click **Fix**.
2. Leave **Never two on one node (otherwise only preferred)** clear to prefer other nodes: new Tasks go to other nodes where they can, and running ones stay. Tick it to require it: at most one Task per node, and Tasks beyond the number of nodes wait.
3. Click **Review the change**, then **Save**.

The fix adds the Service to its own \`placement.antiAffinity\`. See [Preferred placement](/docs/concepts/preferred-placement).

### How to give a published Service a load balancer address

For "Published on port … of every node":

1. Click **Fix**.
2. In **Load balancer address**, enter a free IPv4 address on the nodes' network, for example \`192.168.1.250\`.
3. In **CARP vhid (1 to 255)**, enter a CARP virtual host ID not used on that network.
4. Click **Review the change**, then **Save**.

The address is held by one ready node at a time and moved by CARP to another if that node is lost. **Review the change** stays disabled until the address is a valid IPv4 address.

### How to add a manager or a witness

The managers' fix shows commands to run on the machines. To add a manager or a witness:

1. On a manager, make a token: \`legion join-token manager\`.
2. On the new machine, join it. For a witness, on any small FreeBSD machine both managers reach: \`legion join --witness --manager MANAGER:7470 TOKEN\`, then \`service legion start\`. For a full manager, leave out \`--witness\`.

Or make a worker a full manager in place, its Tasks running on: \`legion node promote NODE\`.

For more workers, make a token with \`legion join-token worker\` and run \`legion join --manager MANAGER:7470 TOKEN\` on the new node. See [High availability](/docs/concepts/high-availability).

## Permissions

Anyone signed in can read the page; it shows the namespaces you may read. Fixing a Service needs the \`edit\` or \`admin\` role in its namespace; without it the fix shows why you may not, for example **your role in shop is view**. A Volume's fix opens its **Protection** tab, which has the same rule. The managers' and nodes' fixes are commands, run by the cluster admin on the machines.

## Troubleshooting

| What you see | What it means |
|---|---|
| **No single point of failure found.** | Losing any one machine stops nothing in what you see. |
| **Checking…** | The managers are working the report out. |
| An error under the header | The report could not be read. Click **Check again**. |
| **Reading it…** in a fix | The fix is reading the Service as it is now. |
| **Nothing would change.** | The Service already has what the fix would set. Click **Check again**. |
| A finding stays after **Save** | The change is saved but not yet in effect, for example new Tasks are still starting. Click **Check again** after a moment. |
`,R=`---
title: Diagnostics
summary: What legion doctor finds on every node, the fix for a pf setup that does not call Legion's rules shown for review, and the support bundle to send with a report of trouble.
pages: /diagnostics
order: 50
related: cluster/nodes, cluster/operations, network/network, observe/alerts
---
The Diagnostics page runs the host checks of \`legion doctor\` on every node at once, by asking each node's agent, and shows what each found: whether the node has what Legion requires (for example the kernel modules \`pf\`, \`if_bridge\`, \`if_epair\` and \`if_wg\`, pf's rules calling Legion's anchors, and the ZFS dataset Legion keeps its data in) and what it advises, and how to fix what is missing. Nothing on the nodes is changed from this page. Where pf is not set up to use Legion's rules, the page shows the exact change the fix would make, for you to review before you run it on the node.

The page also downloads a *support bundle*: a file with what someone helping you needs to know about the cluster, without its secrets.

## Opening it

Click **Diagnostics** in the **Observe** section of the side bar, or search for it with **Ctrl+K**. The nodes are asked as soon as the page opens.

## What it shows

### The controls

| Control | What it does |
|---|---|
| **Check again** | Asks every node again. It reads **Asking…** while the nodes answer. |
| **Download a support bundle** | Downloads the support bundle. |

The support bundle holds the cluster's objects without its Secrets, with environment values and anything else that could be secret masked, its alerts, the last hour's events and these findings. Read it before you send it to anyone.

### One section for each node

Each node has a heading with its name (a link to the node) and a tag:

| Tag | Meaning |
|---|---|
| **ready** (green) | Every required check passes. |
| **not ready** (red) | At least one required check fails. |
| **not asked** (red) | The node's agent could not be asked. The reason shows in place of the table. |

Under the heading, a table of checks:

| Column | What it is |
|---|---|
| **Finding** | The result, as \`legion doctor\` labels it. See below. |
| **Check** | The check's ID, for example \`pf.anchors\`. |
| **What was found** | What the check saw on the node. |
| **Fix** | What to do or run to meet it. |

| Finding | Colour | Meaning |
|---|---|---|
| **ok** | Green | The check is met. |
| **FAIL** | Red | A required check is not met. The node cannot work properly until it is. |
| **warn** | Amber | An advised check is not met. The node works, but something is missing or slower. |
| **unsupported** | Amber | An advised check that this host cannot meet. |
| **unknown** | Amber | The check could not tell. |

### The pf fix for review

When a node's \`pf.anchors\` check is not met (its \`/etc/pf.conf\` does not call Legion's anchors), a card **Review the fix for pf on …** shows under that node's table. It shows what \`legion doctor --fix pf\` would do to the node's pf configuration:

| What the card says | What it means |
|---|---|
| **Adds N lines to /etc/pf.conf, marked below; changes no line already there.** | The file as it would be, with each added line marked **+** and highlighted. A note may follow. |
| **… already calls Legion's anchors: pf has not loaded it yet.** | The file is right but pf has not loaded it. The fix loads it and has pf start at boot. |
| **… is left as it is: …** | The fix refuses to change this file, for the reason given, and shows the lines concerned. You must edit it by hand. |
| **Its pf configuration could not be read: …** | The agent could not read the file. |

For a change, the card also says what happens when you run the fix:

| Step | What happens |
|---|---|
| **First** | pf checks the new file (\`pfctl -nf\`). If it refuses it, nothing is written. |
| **The old file** | Kept as a copy beside it, named \`/etc/pf.conf.legion-\` and the time. |
| **Then** | pf is loaded, set to start at boot (\`pf_enable=YES\`) and given the new rules. |
| **The way back** | The command that puts the old file back and reloads pf. |

## Tasks

### How to check the nodes

1. Open **Diagnostics**. The nodes are asked at once.
2. Look for red **not ready** and **not asked** tags.
3. For each **FAIL** or **warn**, read **What was found** and do what **Fix** says on that node.
4. Click **Check again** to see the result.

### How to fix pf on a node

1. Read the **Review the fix for pf on …** card. Check the added lines.
2. Click **Copy** beside **Run on …, as root:** to copy \`legion doctor --fix pf\`.
3. On the node, as root, run the command. It shows the same change again and asks before it changes anything.
4. Back in the console, click **Check again**.

To undo it later, run the command shown under **The way back** on the node.

### How to send a support bundle

1. Click **Download a support bundle**.
2. Open the file and read it. Secrets are left out and likely secret values are masked, but check for anything else you do not want to share.
3. Attach it to your report.

## Permissions

Only the cluster admin can use this page. Other users see **Only the cluster admin diagnoses the nodes.** The page itself changes nothing on the nodes; fixes are run on the node, as root.

## Troubleshooting

| What you see | What it means |
|---|---|
| **not asked** and a reason | The node's agent did not answer: the node may be down, or cut off from the managers. See [Nodes](/docs/cluster/nodes). |
| An error under the buttons | The managers could not ask the nodes. Click **Check again**. |
| **No nodes.** | The cluster has no nodes to ask. |
| **unknown** findings | The agent could not tell, often because a tool it uses is missing or refused. Run \`legion doctor\` on the node for more detail. |
`,z="---\ntitle: Log sinks\nsummary: Ship structured task logs off-node to Loki, OpenTelemetry (OTLP/HTTP), S3, or RFC 5424 syslog with bounded local buffering.\npages: /k/LogSink, /k/LogSink/*\norder: 55\nrelated: apps/resources, observe/alerts, config/secrets, create/apply\n---\nA `LogSink` configures node agents to ship structured task logs off-node to an external collector or object store. Agents tail container logs asynchronously outside the jail stdout/stderr path and buffer batches in a strictly bounded memory and optional disk-spill ring so an unreachable destination never stalls running workloads or `legion logs`.\n\n## Destinations\n\nExactly one destination block is set in `spec`:\n\n- **`loki`**: Grafana Loki HTTP push API (`/loki/api/v1/push`), with optional `authSecret`, `tenantId`, and static `labels`.\n- **`otlp`**: OpenTelemetry OTLP/HTTP JSON (`POST /v1/logs`), with optional `headersSecret`.\n- **`s3`**: NDJSON (gzip-compressed by default) written to a cluster-scoped `BackupTarget` (`target`) or an inline S3 configuration (`inline`), partitioned by namespace, service, date, and node.\n- **`syslog`**: RFC 5424 syslog over `udp`, `tcp`, or `tls` (with optional custom `caSecret`), configurable `facility`, and `appName`.\n\n## Scope and security\n\n- A `LogSink` is namespaced and ships logs only for tasks in its own namespace by default, optionally filtered by `spec.service` and/or `spec.selector`.\n- Setting `spec.allNamespaces: true` ships logs across every namespace and is restricted to the cluster administrator.\n- Credentials (`authSecret`, `headersSecret`, `caSecret`) are resolved strictly from the `LogSink`'s own namespace; referencing a cluster `BackupTarget` via `spec.s3.target` requires read access to `BackupTarget`.\n\n## Opening it\n\n- In the side bar, open **Observe** and choose **LogSinks**. The address is `/k/LogSink`.\n- Choose a sink's name to open its page, `/k/LogSink/<namespace>/<name>`.\n\n## What it shows\n\n### The list\n\n| Column | What it is |\n|---|---|\n| **Name**, **Namespace** | The `LogSink`. |\n| **Destination** | `loki`, `otlp`, `s3`, or `syslog`. |\n| **Scope** | `all namespaces`, the selected services or labels, or every task in the namespace. |\n| **Sent** | Total log lines delivered across reporting nodes. |\n| **Dropped** | Total log lines dropped due to backpressure across reporting nodes. |\n| **State** | `ready`, or `failing` while any node's latest delivery failed. |\n| **Why** | The latest delivery error reported by a node, until delivery succeeds again. |\n\n### A sink's page\n\n**Details** shows the same fields plus total buffered bytes, version, UID, and labels. **YAML** shows the full object, including per-node delivery counters under `status.nodes`.\n\n## Example\n\n```yaml\napiVersion: legion/v1\nkind: LogSink\nmetadata:\n  name: loki-app\n  namespace: default\nspec:\n  service: web\n  loki:\n    url: http://loki.monitoring.svc:3100/loki/api/v1/push\n  buffer:\n    maxMemoryBytes: 4Mi\n    maxDiskBytes: 16Mi\n    batchLines: 200\n    flushInterval: 2s\n```\n",B=`---
title: Overview
summary: The cluster's health in one word, a card for each thing it has, usage history, each node's share used, CARP addresses, Tasks that need attention, running Tasks and quotas.
pages: /
order: 10
related: observe/alerts, observe/availability, cluster/nodes, apps/tasks, config/quotas
---
The Overview is the console's home page. It answers "is anything wrong?" first, then shows what the cluster has and how much of it is used, then lists the Tasks that need a look. Everything on it updates by itself as the cluster changes.

## Opening it

Click **Overview** in the **Observe** section of the side bar, click **Legion** in the top bar, or press **g** then **o**.

## What it shows

The page has, from the top: a header, the health card, the status cards, **History**, and, where there is something to show, **Nodes**, **CARP virtual IPs**, **Needs attention**, **Running jail tasks** and **Quotas**.

### The header

| Element | What it is |
|---|---|
| **sampled** and a time | When the nodes' usage reports were last read. Hover over it for this explanation. |
| **Deploy** | Opens [Deploy](/docs/create/deploy). |

### The health card

The health card says in one word how the cluster is:

| Word | Colour | When |
|---|---|---|
| **Healthy** | Green | Every node is ready, a leader is elected and there are no alerts. The line under it reads **Every node ready, a leader elected, nothing to act on.** |
| **Degraded** | Amber | There is a warning alert, or a node is not ready. The line under it gives the count of alerts, or of nodes not ready. |
| **Unhealthy** | Red | No manager leads, or there is a critical alert. With no leader the line reads **No manager leads: the cluster takes no changes until a majority of managers reach each other.** |

Beside the word:

- **Quorum** says how many managers vote, how many make a quorum, and how many the cluster can lose, for example "3 managers, quorum 2, can lose 1". If managers are not ready, it adds how many.
- **Alerts** says how many are open, with a link to [Alerts](/alerts), or **none**.

When there are alerts, the card lists the first five, each with its severity and a link to what it is about. **All** and a count links to the rest.

### The status cards

Each card has a figure, a line saying what it means, and a link to where more is shown. Some cards have a meter: green under 75%, amber from 75%, red from 90%.

| Card | What it shows | Who sees it |
|---|---|---|
| **Nodes** | How many nodes are ready out of all of them, and the names of those not ready. Links to **All nodes**. | The cluster admin. |
| **Managers** | **Leader elected** or **No leader**, how many managers there are, the Raft term and the store version, and each manager's address with tags: **leader**, **learner** (not yet voting), **witness** (votes, runs no Tasks, never leads). For the cluster admin it links to **Operations**, and a witness has a **Remove** button: it asks for the witness's name typed, then takes it out of the managers, as \`legion delete node NAME\` does. | Everyone. |
| **Availability** | How many single points of failure were found: risks, warnings, or **No single point of failure**, with the first finding. Links to **What and how to fix** on [Availability](/docs/observe/availability). | Everyone, once the check has answered. |
| **Workloads** | How many Services there are, how many Tasks run, how many are in each other state, and how many Volumes. Red when a Task failed. Links to **Services**. | Everyone. |
| **CPU** | For the cluster admin: the share of the nodes' CPU for Tasks that Tasks use now, in cores. For others: the CPU the Tasks you can see use, in percent of one CPU. | Everyone. |
| **Memory** | For the cluster admin: the share of the nodes' memory for Tasks that Tasks use now. For others: the memory the Tasks you can see use. | Everyone. |
| **Storage** | How full the nodes' ZFS pools are. Links to **Volumes**. | Everyone, when the pools report space. |
| **Pool I/O** | Bytes read and written per second over every node's pool, and the operations per second. Links to **Disk usage**. | When there is I/O. |
| **Network** | Bytes received and sent per second over every node. Links to **Network**. | When there is traffic. |

### History

Charts of CPU, memory, ZFS pool use, network throughput and pool I/O over time, for the namespace chosen (or all you can see). The buttons beside the **History** heading choose how far back: 1 hour, 6 hours, 1 day, 7 days or 30 days. CPU is in percent of one CPU.

### Nodes

For the cluster admin, a card for each node: its name (a link to the node), its state, its role, its address, and its availability when it is not active (for example **drain** or **pause**). Meters show the CPU and memory its Tasks use and its ZFS space. Under them: how many Tasks run there, its load over 1, 5 and 15 minutes, and its network traffic (↓ received, ↑ sent).

### CARP virtual IPs

Shown when a namespace is chosen and its Services have load balancer addresses. One row for each address.

| Column | What it is |
|---|---|
| **Service** | The Service the address belongs to. |
| **Address** | The virtual IP. |
| **VHID** | The CARP virtual host ID. |
| **Nodes** | Each node taking part, with its CARP state (green for the one holding the address, **master**; amber for the others) and its skew. |

### Needs attention

The running Tasks that are **pending** or **failed**, failed first.

| Column | What it is |
|---|---|
| **Task** | The Task's namespace and name, a link to it. |
| **State** | **pending** or **failed**. |
| **Why** | The Task's message: why it waits or failed. |
| **Workbench** | **Logs** opens its logs in the workbench. |

### Running jail tasks

Every running Task, twelve to a page.

| Column | What it is |
|---|---|
| **Task** | The Task's namespace and name, a link to it. |
| **Service** | The Service it belongs to, or a dash. |
| **On node** | The node it runs on. |
| **Address** | Its IP address. |
| **Workbench** | **Logs** opens its logs in the workbench; **Shell** opens a shell in its jail. |

Each table has a search box with a count above it, column headings that sort when clicked, and page buttons under it when it is longer than a page.

### Quotas

Each quota of the namespace chosen, or of every namespace you see, with a bar of how much is used: amber from 75%, red from 90%. See [Quotas](/docs/config/quotas).

## Tasks

### How to find out why the cluster is not healthy

1. Read the line under the health word.
2. If it lists alerts, click one to go to what it is about, or click **Alerts** for all of them.
3. If it says nodes are not ready, look at the **Nodes** card or the node cards to see which.
4. If it says no manager leads, see [High availability](/docs/concepts/high-availability).

### How to look at a failing Task's logs

1. In **Needs attention**, find the Task. Type part of its name in the search box if the table is long.
2. Read **Why**.
3. Click **Logs**. The logs open in the workbench and stay open as you move to other pages.

### How to open a shell in a running Task

1. In **Running jail tasks**, find the Task.
2. Click **Shell**. A terminal opens in the workbench.

## Permissions

Anyone signed in can read the Overview. It shows the namespaces you may read. The **Nodes** card, the node cards and the cluster's share of CPU, memory and pool space need the cluster admin. **Shell** needs the \`edit\` or \`admin\` role in the Task's namespace; otherwise it is disabled, and hovering over it says why.

## Troubleshooting

| What you see | What it means |
|---|---|
| **Unhealthy** with **No manager leads** | A majority of the managers cannot reach each other. Running Tasks carry on, but nothing is placed, moved or changed. |
| The **Managers** card shows **…** or an error | The console has not yet heard the managers' status, or cannot. The error says why. |
| **No usage heard in the last hour: nothing ran, or the leader started since.** | The charts have no samples. Usage is kept by the leading manager; a new leader starts afresh. |
| **No tasks ran in … in the last …, so there is no CPU or memory to show.** | There were no Tasks in that time. Choose a longer range or another namespace. |
| **… has no quota.** or **No namespace you can see has a quota.** | No quota is set. |
| The node cards are missing | You are not the cluster admin, or no nodes are listed. |
| A **Not current** banner above the page | The live streams stopped; what you see may be out of date until they reconnect. |
`,V=`---
title: Topology
summary: A live map of one namespace, from Routes and published ports through Services and their pods to Volumes, with what may reach what, the connections seen, database replication and Volume copies, and menus to act on each part.
pages: /topology
order: 40
related: network/network, network/network-policies, network/routes, apps/services, storage/volumes, concepts/replication, concepts/volume-replication
---
The Topology page draws one namespace as a graph. From left to right: the ways in from outside (Routes and published ports), the Services, the pods that run them (jails or bhyve VMs), and the Volumes they use. Arcs between Services show what may connect, as the nodes' packet filter (pf) enforces it, or the connections the nodes actually saw. Arrows show a replicated database's log streaming from its primary to its replicas, and, grouped by node, each Volume's copy on another node. A side panel lists one Service's pf rules, connections, addresses and Volumes.

The map is live. It changes as Services, Tasks, Routes and Volumes change, as CARP moves an address, and as new connections are seen. You can also act from it: right-click anything for a menu, or, with pods grouped by node, drag a Service or Volume onto a node to move it there.

## Opening it

Click **Topology** in the **Observe** section of the side bar, or press **g** then **t**.

The page shows the namespace chosen in the top bar. With **All I can see** chosen, it shows the first namespace you may see that has Services: for the cluster admin, the first of every namespace; for others, the first they have a role in. If none has Services, it shows the first of them, or \`default\`. The heading says which: **Topology:** and the namespace's name. To look at another namespace without changing the top bar, type its name in **another namespace** (the field suggests the namespaces you may see) and click **Show**. Clear the field and click **Show** to follow the top bar again.

## What it shows

### The header

| Control | What it does |
|---|---|
| **−** and **+** | Zoom out and in, from 60% to 160%. The percentage shows between them. |
| **Reset** | Back to 100%. |
| **another namespace** and **Show** | Shows another namespace. |

### The controls above the map

| Control | What it does |
|---|---|
| **Inspect PF rules for Service:** | A button for each Service. Click one to show it in the side panel and ring it on the map; click it again to clear. Clicking a Service's ring on the map does the same. Until you pick one, the panel shows the first Service, without a ring. |
| **Group pods by:** **Service** or **Node** | Draws each Service's pods beside it, or in a box for each node. The choice is kept in your browser. |
| **Arcs:** **Allowed** or **Seen** | Arcs for what may connect (the pf rules), or for the connections the nodes saw in the last minute and a half. **Seen** is the default. The choice is kept in your browser. |
| Node colours | With pods grouped by Service and more than one node, a key of each node's colour. Each pod and Volume has a stripe in its node's colour. |

### The columns

| Column | What is in it |
|---|---|
| **INGRESS / ROUTES** | Each Route to a Service of the namespace, then each published port, then one box for traffic from elsewhere. |
| **SERVICES** | Each Service, as a ring. |
| **PODS (JAILS / VMS)**, or **NODES / PODS** when grouped by node | Each Service's current pods. |
| **VOLUMES** | Each Volume of the namespace and each Volume a Service names. This column is left out when there are none. |

### Routes and published ports

A **Route** box has a globe icon, the Route's host and path, and **Route** with its name under it. An arrow goes to its Service.

A **published port** box has a plug icon and reads, for example, \`:30080 → 80\`: the port it is published on, then the Service's port. The line under it says where it is answered: **on every node** (the routing mesh, \`ingress\`), **on nodes running it** (\`host\`), or **not published yet** (the box is dashed until the cluster gives it a port).

The last box in this column stands for traffic from elsewhere: **other namespaces** with **Allowed** arcs (what pf lets in from outside the namespace), or **outside the namespace** with **Seen** arcs (connections from other namespaces, nodes, Jobs and clients outside the cluster). It shows only when there are such arcs.

### Services

Each Service is a ring with an icon for its kind of workload. Under it: its name, with its first container port (for example \`web :8080\`), and how many Tasks are ready out of how many it wants (for example **2/3 ready**), or **not yet placed**.

| Ring and lamp | Meaning |
|---|---|
| Grey ring | Every Task it wants is ready, or it wants none. |
| Amber ring | Some of its Tasks are not ready. |
| Red ring | None of its Tasks are ready. |

The small lamp at the ring's top right has the same colour. A dashed blue halo marks the Service shown in the side panel.

Click a Service's ring to show it in the side panel; with the keyboard, focus it with **Tab** and press **Enter**. To open its page, double-click it, hold **Ctrl** (or **Cmd** on a Mac) as you click it, click its name at the top of the side panel, or choose **Open** in its menu.

### Pods

Each pod box is one Task: what runs, or last tried to, in each of a Service's slots. A failed Task that has been replaced is not drawn; if a slot has no live Task, its newest failed one is.

| Part | What it shows |
|---|---|
| Box and dot colour | Green: running. Red: failed or rejected. Amber: anything else (pending, starting, paused…). |
| First line | The Task's name. |
| Second line | **jail** or **bhyve**, then its IP address (or its state, or \`paused\`), then its node when grouped by Service. |
| Coloured stripe on the left | Its node's colour, when there is more than one node and pods are grouped by Service. |
| **primary** or **replica** tag | For a replicated database's members: which one takes writes (**primary**, filled) and which follow it (**replica**, outlined). The pod's name gives its ordinal, not its role, which a failover or switchover changes. The tag follows the Service's replication status. |

A grey line joins each Service to its pods.

### Volumes

Each Volume box has a disk icon, the Volume's name and a line under it:

| Line | Meaning |
|---|---|
| **Volume on …** | The node its data is on. |
| **on …, copy on …** | The node its data is on, and the node holding its replica. |
| **Volume** | Its data is on no node yet. |
| **lost** | It was lost with its node. The box is red. |
| **missing** | A Service names it, but no such Volume exists. The box is red. |

A dotted line joins each pod to each Volume it mounts; a Service with no pods draws the line from the Service. A stateful Service's claimed Volumes, one per ordinal, are joined to the pod of that ordinal. A red dotted line means the Volume's data is on another node than the pod: the pod cannot mount it there until it moves. Hover over the line to see both nodes.

### Node boxes

With **Group pods by:** **Node**, the pods column has a box for each node, with its colour's dot, its name and, on the right, its role, state, and availability when not active (for example **worker · ready · drain**). The box is red when the node is down and amber when it is in another state than ready. **no pods of this namespace** shows in a node's box when none of the namespace's pods run there. Pods not yet on a node are in a dashed box, **not placed yet**.

The cluster admin sees every node. Other users see a box only for the nodes the namespace's pods run on.

### Arcs between Services

| Arcs | Drawn as | Meaning |
|---|---|---|
| **Allowed** | Dashed blue arrows | The source Service may open connections to the target, as the nodes' pf enforces the namespace's NetworkPolicies. Hover over one to see the ports, or **all ports**. |
| **Seen** | Solid blue arrows, wider for more | Connections the nodes' pf saw open or close in the last minute and a half. Hover over one to see the ports and the number of connections. |

With **Allowed**, if every Service may reach every other, no arcs are drawn and the map says **Every service may reach every other (the namespace is not isolated by policy).** The same list is on the [Network](/network) page.

### Database replication arrows

For a stateful Service whose members replicate a database, a green arrow goes from the primary's pod to each replica's pod, along the right side of the pods. Hover over it to see whether replication is synchronous or asynchronous and how far behind the replica is, for example "db-0 streams its log to db-1 (asynchronous), 4.0 KiB behind". A dashed amber arrow means the replica is not streaming yet. Both pods must be on the map for the arrow to show. See [Database replication](/docs/concepts/replication).

### Volume copy arrows

With pods grouped by node, a dashed arrow goes from each ZFS Volume with a replica to the box of the node that holds the copy. Hover over it to see the replica's state and how long ago it was last copied. See [Volume replication](/docs/concepts/volume-replication).

### The legend

Under the map, the legend explains the colours: **Ready / Running**, **Starting / Partial** and **Failed / Lost**. It adds an entry for each other kind of line when one is drawn: **Volume on another node than its pod**, **Database log streamed, primary to replica (WAL)**, **Volume's copy on another node (ZFS replica)**, **Shown in the panel**, and the arcs in use. Its last entry says what a click does: a Service is shown in the panel, anything else opens its page.

### The side panel

The panel shows one Service: the one you clicked on the map or picked with its button, else the first. On a narrow window it moves under the map.

| Part | What it lists |
|---|---|
| Name and ready count | The Service, a link to its page. |
| **Inbound PF allow rules** | Who may connect to it and on which ports: other Services, or **other namespaces**. **Isolated: no inbound peers allowed.** when none may. |
| **Outbound PF allow rules** | Which Services of the namespace it may connect to, and on which ports. **No intra-namespace outbound edges.** when none. |
| **Connections seen** | Connections into it (←) and out of it (→) in the last minute and a half: the other end (a Service, a Job, a node, other namespaces, or outside, with how many clients), the port, whether it went **to its service address**, **to a published port** or **to the task**, and how many connections. **None in the last minute and a half.** when none. |
| **CARP VIPs** | Its load balancer addresses, with their vhid. |
| **Published ports** | Each published port, the Service port it leads to, and where it is answered. |
| **Ingress Routes** | Each Route to it, a link to the Route. |
| **Mounted Volumes** | Each Volume it uses, a link to the Volume. |

## Tasks

### How to move around the map

- Drag an empty part of the map to pan it, as with a map. With pods grouped by Service, dragging a Service or Volume pans the map too.
- Hold **Ctrl** and turn the mouse wheel (or pinch) to zoom. Or use **−**, **+** and **Reset**.
- Click a Service to show it in the side panel. Double-click it, or Ctrl+click it, to open its page.
- Click a Route, port, pod, Volume or node to open its page.
- Hover over the map to see what dragging does in the current grouping, and over a line to see what it stands for.

### How to see what may reach a Service

1. Choose **Arcs:** **Allowed**.
2. Click the Service on the map, or its button after **Inspect PF rules for Service:**.
3. Read **Inbound PF allow rules** and **Outbound PF allow rules** in the side panel.

To change what may connect, edit the namespace's NetworkPolicies. See [NetworkPolicies](/docs/network/network-policies).

### How to see which connections are really made

1. Choose **Arcs:** **Seen**.
2. Look at the solid arcs; wider ones carried more connections.
3. Click a Service and read **Connections seen** in the side panel for the other ends, ports and counts.

The leading manager asks every node for its connections every 10 seconds, and the map changes when they do.

### How to open a menu on a part of the map

Right-click a Route, published port, Service, pod, Volume or node box. With the keyboard, focus it with **Tab** and press the menu key or **Shift+F10**. In the menu, **Up** and **Down** move, **Right** opens a submenu, **Left** or **Escape** goes back, and **Enter** chooses. Entries you may not use are disabled; hover over one to see why.

| On | Menu entries |
|---|---|
| A Service | **Open**, **Start** or **Stop**, **Pause** or **Resume**, **Restart**, **Scale** (0 to 5), **Move to**, **Duplicate onto**, **Protect its data** (when it mounts a Volume), **Roll back**, **Logs**, **Events**, **Edit YAML**, **Delete**. |
| A pod | **Open**, **Logs**, **Console**, **Events**, **Its Service**. |
| A node box | **Open**, **Activate**, **Pause**, **Drain**, and **Lead** on a manager that does not lead. |
| A Volume | **Open**, **Protection**, **Snapshots and backups**, **Move to**. The last two only for a ZFS Volume: another driver's data is kept, snapshotted and backed up where it lives. |
| A published port | **Open in browser** (with \`https://\` or \`http://\`), **Copy address**, **Its Service**, **Edit ports**, **Stop publishing**. |
| A Route | **Open**, **Open in browser**, **Copy address**, **Its Service**, **Edit YAML**, **Delete**. |

What each entry does, and what it asks first:

| Entry | What it does |
|---|---|
| **Stop** | Asks, then stops the Service: its Tasks go, its spec stays for **Start**. |
| **Start** | Starts a stopped Service again. |
| **Pause** and **Resume** | Pause the Service's Tasks, or let them run again. |
| **Restart** | Asks, then replaces its Tasks, as an update replaces them. |
| **Scale** | Sets the number of replicas, 0 to 5. The current number is marked **(now)**. More than one is disabled for a Service that mounts a Volume, as more replicas would share its data. Disabled for a global Service, which runs a task on every node, and for an autoscaled one, whose autoscaler sets the count. |
| **Move to** | Moves the Service to a node: any that takes tasks, other than the one it is pinned to or the one all its tasks are on. Dropping it on the node it is on already moves nothing. See [How to move a Service to another node](#how-to-move-a-service-to-another-node). |
| **Duplicate onto** | Makes a copy of the Service on a node. See [How to duplicate a Service onto a node](#how-to-duplicate-a-service-onto-a-node). |
| **Protect its data** | Opens its first Volume's **Protection** tab with a replica filled in. |
| **Roll back** | Asks, then rolls the Service back to its spec before its latest update. Disabled when there is no update to roll back. |
| **Logs**, **Events** | Open the Service's or Task's page at those tabs. **Console** opens the Task's terminal tab. |
| **Edit YAML**, **Edit ports** | Open the object in [Apply YAML](/docs/create/apply). |
| **Delete** | Asks you to type the name, then deletes the Service (its Tasks are stopped and removed) or the Route. For a Service the dialog first checks what deleting it would do. |
| **Activate**, **Pause**, **Drain** | Ask, then set the node's availability: active takes new Tasks; pause takes none, its Tasks stay; drain moves its Tasks to other nodes. The drain dialog first checks what would move and what would block it. |
| **Lead** | Asks, then makes that manager the leader. For about 20 seconds nothing is placed or changed while the leader hands over; no node goes down and running Tasks carry on. |
| **Open in browser** | Opens the port at the address you reach the console at (any node answers a port published on every node), or the Route's URL. Disabled for a port not published yet, for a port that is not TCP, and for a Route whose host is a wildcard. |
| **Copy address** | Copies the address or URL. |
| **Stop publishing** | Asks, then removes the port's publishing from the Service. It is still reached inside the cluster. |

### How to move a Service to another node

1. Choose **Group pods by:** **Node**.
2. Drag the Service's ring onto the node's box. A label follows the pointer with the Service's name and the node under it, and the node's box is outlined. Only a node that is ready and active takes the drop, as in **Move to**. Or right-click the Service, choose **Move to**, and pick the node; that works in either grouping.
3. The dialog says what happens and checks it first: which Tasks stop, which Volumes move from which node to which and how much data, and anything that would block the move.
4. Click **Move**.

The Service is pinned to that node (its placement gets \`node.name == NODE\`, replacing any other node pin). If it mounts Volumes, their data is copied to the node first; the Service stops for the switch-over, then runs there. Every other Service that shares one of those Volumes moves with it, and the dialog names them. Only nodes that are ready and active are offered.

### How to move a Volume to another node

1. Choose **Group pods by:** **Node**.
2. Drag the Volume's box onto the node's box (one that is ready and active), or right-click it and choose **Move to** in either grouping.
3. Read the check in the dialog, then click **Move**.

Its data is copied there; what uses it stops for the switch-over. Progress shows in the workbench's status line and **Activity** tab.

### How to duplicate a Service onto a node

1. Right-click the Service and choose **Duplicate onto**, then the node.
2. Read the dialog and click **Duplicate**.

The copy is named after the Service and the node, for example \`web-node2\`, and is pinned to that node. Each Volume it mounts is snapshotted and cloned under a new name (for example \`data-node2\`) and moved to that node, so the copy runs on its own data from then on, with one replica. The copy publishes no ports and holds no load balancer address.

## Permissions

Anyone who may read the namespace can open the map. Menu entries that change a Service, Volume, Route or port need the \`edit\` or \`admin\` role in the namespace; without it they are disabled with the reason, and dragging a Service or Volume pans the map instead. Dragging onto a node needs the cluster admin too, as only the admin sees which nodes take tasks. A node's **Activate**, **Pause**, **Drain** and **Lead** need the cluster admin. Only the cluster admin sees every node; others see only the nodes the namespace's pods run on.

## Troubleshooting

| What you see | What it means |
|---|---|
| **No services in …** | The namespace has no Services, or you typed a namespace that does not exist. |
| An error under the description | A list could not be read, often because you have no role in the namespace. |
| **Connections: …** | The connections seen could not be followed. The rest of the map is still current. |
| **Node … did not say its connections: …** | One node did not answer; its connections are missing from **Seen**. |
| **No connections of these services seen in the last minute and a half.** | Nothing connected to or between the Services lately. |
| Dragging a Service or Volume pans the map | Pods are grouped by Service, so there are no node boxes to drop on (choose **Group pods by:** **Node**, or use **Move to** in its menu); or your role does not let you change the namespace. The map's hint says which. |
| A drop on a node box does nothing | The node is not ready and active, so it takes no tasks. |
| A red dotted line to a Volume | The Volume's data is on another node than the pod using it. Move the Volume, or the Service, so they are on one node. |
| A dashed amber replication arrow | The replica is not streaming from the primary yet, for example while it is being copied. |
`,H=`---
title: Glossary
summary: The terms the console and these topics use, each defined in a few sentences, in alphabetical order.
order: 20
related: start/index, concepts/high-availability, concepts/replication, concepts/volume-replication
---
The words below are Legion's own, or are used in a sense particular to Legion. Where a topic covers the term in depth, the definition links to it.

## A

### Activity

The cluster's long operations, such as drains, Volume moves, restores and replica copies, with their stage and the bytes sent. The workbench's status line shows what runs now, and its **Activity** tab lists them. See [Operations](/docs/cluster/operations).

### Admin role

The \`admin\` role in a namespace: everything \`edit\` allows, and managing the namespace's RoleBindings. It is not the same as the cluster admin. See [Signing in and roles](/docs/start/signing-in#roles).

### Alert

Something the managers found that needs acting on now, such as a node down or a Task crash-looping. Each has a severity, **critical** or **warning**, and ends by itself when its cause is gone. See [Alerts](/docs/observe/alerts).

### AlertReceiver

A cluster-wide object that sends chosen alerts somewhere (a webhook, ntfy or mail) as each is raised and as it clears. See [AlertReceivers](/docs/config/alert-receivers).

### Anti-affinity

A placement rule that keeps a Service's Tasks off the nodes where another Service's (or its own) Tasks run. It can be preferred, or required. See [Preferred placement](/docs/concepts/preferred-placement).

### App

A ready-to-deploy application from the catalog on the **Apps** page, deployed as a stack. See [Apps](/docs/create/apps).

### Availability (node)

Whether a node takes Tasks: **active** (takes new Tasks), **pause** (takes no new Tasks, its Tasks stay) or **drain** (takes none, and its Tasks move to other nodes). See [Nodes](/docs/cluster/nodes).

### Availability (page)

The console page listing the cluster's single points of failure: what would stop, or lose data, if one machine were lost. See [Availability](/docs/observe/availability).

## B

### BackupTarget

A cluster-wide object naming where Volume backups go: an S3-compatible bucket, a ZFS host over SSH, or a directory on a node. A Volume's backup schedule names its target. See [Backup targets](/docs/storage/backup-targets).

### bhyve

FreeBSD's hypervisor. A pod whose container asks for a VM runs as a bhyve virtual machine instead of a jail.

### Build

An object that builds an image from a Containerfile on a node, with nothing but the FreeBSD base system, and can push it to a registry. See [Builds](/docs/storage/builds).

## C

### CARP

FreeBSD's Common Address Redundancy Protocol. Legion uses it to keep a load balancer address (a VIP) on one ready node at a time and move it to another when that node is lost.

### Claim

A volume in a stateful Service's pod written as \`claim: { size }\`. Each ordinal gets a Volume of its own, named \`<claim>-<service>-<ordinal>\`, which Legion makes and keeps when the Service shrinks.

### Cluster admin

The identity in \`admin.pem\` (and the managers). It has every right in every namespace and alone acts on cluster-wide objects: Namespaces, Nodes, ImagePolicies, AlertReceivers and BackupTargets.

### Config

A namespaced object holding configuration data that pods can mount as files or read as environment values. Unlike a Secret, a \`view\` user may read it. See [Configs](/docs/config/configs).

### Constraint

A placement rule a node must meet for a Service's Tasks to run there, for example \`node.name == n1\` or a label match. Moving a Service on the Topology page sets a \`node.name\` constraint.

### CronJob

An object that makes a Job on a schedule, with a policy for runs that overlap and a limit on the history kept. See [CronJobs](/docs/apps/cronjobs).

## D

### Drain

Setting a node's availability to drain: it takes no new Tasks, and its Tasks, and the stateful Volumes they use, move to other nodes. See [Nodes](/docs/cluster/nodes).

## E

### Edit role

The \`edit\` role in a namespace: everything \`view\` allows, and reading Secrets, creating, changing and deleting objects, and opening a shell in a Task.

## F

### Failover

A replica taking over when the primary (of a database, or a Volume's data) is lost. It is automatic by default for replicated databases; for Volume replicas it is automatic only with \`failover: automatic\`. See [Database replication](/docs/concepts/replication) and [Volume replication](/docs/concepts/volume-replication).

### Fencing

Making sure an old primary has stopped (or is cut off) before a replica takes over, so that two copies never take writes at once.

## G

### Global service

A Service in \`mode: global\`: one Task on every node that may run it, rather than a set number of replicas.

## I

### Image

An OCI image a pod runs, pulled from a registry into the node's ZFS pool. Legion runs FreeBSD-native images, and Linux images through FreeBSD's Linux compatibility. See [Images](/docs/storage/images).

### ImagePolicy

A cluster-wide object that says which images may run: repository patterns, the public keys their signatures must match, and whether to enforce or only warn. See [ImagePolicies](/docs/config/image-policies).

### Ingress

Two related things. Publishing a Service's port with \`publish: ingress\` makes every node answer it (the routing mesh). Nodes started with an ingress listener serve Routes: HTTP and HTTPS by host and path. See [Routes](/docs/network/routes).

## J

### Jail

FreeBSD's lightweight container. Most pods run as jails.

### Job

An object whose Tasks run to completion rather than for ever. Its output is kept until its Task is deleted. See [Jobs](/docs/apps/jobs).

## L

### Label

A \`key=value\` pair on an object or a node, used to select, group and place things. Nodes are labelled with \`legion node label\`.

### Leader

The manager that currently decides for the cluster: it writes every change to the replicated store and places Tasks. A new one is elected if it is lost, as long as a quorum remains.

### Learner

A manager that has joined Raft but does not vote yet, while it catches up. It becomes a voter once it has.

### LogSink

A namespaced object (or cluster-wide when \`allNamespaces: true\` is set by the cluster admin) that configures node agents to ship structured JSON task logs off-node to Loki, OpenTelemetry (OTLP/HTTP), S3, or RFC 5424 syslog with bounded local buffering. See [Log sinks](/docs/observe/log-sinks).

### Load balancer address

A Service's \`endpoint.loadBalancer\` address: a VIP held by one ready node at a time through CARP, so clients have one address that survives losing a node.

## M

### Manager

A node that takes part in Raft and keeps the cluster's store. Managers also serve the API and the console. A manager can run Tasks too.

### maximumLag

In a replicated database's settings, how far behind the primary a replica may be and still be chosen by automatic failover. A replica further behind is passed over.

## N

### Namespace

A cluster-wide object that groups namespaced objects (Services, Volumes, Secrets…) and the rights over them. RoleBindings, quotas and NetworkPolicies apply per namespace. See [Namespaces](/docs/config/namespaces).

### NetworkPolicy

A namespaced object saying which pods may connect to which, on which ports. The nodes enforce policies with pf. Without one, every Service of a namespace may reach every other. See [NetworkPolicies](/docs/network/network-policies).

### Node

A FreeBSD machine in the cluster. Each runs Legion's agent; a node is a manager or a worker. See [Nodes](/docs/cluster/nodes).

## O

### onPartition

A pod setting for what happens when its node is cut off from the managers: \`run\` (the default) keeps it running, \`stop\` stops it, so that a replacement elsewhere can safely take over its data. See [Network partitions](/docs/concepts/partitions).

### Ordinal

A stateful Service's Task number, from 0. Each ordinal has a stable name, \`<service>-<n>\`, its own hostname and DNS name, and its own claimed Volumes.

## P

### pf

FreeBSD's packet filter. Legion writes pf rules on each node to enforce NetworkPolicies, publish ports and route traffic; \`legion doctor\` checks that pf calls Legion's anchors. See [Diagnostics](/docs/observe/diagnostics).

### Pod

What one Task runs: one or more containers sharing an address, as a jail or a bhyve VM.

### Primary

Of a replicated database: the member that takes writes. Legion decides which member it is and records it in its store. Of a Volume: the node holding the data in use, as against its replica.

### Published port

A Service's port opened outside the cluster: on every node (\`publish: ingress\`) or on the nodes running its Tasks (\`publish: host\`).

## Q

### Quorum

A majority of the voting managers. With a quorum, a leader can be elected and changes can be made; without one, running Tasks carry on but nothing is placed or changed.

### Quota

A namespace's limits on what its objects may use, such as CPU, memory and storage. See [Quotas](/docs/config/quotas).

## R

### Raft

The protocol the managers use to agree on one copy of the cluster's store. It elects a leader and needs a quorum to make changes.

### Replica

Of a Service: one of the copies it runs (\`replicas: 3\` runs three). Of a replicated database: a member that streams the log from the primary and can take over. Of a Volume: a copy of its data on another node. See [Volume replication](/docs/concepts/volume-replication).

### RoleBinding

A namespaced object that gives a user or a group one role (\`view\`, \`edit\` or \`admin\`) in its namespace. See [Access and RoleBindings](/docs/config/access).

### Route

A namespaced object that sends HTTP or HTTPS requests for a host and path to a Service's ready Tasks, through the nodes' ingress listeners. It can keep its certificate filled from Let's Encrypt. See [Routes](/docs/network/routes).

## S

### Secret

A namespaced object holding sensitive data, such as passwords and keys, that pods mount or read. Only \`edit\` and \`admin\` roles may read Secrets. See [Secrets](/docs/config/secrets).

### Service

A namespaced object that keeps a number of identical Tasks running from one pod spec, gives them one address and DNS name, and replaces them when they fail or are updated. See [Services](/docs/apps/services).

### Slot

One place in a Service for a Task: a replicated Service has one per replica, a global Service one per node. A slot runs at most one current Task at a time, named \`<service>-<slot>-<n>\`; a replacement keeps the slot and counts up \`n\`.

### Stack

A set of Services, Volumes and other objects deployed together from a Compose file or an app, and stopped, started or removed together. See [Stacks](/docs/apps/stacks).

### Stateful service

A Service in \`mode: stateful\`, for databases and the like: its Tasks have ordinals with stable names, each with its own claimed Volumes, and start, update and shrink one at a time in order.

### Store version

A number that grows with every change written to the cluster's store. The top bar's Raft pill shows it.

### Switchover

Handing the primary role of a replicated database to a chosen replica on purpose, with no data lost (\`legion replication switchover\`).

## T

### Taint

A mark on a node that keeps Tasks off it unless they tolerate it. Its effect is \`NoSchedule\` (no new Tasks), \`PreferNoSchedule\` (only if nowhere else) or \`NoExecute\` (running Tasks are evicted too).

### Task

One run of a pod on a node: a Service's or Job's unit of work. A Task has a state (pending, assigned, starting, running, complete, failed…), an address, logs and events. See [Tasks](/docs/apps/tasks).

### Term

The Raft election number. It grows by one each time a new leader is elected.

## V

### View role

The \`view\` role in a namespace: reading every object except Secrets, and Task logs.

### VIP

A virtual IP address. Each Service has one inside the cluster that reaches its ready Tasks. A load balancer address is a VIP outside it, moved between nodes by CARP. Managers can also share one for the API.

### Volume

A namespaced object for data that outlives Tasks. A ZFS Volume's data is a dataset on one node's pool, and can be moved, snapshotted, backed up and replicated to another node; other drivers keep data on network storage. See [Volumes](/docs/storage/volumes).

### Voter

A manager that votes in Raft elections and counts towards the quorum. Full managers and witnesses vote; learners do not yet.

## W

### WAL

The write-ahead log of a database such as PostgreSQL. A replicated database's replicas stream it from the primary; the Topology page draws this as an arrow from the primary's pod to each replica's. It can also be archived to a BackupTarget.

### Witness

A manager that votes in Raft but runs no Tasks and never leads. Two full managers and a witness on any small FreeBSD machine make three voters, so the cluster survives losing any one of them. See [High availability](/docs/concepts/high-availability).

### Worker

A node that runs Tasks but is not a manager.

### Workbench

The strip at the bottom of every console page, holding tabs that stay open across pages: logs, shells, Build logs, events and Activity. See [The console at a glance](/docs/start/tour#the-workbench).

## Z

### ZFS replica

A copy of a ZFS Volume's data kept on another node, refreshed every so many seconds by sending only what changed. It can take over if the node holding the data is lost. See [Volume replication](/docs/concepts/volume-replication).
`,U=`---
title: Keyboard shortcuts
summary: Every keyboard shortcut and g chord in the console, and the keys that work in its menus, trees, tables and dialogs.
order: 10
related: start/command-palette, start/tour, observe/topology
---
The console can be used from the keyboard alone. This topic lists every shortcut. Press **?** on any page to see the main ones in the console itself.

## Global shortcuts

These work on every page once you are signed in. Apart from **Ctrl+K**, they do nothing while you type in a field, while the focus is in a terminal or a dialog, or while the command palette or the shortcuts list is open. They are also ignored when you hold **Ctrl**, **Alt** or **Cmd** (other than for **Ctrl+K**).

| Keys | What they do |
|---|---|
| **Ctrl+K** (or **Cmd+K**) | Opens or closes the [command palette](/docs/start/command-palette): jump to a page or object, or run an action. Works even in a field. |
| **?** | Shows the list of keyboard shortcuts. |
| **F1** | Opens this page's topic in the Codex. Works even in a field. |
| **/** | Puts the cursor in the page's filter or search box, with its text selected. If the page has none, in the side bar's **Filter menu…** box. |
| **[** | Hides or shows the side bar. |

## Go to a page: the g chords

Press **g**, let go, then press the second key within about a second.

| Keys | Page |
|---|---|
| **g** then **o** | Overview |
| **g** then **a** | Alerts |
| **g** then **t** | Topology |
| **g** then **n** | Network |
| **g** then **v** | Volumes |
| **g** then **i** | Images |
| **g** then **b** | Builder |
| **g** then **s** | Stacks |
| **g** then **d** | Deploy |
| **g** then **y** | Apply YAML |
| **g** then **h** | The Codex |
| **g** then **c** | Operations (the cluster admin only) |

## Reordering

| Keys | Where | What they do |
|---|---|---|
| **Alt+Up**, **Alt+Down** | A pinned page in the side bar | Moves the pinned page up or down. |
| **Alt+Left**, **Alt+Right** | A workbench tab | Moves the tab left or right. |

## The command palette

| Keys | What they do |
|---|---|
| **Up**, **Down** | Choose the previous or next entry. The list wraps round. |
| **Enter** | Runs the chosen entry. |
| **Escape** | Closes the palette. |

## The side bar's object trees

In the **Namespaces** and **Nodes** views of the side bar:

| Keys | What they do |
|---|---|
| **Up**, **Down** | Move to the previous or next entry. |
| **Right** | Opens a closed branch, or moves into an open one. |
| **Left** | Closes an open branch, or moves to the parent. |
| **Home**, **End** | Move to the first or last entry. |
| **Enter** | Opens the entry's page. |

## The workbench

| Keys | Where | What they do |
|---|---|---|
| **Left**, **Right** | A workbench tab | Show the previous or next tab. |
| **Home**, **End** | A workbench tab | Show the first or last tab. |
| **Up**, **Down** | The workbench's resize grip | Make the workbench taller or shorter. |
| **Shift+Up**, **Shift+Down** | The workbench's resize grip | The same, in bigger steps. |

## Menus

The menus opened by a right-click, for example on the [Topology](/docs/observe/topology) page:

| Keys | What they do |
|---|---|
| Menu key, or **Shift+F10** | Opens the menu of the focused item. |
| **Up**, **Down** | Move between entries. |
| **Home**, **End** | Move to the first or last entry. |
| **Right** | Opens the submenu of the entry. |
| **Left** | Closes the submenu and goes back. |
| **Escape** | Closes the submenu, or the menu. |
| **Enter** | Chooses the entry. |
| **Tab** | Closes the menu. |

## The Topology map

| Keys or action | What it does |
|---|---|
| **Ctrl** with the mouse wheel, or a pinch | Zooms in or out. |
| **Tab** | Moves between the map's Routes, ports, Services, pods, Volumes and nodes. |
| **Enter** | Opens the focused item's page. |
| Menu key, or **Shift+F10** | Opens the focused item's menu. |

## Dialogs

The shortcuts list and the command palette close with **Escape** or a click outside them. A confirmation dialog (the one that asks before a change) closes with **Escape**, which is the same as **Cancel**; a click outside it does not close it. In a confirmation dialog, **Enter** chooses the action once it is allowed (for example once you have typed the name it asks for).

## Without the keyboard

Two more shortcuts use the mouse. Drop a Compose file anywhere on the console to open it in **Import compose**, or other YAML to open it in **Apply YAML**. Drop an archive or a backup on its own field to choose it there.
`,W=`---
title: The command palette
summary: How to use Ctrl+K to jump to any page or object, open logs or a shell in the workbench, and change the theme or density, and how to see the keyboard shortcuts.
order: 40
related: start/tour, reference/shortcuts, apps/tasks
---
The command palette is a search box over the whole console. Type part of a name and press **Enter** to go there. It finds pages, kinds of object, your pinned and recent pages, and the Services, Tasks, Volumes and Builds of the namespace you are looking at. It also runs a few actions: keeping a Task's logs open, opening a shell in a Task, and changing the theme or the density.

## Opening it

Press **Ctrl+K** (on a Mac, **Cmd+K** works too) on any page, or click **Jump or run…** in the top bar. Press **Ctrl+K** again, **Escape**, **Close**, or click outside it to close it.

## What it shows

The palette has a search box, **Jump to a service, task, volume, studio, or action…**, and a list under it. Each entry shows an icon, its group, its name in bold and, on the right, a detail: a page's address or shortcut, an object's state, or what an action is for.

| Group | Entries |
|---|---|
| **Pinned** | The pages you pinned to the side bar. |
| **Recent** | The last pages you visited, up to eight, not counting the page you are on or pages you pinned. |
| **Navigation** | Every page of the console, each with what it is for and its **g** chord where it has one (Operations, Audit, Console settings and Backup targets for the cluster admin only), then the list page of each kind of object you may see, such as **Services** or **Routes**. |
| **Cluster objects** | Each Service, Task, Volume and Build in the namespace chosen in the top bar (all you can see, with **All I can see**), and for the cluster admin each Node. An entry reads as its kind, namespace and name, for example \`Service shop/web\`, with its state on the right. |
| **Quick actions** | **Keep logs open: …** for each Task, **Open jail shell: …** for each running Task you may change, **Switch to dark theme**, **Switch to light theme**, **Follow system theme**, and **Switch to compact density** or **Switch to comfortable density**. |

With nothing typed, the palette shows the first 40 entries. As you type, it shows up to 40 entries that match.

## Tasks

### How to jump to a page or object

1. Press **Ctrl+K**.
2. Type part of its name, for example \`web\` or \`vol db\`.
3. Use **Up** and **Down** to choose an entry, or point at it with the mouse.
4. Press **Enter**, or click the entry.

Every word you type must appear somewhere in the entry's name, detail or group, in any order. Entries whose name starts with your first word come first. So \`task web\` finds the Tasks with \`web\` in their names, and \`vol\` finds Volumes, the Volumes page and anything else whose text has \`vol\`.

> **Tip:** The palette searches the namespace chosen in the top bar. To find an object in another namespace, choose that namespace, or **All I can see**, first.

### How to keep a Task's logs open while you work

1. Press **Ctrl+K** and type the Task's name.
2. Choose **Keep logs open: namespace/name**.

The logs open in a tab of the workbench at the bottom of the page, and stay there as you move between pages. See [The console at a glance](/docs/start/tour#the-workbench).

### How to open a shell in a Task

1. Press **Ctrl+K** and type the Task's name.
2. Choose **Open jail shell: namespace/name**.

A terminal opens in the workbench, inside the Task's jail. This entry shows only for running Tasks, and only if your role in the Task's namespace is \`edit\` or \`admin\`.

### How to change the theme or density

Press **Ctrl+K**, type \`theme\` or \`density\`, and choose the entry. **Compact** density fits more rows on the screen; **comfortable** is the default. Both are kept in your browser.

## Keyboard shortcuts

Press **?** on any page, or click the question mark in the top bar and choose **Keyboard shortcuts**, to see the keyboard shortcuts. The list shows the general keys (**Ctrl+K**, **?**, **/**, **[**, **Alt** with the arrows) and the **g** chords that go to a page, such as **g** then **t** for Topology. Close it with **Close**, **Escape** or a click outside it. Every shortcut is listed in [Keyboard shortcuts](/docs/reference/shortcuts).

## Permissions

Anyone signed in can use the palette. It lists only what you may see: kinds of cluster-wide object, Nodes and the cluster admin's pages appear only for the cluster admin, and **Open jail shell** only where you may change things.

## Troubleshooting

| What you see | What it means |
|---|---|
| **No matching commands or objects.** | Nothing has every word you typed. Try fewer words, or check the namespace chosen in the top bar. |
| An object you just made is missing | The palette keeps the objects it read for 30 seconds and shows them at once when opened again. Close it and open it again after that time. |
| No objects at all, only pages | The lists could not be read, or the namespace has no Services, Tasks, Volumes or Builds. |
`,G=`---
title: Welcome to the Legion console
summary: What Legion and its web console are, how these help topics are organised, and where to begin.
order: 10
related: start/tour, start/signing-in, observe/overview, reference/glossary
---
Legion is a container orchestrator for FreeBSD. It runs workloads as jails (and, where asked, as bhyve virtual machines) from OCI images, which it pulls into ZFS and runs itself. Its operating model is Docker Swarm's, with selected Kubernetes features added: namespaces, role-based access, network policy, quotas, jobs, stateful services and more. A cluster is a set of FreeBSD machines called nodes. Some of them are managers, which keep the cluster's state in a replicated store (Raft) and decide where work runs.

The web console is served by the managers themselves. It shows the cluster as it is, live, and lets you change it, with the same rights you have on the command line. Every page reads through the managers' API as you, so what you can see and do is what your RoleBindings allow. Most lists and pages update by themselves as the cluster changes; you rarely need to reload.

## How these topics are organised

The help is split into sections. Each topic covers one page of the console or one idea, and lists related topics at its end.

| Section | What it covers |
|---|---|
| Getting started | This page, [the console's layout](/docs/start/tour), [signing in](/docs/start/signing-in) and [the command palette](/docs/start/command-palette). |
| Observe | The pages for looking at the cluster: [Overview](/docs/observe/overview), [Alerts](/docs/observe/alerts), [Availability](/docs/observe/availability), [Topology](/docs/observe/topology) and [Diagnostics](/docs/observe/diagnostics). |
| Applications | Services, Jobs, CronJobs, Tasks and Stacks, and the generic list and detail pages every kind of object has. Start with [Services](/docs/apps/services). |
| Create | Ways to make things run: [Deploy](/docs/create/deploy), [Apps](/docs/create/apps), [Templates](/docs/create/templates), [Import compose](/docs/create/import), [Apply YAML](/docs/create/apply) and the [Builder](/docs/create/builder). |
| Storage and images | [Volumes](/docs/storage/volumes) and how to protect them, [Disk usage](/docs/storage/disk), [Images](/docs/storage/images), [Builds](/docs/storage/builds) and [Backup targets](/docs/storage/backup-targets). |
| Network | The [Network](/docs/network/network) page, [Routes](/docs/network/routes) and [NetworkPolicies](/docs/network/network-policies). |
| Configuration and access | [Secrets](/docs/config/secrets), [Configs](/docs/config/configs), [Namespaces](/docs/config/namespaces), [access and RoleBindings](/docs/config/access), [ImagePolicies](/docs/config/image-policies), [AlertReceivers](/docs/config/alert-receivers) and [quotas](/docs/config/quotas). |
| Cluster | The cluster admin's pages: [Nodes](/docs/cluster/nodes), [Operations](/docs/cluster/operations), [Audit](/docs/cluster/audit), [Console settings](/docs/cluster/settings), [Clusters](/docs/cluster/clusters) and [Plugins](/docs/cluster/plugins). |
| Concepts | How Legion behaves underneath: [high availability](/docs/concepts/high-availability), [database replication](/docs/concepts/replication), [Volume replication](/docs/concepts/volume-replication), [network partitions](/docs/concepts/partitions) and [preferred placement](/docs/concepts/preferred-placement). |
| Reference | [Keyboard shortcuts](/docs/reference/shortcuts) and the [glossary](/docs/reference/glossary). |

Topics that document a page follow the same pattern: what the page is for, how to open it, what it shows, the tasks you can do on it, the role you need, and what its error and empty states mean.

## Where to begin

1. Sign in. See [Signing in](/docs/start/signing-in) if you have not done so before.
2. Read [The console at a glance](/docs/start/tour) to learn the top bar and the side bar.
3. Open the [Overview](/) and read its [help topic](/docs/observe/overview). It says in one word whether the cluster is healthy, and links to what needs a look.
4. To run something, go to [Deploy](/deploy) or [Apps](/apps). See [Deploy](/docs/create/deploy).
5. Learn **Ctrl+K**. The [command palette](/docs/start/command-palette) finds any page, Service, Task, Volume or Build by name.

> **Tip:** Press **?** on any page to see the keyboard shortcuts. The full list is in [Keyboard shortcuts](/docs/reference/shortcuts).

## Words used in these topics

The console uses Legion's own names for things: a *Service* runs *Tasks*, a *Task* runs a *pod* (one jail, or a bhyve VM), a *Volume* holds data on a node's ZFS pool. If a word is new to you, look it up in the [glossary](/docs/reference/glossary).
`,K=`---
title: Signing in and roles
summary: How to sign in to the console with the command line or single sign-on, how long a session lasts, and what the view, edit and admin roles let you do.
pages: /login
order: 30
related: config/access, cluster/settings, cluster/clusters, start/tour
---
The console has no passwords of its own. You sign in with the identity you already use with the \`legion\` command: your client certificate. Or, if the cluster admin set it up, with your organisation's single sign-on (OIDC). Either way the console then acts as you: it calls the cluster's API with your identity, so your RoleBindings decide what you can see and do, and the [Audit](/docs/cluster/audit) log records your changes under your name.

## Opening it

The sign-in page is at \`/login\`. The console takes you there by itself when you are not signed in, or when your session ends.

## What it shows

| Element | What it is |
|---|---|
| The cluster's banner | If the admin set one, it shows above the sign-in page too. |
| The single sign-on button | Shown only when single sign-on is configured. Its label is the one the admin chose (for example the provider's name). |
| \`legion console login\` | The command that signs you in from the command line. |
| An error line | Why the last attempt failed, for example **Single sign-on failed: …** followed by the provider's reason, or the reason a sign-in link was refused. |
| **Signing in…** | Shown while a sign-in link is being checked. |

## Tasks

### How to sign in from the command line

1. On a machine where the \`legion\` command works for you (it has your certificate), run \`legion console login\`.
2. The command prints a link, ending in \`/login#code=…\`.
3. Open the link in your browser within 60 seconds. It works once.
4. The console signs you in and opens the [Overview](/).

The code is in the part of the link after \`#\`, which the browser never sends to a server or writes to its logs. The console removes it from the address bar at once.

If the printed link names the manager's own host (for example \`localhost\`) and you open the console from another machine, give the address you reach the console at:

\`\`\`
legion console login --url https://console.example.org:7480
\`\`\`

Or forward the console's port over SSH.

> **Tip:** If a link has expired, run \`legion console login\` again and paste the new link into the same tab. It signs you in without a reload.

### How to sign in with single sign-on

1. Open the console's address. You are taken to the sign-in page.
2. Click the single sign-on button.
3. Sign in at your identity provider if it asks you to.
4. The provider sends you back to the console, signed in.

A single sign-on user is named \`oidc:\` followed by the claim the admin configured, by default your verified e-mail address (for example \`oidc:ana@example.org\`). RoleBindings name you, or one of your groups, by that name. Your groups are read again each time you sign in.

### How to sign out

Click **Sign out** at the foot of the side bar. The session ends on the manager too, and you return to the sign-in page.

## How long a session lasts

A session lasts as long as the cluster admin set in [Console settings](/docs/cluster/settings): from 5 minutes to 168 hours, 12 hours by default. It never lasts past the expiry of the certificate you signed in with. When it ends, the next thing the console asks of the manager takes you back to the sign-in page.

Your session is a cookie that page scripts cannot read and that other sites cannot send. Each change you make carries a separate token for that session, so another site cannot make changes in your name.

Each cluster's console has its own sessions. Signing in to one cluster does not sign you in to another listed under **Clusters**. See [Clusters](/docs/cluster/clusters).

## Roles

What you may do is given by RoleBindings. A RoleBinding gives a user or a group one role in one namespace. There are three roles:

| Role | What it allows in its namespace |
|---|---|
| \`view\` | Read every object except Secrets. Read Task logs. |
| \`edit\` | Everything \`view\` allows, and read Secrets, create, change and delete objects, and open a shell in a Task. |
| \`admin\` | Everything \`edit\` allows, and manage the namespace's RoleBindings. |

The **cluster admin** (the identity in \`admin.pem\`, and the managers) has every right in every namespace and is the only one who acts on cluster-wide objects: Namespaces, Nodes, ImagePolicies, AlertReceivers and BackupTargets. The cluster admin also sees the **Cluster** section of the side bar, the **Nodes** tree, and pages such as [Diagnostics](/docs/observe/diagnostics) and [Operations](/docs/cluster/operations).

A role of \`admin\` in a namespace does not make you the cluster admin.

To give someone a role, see [Access and RoleBindings](/docs/config/access).

### What you see with fewer rights

The console shows actions you may not take, but disables them. Hover over a disabled button to see why. The reasons read like these:

| Reason shown | What it means |
|---|---|
| **your role in shop is view** | You have a role in that namespace, but it lets you look, not change. |
| **you have no role in shop** | No RoleBinding gives you anything in that namespace. |
| **only an admin changes what is cluster-wide** | The action is on a cluster-wide object, which only the cluster admin changes. |
| **your roles let you look, not change** | On a page whose namespace is in what you send (such as Apply YAML): none of your roles is \`edit\` or \`admin\`. |
| **you have no role in any namespace** | You are signed in, but no RoleBinding names you or your groups. |

The console's checks are a convenience. The API decides in the end, and refuses what your roles do not allow.

When a RoleBinding is deleted, the rights it gave end at once, and console sessions that rested on it end within about 5 seconds.

## Troubleshooting

| What you see | What it means and what to do |
|---|---|
| The link does nothing, or shows an error | The code was used already or is older than 60 seconds. Run \`legion console login\` again. |
| **Single sign-on failed: …** | The identity provider, or the console's check of what it returned, refused the sign-in. The text after the colon says why. Ask the cluster admin to check the single sign-on settings (\`legion console oidc\`). With providers that do not say an e-mail is verified (for example Microsoft Entra ID), the admin must use another claim. |
| You are signed in but see no objects | No RoleBinding gives you or your groups a role. Ask a namespace admin or the cluster admin for one. |
| You are sent back to the sign-in page | Your session ended: it reached its lifetime, your certificate expired, or your RoleBindings were removed. Sign in again. |
| **Signing in…** stays on the screen | The console cannot reach the manager. Check that the manager is up and that you use the console's right address. |
`,q=`---
title: The console at a glance
summary: The parts of every console page, the top bar, the side bar and the workbench, and what each control in them does.
order: 20
related: start/command-palette, start/signing-in, reference/shortcuts, cluster/settings
---
Every page of the console has the same frame: a top bar across the top, a side bar on the left with the console's pages, the page itself in the middle, and the workbench docked at the bottom. This topic describes each part, from left to right and top to bottom.

## Banners above the page

Two kinds of banner can appear above the top bar.

| Banner | When it shows | What it means |
|---|---|---|
| The cluster's banner | The cluster admin set one in [Console settings](/docs/cluster/settings). | A message for everyone who uses this console, shown on every page, the sign-in page included. Its colour follows the level the admin chose. |
| **Not current: …** | A live view lost its stream to the manager. | What you see may be out of date. The console reconnects on its own and the banner goes once it has. The text after "Not current:" says why the stream stopped. |

## The top bar

| Control | What it does |
|---|---|
| Side bar button (a panel icon) | Hides or shows the side bar. The shortcut is **[**. |
| **Legion** and the logo | Goes to the [Overview](/). If the admin named the cluster, its name follows, after a dot. |
| Namespace selector | Chooses the namespace the pages look at. See [Choosing a namespace](#choosing-a-namespace). |
| **quorum** or **no leader** pill | The state of the managers' Raft group. A green dot and **quorum** mean a manager leads; a red dot and **no leader** mean no manager leads and the cluster takes no changes. Hover over it to see how many managers vote, the Raft term and the store version. |
| **watch degraded** pill | Shown only when the stream of alerts failed. Hover over it to see why. Until it recovers, the alert count may be out of date. |
| **Pin** | Pins the page you are on to the side bar, or unpins it. The star is filled while the page is pinned. |
| **Jump or run…** (**Ctrl+K**) | Opens the [command palette](/docs/start/command-palette). |
| Theme button (moon, sun or monitor) | Changes the colour theme. Each click goes to the next of **Dark**, **Light** and **System** (which follows your operating system). Hover over it to see the theme now and the next one. |
| Help button (a question mark) | A menu: **Help on this page** opens this page's topic in the Codex (**F1** does too), **Keyboard shortcuts** the list of [keyboard shortcuts](/docs/reference/shortcuts) (**?**), and **Open the Codex** its first page. |

Your name, the language and **Sign out** are at the foot of the side bar, not in the top bar. See [The foot of the side bar](#the-foot-of-the-side-bar).

### Choosing a namespace

The namespace selector lists **All I can see** and then each namespace you may read. The cluster admin sees every namespace; other users see the namespaces they have a role in.

- **All I can see** shows the objects of every namespace you may read, together.
- A namespace's name limits the pages to that namespace. Cluster-wide things, such as nodes and cluster alerts, still show.

The namespace you choose is kept in the page's address as \`?ns=\` (\`?ns=*\` for all), so a reload or a link you share opens the same view. When you sign in, the console starts in the namespace the address names, if you may read it; otherwise in the default namespace the admin set in [Console settings](/docs/cluster/settings), if you may read that.

## The side bar

The side bar has, from the top: a filter box, a switch for what the side bar shows, the pages or tree, and your name.

### Filtering the menu

Type in **Filter menu…** to show only the entries whose names contain what you type. While the filter has text, every section opens and the sections with no matching entry are hidden. In the tree views the filter keeps the matching objects and the branches that lead to them, opened. Press **/** to put the cursor in the filter when the page has no search box of its own.

### What the side bar shows

The switch under the filter has four choices:

| Choice | What the side bar shows |
|---|---|
| **Pages** | The console's pages, in groups. This is the default. |
| **Namespaces** | A tree of objects by namespace: each namespace, its Services with their running Tasks under them, Tasks that belong to no Service, and its Volumes. |
| **Nodes** | A tree of objects by node: each node (managers marked **manager**), the running Tasks on it and the Volumes whose data is on it. Only the cluster admin has this choice. |
| **Codex** | The documentation's contents: its sections and their topics, the one open marked. The filter narrows them by title. Opening a documentation page switches to it, and leaving puts back the choice that was showing. |

The choice is kept in your browser for your next visit.

### The pages

In the **Pages** view the side bar has these sections. A section opens and closes when you click its heading, and the console remembers which you closed. **Create** and **Configuration and access** start closed. A section always opens while the page you are on is in it.

| Section | Entries |
|---|---|
| **Pinned** | The pages you pinned, in your order. Shown once you pin a page. |
| **Observe** | **Overview**, **Alerts** (with a count of open alerts), **Availability**, **Topology**, **Diagnostics**. |
| **Applications** | **Services**, **Jobs**, **CronJobs**, **Tasks**, **Stacks**. |
| **Create** | **Deploy**, **Apps**, **Templates**, **Import compose**, **Apply YAML**, **Builder**. |
| **Storage and images** | **Volumes**, **Disk usage**, **Images**, **Builds**, and for the cluster admin **Backup targets**. |
| **Network** | **Network**, **Routes**, **NetworkPolicies**. |
| **Configuration and access** | **Secrets**, **Configs**, **RoleBindings**, and any other kind of object in a namespace. |
| **Clusters** | **All clusters** and each other cluster the admin listed. Shown only when other clusters are listed. |
| **Plugins** | The pages plugins add, in the namespaces you read. With **All I can see** chosen, each shows its namespace in brackets. |
| **Links** | Links the admin added in [Console settings](/docs/cluster/settings). They open in a new browser tab. |
| **Cluster** | For the cluster admin only: **Namespaces**, **Nodes**, **ImagePolicies**, **AlertReceivers**, **Operations**, **Audit**, **Console settings**. |

The **Alerts** entry shows the number of open alerts. The count is red when any alert is critical, amber otherwise. See [Alerts](/docs/observe/alerts).

A small dot after an entry means a draft is kept there: you started a form on that page (for example on **Deploy**) and left without finishing it. Open the page to go on where you left off.

A cluster link in the **Clusters** section opens the same page on that cluster's console. Each cluster's console has its own sign-in, so you may be asked to sign in there. See [Clusters](/docs/cluster/clusters).

### The object trees

In the **Namespaces** and **Nodes** views each object has its kind's icon, its name and a coloured dot for its state: green when it runs or is ready, amber while it starts or waits, red when it failed, is down or is lost. A Volume shows a red dot when it was lost with its node, and an amber one when its replica is stale. A closed branch shows how many entries are under it. Click a name to open its page, or the triangle beside it to open or close the branch. The trees update by themselves as objects change.

You can walk a tree with the keyboard: **Up** and **Down** move, **Right** opens a branch or goes into it, **Left** closes it or goes to its parent, **Home** and **End** go to the first and last entry, and **Enter** opens the page.

### Pinned pages

To pin a page, open it and click **Pin** in the top bar. To unpin it, click **Pin** again, or click the cross beside it in the **Pinned** section. To change the order, drag a pinned page by its grip, or focus it and press **Alt+Up** or **Alt+Down**. Pins are kept in your browser, so they are your own and are not shared with other users or other browsers.

### The foot of the side bar

At the foot of the side bar are your name (hover over it to see your role), a language selector when the console has more than one language, and **Sign out**.

## The workbench

The workbench is the strip at the bottom of every page. It holds tabs that stay open while you move between pages: a Task's logs, a shell in a Task, a Build's log, an object's events, and **Activity**.

- The status line at the very bottom shows what runs now in the cluster (for example a Volume being copied, with how much was sent), or else the latest thing that ended and how long ago. Click it to open or close the **Activity** tab. **Nothing has run lately** means there is nothing to show. **activity not current** means its stream failed.
- When tabs are open, each has a name. Click a tab to show it. **Close tab** closes the one shown, **Minimize** folds the workbench down (and **Expand** opens it again), and **Close all** closes every tab.
- Drag the grip on the workbench's top edge to make it taller or shorter. With the grip focused, **Up** and **Down** change its height (with **Shift**, in bigger steps).
- With a tab focused, **Left**, **Right**, **Home** and **End** move between tabs, and **Alt+Left** or **Alt+Right** move the tab itself.

## Dropping files

You can drop a file anywhere on the console. A Compose file opens in [Import compose](/docs/create/import); other YAML or JSON opens in [Apply YAML](/docs/create/apply). Any other file is refused with a note, unless you drop it on a field that takes it (for example an archive or a backup on its own field).

## On a narrow window

When the window is narrower than 48rem (about 768 pixels at the usual text size), the side bar is hidden until you ask for it with the side bar button or **[**, and it closes again when you go to a page.
`,J=`---
title: Backup targets
summary: Add, change and delete the places Volumes are backed up to: a ZFS host over SSH, a directory on the node, or an S3-compatible bucket.
pages: /backup-targets, /k/BackupTarget, /k/BackupTarget/*
order: 70
related: storage/volume-protection, storage/volumes, config/secrets
---
A **backup target** (\`BackupTarget\`) is a place where Volumes are backed up on a schedule. It is cluster-wide: every namespace's Volumes can use it. A Volume picks a target on its [Protection](/docs/storage/volume-protection) tab, with how often to back up and how many backups to keep.

There are three kinds:

- **A ZFS host over SSH.** Each Volume is received into \`DATASET/NAMESPACE.VOLUME\` on that host, incrementally after the first backup.
- **A directory on the node holding the data.** Each backup is a whole file under \`PATH/NAMESPACE.VOLUME/\`. You mount the directory yourself on every node that holds data, for example over NFS or from a second disk.
- **An S3-compatible bucket** (AWS S3, MinIO, Garage, Ceph's RGW, R2, B2 and others). Each backup is a whole object at \`PREFIX/NAMESPACE.VOLUME/SNAPSHOT.zfs\`.

## Opening it

- In the side bar, choose **Storage and images**, then **Backup targets**.
- On a Volume's **Protection** tab, when no target exists, choose **Add one**.

Each target also has a page at \`/k/BackupTarget/_/<name>\`. Open it from the target's name in the table.

## What it shows

The **Backup targets** page lists the targets. It updates live.

| Column | What it shows |
|---|---|
| **Name** | The target's name, linked to its page. |
| **Kind** | **ZFS over SSH**, **S3 bucket** or **Directory**. |
| **Where** | For SSH, \`user@host:port dataset\`. For a directory, "PATH on the node holding the data". For S3, \`s3://bucket/prefix/ at endpoint\`. |
| (actions) | **Change** and **Delete**. |

**Add a target** above the table opens the form.

A target's own page shows **Where** and **Kind**, its **Version**, **UID** and **Labels**, and a **YAML** tab. It offers **Edit YAML** and **Delete**.

The generic list at \`/k/BackupTarget\` shows **Name**, **Where** and **Kind**.

## Tasks

### How to make the key's Secret

A target's key is kept in a Secret, as the Secret's text: the SSH private key for a ZFS host, the secret access key for a bucket. On [Apply YAML](/apply), apply one such as this, the key pasted under \`text: |\` as its file holds it:

\`\`\`
apiVersion: legion/v1
kind: Secret
metadata: { name: backup-key, namespace: default }
spec:
  text: |
    -----BEGIN OPENSSH PRIVATE KEY-----
    ...
    -----END OPENSSH PRIVATE KEY-----
\`\`\`

Reading and changing Secrets takes the \`edit\` role in their namespace. See [Secrets](/docs/config/secrets).

### How to add a ZFS host over SSH

1. Make a Secret holding the SSH private key: see [How to make the key's Secret](#how-to-make-the-key-s-secret).
2. Choose **Add a target**.
3. Type a **Name**, for example \`offsite\`.
4. Under **Kind**, choose **A ZFS host over SSH**.
5. Type the **Host**, **Port** (22 by default) and **User** (\`root\` by default). The user must be allowed to run \`zfs receive\`, \`zfs list\` and \`zfs destroy\` under the dataset.
6. Type the **Dataset**, for example \`tank/backups\`.
7. Type the **Key Secret namespace** and **Key Secret name** of the Secret from step 1.
8. Paste the **Host key** as \`ssh-keyscan\` prints it, without the host name, for example \`ssh-ed25519 AAAA…\`. No other host key is believed.
9. Choose **Review the change**. Check the diff, then choose **Add the target**.

\`\`\`yaml
apiVersion: legion/v1
kind: BackupTarget
metadata:
  name: offsite
spec:
  ssh:
    host: backup.example.org
    port: 22
    user: root
    dataset: tank/backups
    keySecret: { namespace: default, name: backup-key }
    hostKey: ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAA...
\`\`\`

### How to add a directory

1. Mount the directory on every node that holds Volume data.
2. Choose **Add a target**, type a **Name**, and choose **A directory on the node holding the data**.
3. Type the **Path**. It must start with \`/\`, for example \`/mnt/backups\`.
4. Choose **Review the change**, then **Add the target**.

### How to add an S3-compatible bucket

1. Make a Secret holding the secret access key: see [How to make the key's Secret](#how-to-make-the-key-s-secret).
2. Choose **Add a target**, type a **Name**, and choose **An S3-compatible bucket**.
3. Type the **Endpoint**, starting with \`http://\` or \`https://\` and with no path, for example \`https://s3.eu-west-1.amazonaws.com\`.
4. Type the **Region**. Use \`us-east-1\` for services that have no regions of their own.
5. Type the **Bucket**, and optionally a **Prefix** such as \`legion/prod\`.
6. Type the **Access key ID**, and the **Secret key Secret namespace** and **Secret key Secret name**.
7. Tick **Name the bucket in the host (bucket.endpoint), for services that take no other** if your service needs \`bucket.endpoint\` addresses.
8. Choose **Review the change**, then **Add the target**.

\`\`\`yaml
apiVersion: legion/v1
kind: BackupTarget
metadata:
  name: bucket
spec:
  s3:
    endpoint: http://minio.lan:9000
    region: us-east-1
    bucket: legion-backups
    prefix: legion/prod
    accessKeyId: AKIAEXAMPLE
    secretKeySecret: { namespace: default, name: s3-key }
\`\`\`

### How to change a target

1. Choose **Change** on its row. The form opens with its settings. The name cannot change.
2. Change the fields, choose **Review the change**, then **Save**.

**Cancel** closes the form without saving.

### How to delete a target

1. Choose **Delete** on its row.
2. The console asks: "Delete backup target offsite? Volumes backed up to it stop being backed up; what it holds stays." Type the name to confirm.

### How to back up a Volume to a target

Open the Volume's [Protection](/docs/storage/volume-protection) tab, tick **Back it up to a target**, pick the target and save. The Volume's **Data** tab then lists what the target holds of it, with **Restore…** on each backup.

## Permissions

Backup targets are cluster-wide, so only the cluster admin may add, change or delete them. For other users, **Add a target**, **Change** and **Delete** are hidden, and the page shows the reason, "only an admin changes what is cluster-wide".

## Troubleshooting

**"No backup target yet."** None exists. Choose **Add a target**.

**Review the change is disabled.** A required field is empty. SSH needs a name, host, user, dataset, key Secret name and host key. S3 needs an endpoint starting with \`http://\` or \`https://\`, a bucket, an access key ID and a Secret name. A directory needs a path starting with \`/\`.

**"It changed meanwhile: review the change again."** Someone changed the target after your review. Review again, then save.

**A Volume's backups fail.** The Volume's **Data** tab shows the error beside **Scheduled backups**. Check that the key Secret exists, that the host key matches, that the directory is mounted on the node holding the data, or that the bucket and credentials are right.
`,Y=`---
title: Builds
summary: Follow the image builds that builder nodes run, read their logs, and see what each one pushed.
pages: /k/Build, /k/Build/*
order: 60
related: create/builder, storage/images, apps/services, config/image-policies, config/secrets
---
A **Build** builds one OCI image and pushes it to a registry. Its source is a Git repository (a URL, a branch or tag, and a directory), or a Containerfile written out with nothing beside it. Once pushed, a Build can roll a Service out to the new image, pinned to the digest it pushed.

A Build runs once. To build again, make another Build. Builds run on nodes labelled \`legion.builder=true\`, one build at a time on each. A Build waits while no such node is free.

You start a Build from the [Builder](/docs/create/builder), from a Service's **Build a new image** button, or from the **Package & Push to GHCR** tab of [Images](/docs/storage/images). This topic covers the list of Builds and each Build's page.

## Opening it

- In the side bar, choose **Storage and images**, then **Builds**.
- From the **Recent Build runs** table on the Images page, choose a Build's name.
- When you start a Build in the console, its log opens in the workbench.

The list is at \`/k/Build\`. A Build's page is at \`/k/Build/<namespace>/<name>\`. A link with \`?tab=buildlog\` opens its log.

## What it shows

### The list

| Column | What it shows |
|---|---|
| **Name** | The Build's name, linked to its page. |
| **Namespace** | Its namespace. |
| **Phase** | \`Pending\`, \`Running\`, \`Succeeded\` or \`Failed\`, in colour. |
| **Image** | Where it pushes, \`registry/repository:tag\`. |
| **Source** | The Git URL, or **Containerfile**. |
| **Node** | The builder node, once one took it, linked to the node. |
| **Pushed** | The pushed image, pinned to its digest. |
| **Why** | Why it waits, or why it failed. |

The filter takes words, which match names, and labels as \`key=value\`, \`key!=value\` or \`!key\`. Click a heading to sort. Open a row with its arrow to see what happened to the Build **Lately**. Tick rows to delete several at once.

### A Build's page

At the top are **Keep build log open** and **Keep events open**, which open the log or the events in the workbench and keep them open as you move around the console. Below them are **Edit YAML** and **Delete**.

| Tab | What it holds |
|---|---|
| **Details** | Notes, and the facts from the list: **Phase**, **Image**, **Source**, **Node**, **Pushed**, **Why**, then **Version**, **UID** and **Labels**. |
| **Log** | The build's output. |
| **Events** | Each change of phase, followed live. |
| **YAML** | The whole object. Its status holds the digest pushed, whether the image was signed and attested (\`attested\`), when it started and ended, and the end of its log. |

The **Log** tab says what it is doing above the log:

| Message | Meaning |
|---|---|
| "Waiting for a builder node." | The Build is \`Pending\`. No log yet. |
| "reading…" | The console is fetching the log. |
| "following" | The Build is \`Running\`. New output appears as the node writes it. |
| "ended" | The log stream closed. |
| "The build succeeded." | The Build is \`Succeeded\`. |
| "The build failed: …" | The Build is \`Failed\`, with the reason. |

The log scrolls to the end as it grows. Scroll up to stop it following; scroll back to the bottom to follow again. After a Build ends, the log shows the last 32 KiB its status kept.

## Tasks

### How to follow a running build

1. Open the Build's page and choose **Log**.
2. To keep it open while you work elsewhere, choose **Keep build log open**.

### How to see what a build pushed

1. Open the Build's page.
2. **Pushed** gives the image pinned to its digest. The full digest is under \`status.digest\` on the **YAML** tab.

### How to build again

A Build runs once. Start a new one from the [Builder](/docs/create/builder), or copy this one in [Apply YAML](/docs/create/apply) under a new name:

\`\`\`yaml
apiVersion: legion/v1
kind: Build
metadata:
  name: web-2
  namespace: shop
spec:
  source:
    git:
      url: https://github.com/example/web.git
      ref: main
      path: .
  image: ghcr.io/example/web:v2
  pushSecret: ghcr-cred
  rollout:
    service: web
\`\`\`

\`pushSecret\` names a Secret holding the registry login as a Docker config. When \`spec.image\` targets the built-in cluster registry (\`local://<namespace>/<name>:<tag>\`), omit \`pushSecret\`: the manager mints a scoped short-lived token automatically. \`signingKeySecret\` names a Secret holding a P-256 private key: the image is then pushed signed, with SLSA provenance and an SPDX SBOM attested, as an [image policy](/docs/config/image-policies) can require. \`rollout.container\` names the container to change when the pod has more than one.

### How to delete a Build

1. On its page, choose **Delete** and confirm. Or tick it in the list and choose **Delete**.

Deleting a Build does not remove the image it pushed.

## Permissions

Anyone who may write Services in a namespace may write Builds there: the \`edit\` or \`admin\` role, or cluster admin. Any role in the namespace lets you see Builds and their logs.

## Troubleshooting

**A Build stays Pending.** No node labelled \`legion.builder=true\` is ready and free. Label a FreeBSD node with \`legion.builder=true\` on its page, or wait for the running build to end.

**A Build failed.** Read **Why** and the end of the **Log**. Common causes are a Git URL the node cannot reach (a repository is read with no login), a push without a valid login Secret, and a failing \`RUN\` step.

**It failed when the node or the leader went away.** The build session ending early, the node being lost or the leader changing fail the Build, saying so. Start a new Build.

**"No Builds here yet."** No Build exists in this namespace.
`,X=`---
title: Disk usage
summary: See what takes the space on each node's ZFS root, and reclaim space taken by unused images and build caches.
pages: /disk
order: 40
related: storage/volumes, storage/images, cluster/nodes
---
The **Disk usage** page shows, for each node, what holds the space under Legion's ZFS root: images, the tasks' root file systems, Volumes and the rest. It also shows the build store beside it. From here you can prune what no image uses.

## Opening it

- In the side bar, choose **Storage and images**, then **Disk usage**.
- Open the command palette and type \`Disk usage\`.

## What it shows

Each node's agent reports its disk every few seconds. The page updates as the reports arrive. It shows one card per node that keeps its data in ZFS.

Each card has:

- The node's name, linked to its page.
- A line such as "40 GiB of 100 GiB used (40%), 60 GiB free", and a meter. The meter changes colour above 80%.
- A table of what holds the space.
- **Volumes on n1 (n)**, a list you can open. It lists every Volume on the node, largest first, linked to its page, with its size.

The table has these rows:

| Held by | What it counts |
|---|---|
| **Images** | The OCI images in the node's store. Links to [Images](/images). Has **Prune unused images**. |
| **Tasks’ roots** | The root file systems of the node's tasks. |
| **Volumes** | The ZFS Volumes on the node. Links to [Volumes](/volumes). |
| **Other** | Everything else under the ZFS root: what the used space holds beyond the rows above. |
| **Build store (jailer, beside Legion’s)** | The store of the image builder on the node, if it has one. Has **Prune the build cache**. |

The **Used** column gives the bytes. The **Share** column gives each row's part of the node's used space.

## Tasks

### How to prune unused images on a node

1. Find the node's card.
2. On the **Images** row, choose **Prune unused images**.
3. Confirm "Remove the layers no image on n1 uses?".
4. The page says "Prune unused images on n1: done; the figures change with its next report."

This removes layers that no image uses. Images themselves stay. To remove an image, use the [Images](/docs/storage/images) page.

### How to prune the build cache on a node

1. On the **Build store** row, choose **Prune the build cache**.
2. Confirm "Remove the layers and cache no image in jailer’s store on n1 uses?".

### How to find the largest Volumes on a node

1. Open **Volumes on n1** under the node's table.
2. The list is sorted by size, largest first. Choose a Volume to open its page.

## Permissions

Only the cluster admin sees this page's figures. Other users see "Only the cluster admin sees the nodes’ disks."

## Troubleshooting

**"No node has reported its disk yet, or none keeps its data in ZFS."** No node has sent a report with ZFS space. Nodes without ZFS keep no figures here.

**The figures do not change after a prune.** They change with the node's next report, a few seconds later.

**Prune the build cache fails with "op must be pull, push, remove or prune".** The console's API gateway does not pass this operation on yet. Run \`legion image prune --node n1 --builds\` from the CLI instead.

**Other is large.** Other is the node's used space minus images, task roots and the Volumes it reports. Anything else under the ZFS root counts there. Look at the node's datasets with \`zfs list\` on the node to see what it is.
`,Z=`---
title: Images
summary: Find, inspect, pull, load, scan, push, remove and prune the OCI images your jails and bhyve VMs run.
pages: /images
order: 50
related: storage/builds, storage/disk, create/deploy, create/builder, config/image-policies, config/secrets
---
The **Images** page works with the OCI images that Legion's jails and bhyve VMs run. It has four tabs:

- **Cluster Node Images**: the images each node holds. Pull them ahead, load them from a \`.tar\`, download, scan, push, remove or prune them.
- **Cluster Registry**: the built-in cluster OCI registry (\`local://<namespace>/<name>:<tag>\`), its endpoint, backend, stored repositories and tags, short-lived CLI/Docker login tokens, and mark-and-sweep garbage collection.
- **Search & OCI Inspector**: search the FreeBSD catalog, Docker Hub and ghcr.io, and inspect any image's manifest, platforms, tags and signatures.
- **Package & Push**: build an image from a Containerfile or a Git repository and push it to the built-in cluster registry (\`local://...\`), ghcr.io, or any OCI registry.

Legion runs FreeBSD images natively. Linux images run in a jail through FreeBSD's Linux ABI, only on nodes started with \`--linux\`, and not every Linux image works there.

## Opening it

- In the side bar, choose **Storage and images**, then **Images**.
- Press \`g\` then \`i\`.
- Open the command palette and type \`Images\`.

The tab you open is kept in the address (\`?tab=nodes\`, \`?tab=registry\`, \`?tab=search\`, \`?tab=package\`), so a link or a reload keeps it. Cluster admins start on **Cluster Node Images**. Other users start on **Search & OCI Inspector**, and do not see the first tab.

The page works in one namespace: the one chosen in the side bar, or the first you have. Registry login Secrets, Builds and pushes use that namespace.

## What it shows

### Cluster Node Images

Two forms are at the top:

- **Pre-pull image to cluster**: an image reference, a target node (**All ready nodes** by default), a registry login Secret (**Public (no login)** by default), and **Pull**.
- **Load OCI / Docker .tar archive**: a file field (you can drop the file on it), the node, an optional tag override, and **Upload .tar**.

Below them, **Cached node images (n)** lists the images the nodes hold. Above the table:

- A search box that matches the reference, the node and the digest.
- **Jails & VMs**, **Jails** and **bhyve VMs** filter by workload.
- A node list (**All nodes** by default) reads only one node's images.
- **Refresh** reads the list again.
- **Prune unused** prunes layers on the chosen node, or on all ready nodes.

| Column | What it shows |
|---|---|
| **Reference** | The image's name and tag. A **bhyve VM** tag marks a VM image. |
| **Node** | The node that holds this copy. |
| **Platform** | The OS and architecture, for example \`freebsd/amd64\`. |
| **Layers** | How many layers it has. |
| **Used by** | The objects that run it, one per line, or **nothing**. |
| **Digest** | The start of the manifest digest. Hover for all of it. |
| **Actions** | **Details**, **Deploy**, and a menu with **Scan**, **Download .tar**, **Push to GHCR** and **Remove**. |

The list is read when the tab opens and when you choose **Refresh**. It does not update on its own.

### Image details

**Details** opens **Image details**, read from the node's copy:

| Field | What it shows |
|---|---|
| **Runs on** | OS and architecture. |
| **Created** | When it was built. |
| **Size** | Its compressed size. |
| **Used by** | Links to the Services, Jobs and CronJobs that name it, or "nothing you can see". |
| **Entrypoint**, **Command**, **User**, **Directory**, **Ports**, **Environment**, **Labels** | How it runs, from its config. |
| **Attestations** | Each attestation's type and package count, and whether it is signed. "signed by key" means an image policy verified it. "not verified: …" says why it failed. "unverified: no image policy covers it" means no [image policy](/docs/config/image-policies) names the image. |

Below the fields, an attestation with packages opens as **SBOM: n packages**, a table of each **Package** and **Version**. **History** lists how the image was built: each **Step**, the size of its **Layer** (or "none") and when it was **Created**.

### Vulnerabilities

**Scan** opens **Vulnerabilities**. It checks the image's FreeBSD packages against FreeBSD's VuXML, as \`pkg audit\` does. It shows **n vulnerable** or **no known vulnerability**, and how many packages it checked. For each vulnerable package, it lists the issues with a link, their CVEs and the affected versions. **Every package (n)** opens the full list.

### Cluster Registry

When a manager runs with \`--registry-listen\`, Legion serves a built-in HTTPS OCI Distribution v2 registry authenticated automatically with the cluster CA and namespace RBAC:

- **Endpoint**, **Backend** (\`fs:...\` or \`s3:...\`), **Repositories**, **Blobs**, **Storage**, and **Last GC**.
- **Mint CLI / Docker token** issues a short-lived token and a \`docker login\` command for external pushes/pulls.
- **GC dry-run** and **Run GC** (cluster admins only) sweep unreferenced manifests and blobs past the grace window while preserving live tags, active Service digests, and OCI 1.1 referrers.
- **Stored images (n)** lists each repository and tag you may read, with **Copy** (\`local://<namespace>/<name>:<tag>\`), **Deploy**, and **Delete**.

### Search & OCI Inspector

The left card, **Search FreeBSD catalog, Docker Hub & ghcr.io**, has a search field, a **GHCR login Secret** list and **Search**. The first visit searches with nothing typed, which lists popular images. **All sources**, **FreeBSD catalog**, **ghcr.io** and **Docker Hub** filter the results.

Each result shows its name, its source (**catalog**, **ghcr.io** or **Docker Hub**), and what it runs as:

| Tag | Meaning |
|---|---|
| **FreeBSD jail** | A FreeBSD image. |
| **Linux: --linux nodes** | A Linux image. It runs only on nodes started with \`--linux\`. |
| **likely Linux** | A Docker Hub image whose OS the search does not know. Most are Linux. |
| **OS not known** | The search does not know. **Inspect OCI** tells. |

**official** and a star count appear where the source gives them. Each result has its suggested tag, **Inspect OCI**, **Pre-pull** (cluster admins only) and **Deploy**.

When a search finds no FreeBSD image, a box offers **Build from FreeBSD packages**, and a link **Find the package’s name on FreshPorts**.

The right card, **OCI / GHCR Image Inspector**, takes any reference and a registry login Secret (**Public** by default). **Inspect** shows:

- **Image** and **Digest**.
- **Cosign policy**: **verified signature**, or **unsigned / no matching ImagePolicy**.
- **Workload**: **bhyve VM**, **FreeBSD Jail**, **Linux image**, or **Not runnable** with the OS it was built for.
- **Platforms**: each OS and architecture, or "single-manifest image".
- The image details described above.
- **Deploy this image**.
- **Available tags (n)**: up to 60 tags. Choose one to inspect it.

### Package & Push to GHCR

The left card, **Package jail image & push to GHCR**, makes a Build:

- **Containerfile** or **Git repository**.
- For a Containerfile, three starters: **FreeBSD minimal**, **FreeBSD nginx pkg** and **App daemon**, and a text box. You can drop a file on it.
- For Git, **Git URL**, **Branch or tag** and **Subdirectory**.
- **Push destination (GHCR or OCI registry)**, such as \`ghcr.io/your-org/jail-service:v1\`.
- **Registry credentials Secret**, with **New GHCR Secret…**.
- **Auto-rollout Service after push**: a Service whose container then runs the image, or **Do not roll out a Service (package & push only)**.
- **Build & Push Image**.

The right card, **Recent Build runs in shop**, lists the namespace's Builds, 15 to a page: **Build** (linked to its log), **Target image**, **Phase**, and **Keep log open**. See [Builds](/docs/storage/builds).

The forms keep what you typed while you switch tabs.

## Tasks

### How to pull an image to the nodes ahead of time

1. On **Cluster Node Images**, type the reference in **Pre-pull image to cluster**, for example \`ghcr.io/freebsd/freebsd-runtime:15.1\`.
2. Choose a node, or leave **All ready nodes**.
3. For a private registry, choose its login Secret.
4. Choose **Pull**. The page says "Pulled image (digest)".

From a search result, **Pre-pull** pulls it onto every ready node.

### How to load an image from a .tar archive

1. Under **Load OCI / Docker .tar archive**, choose the file or drop it.
2. Choose the node.
3. Optionally type a tag override, the name to load it under.
4. Choose **Upload .tar**.

Load it on every node that may run it. Name such images \`localhost/...\`, or give their containers \`pullPolicy: never\`, so that Legion never asks a registry for them.

### How to download an image as a .tar

In the row's menu, choose **Download .tar**. The browser saves the node's copy as an archive.

### How to deploy an image

Choose **Deploy** on a row or a search result, or **Deploy this image** in the inspector. The [Deploy](/docs/create/deploy) page opens with the image filled in.

### How to scan an image for vulnerabilities

In the row's menu, choose **Scan**. The dialog says "Auditing its packages…" until the scan ends.

### How to push a cached image to a registry

1. In the row's menu, choose **Push to GHCR**.
2. In **Push cached image to GHCR / Registry**, check the **Destination reference**. It defaults to \`ghcr.io/owner/<name:tag>\`.
3. Choose the **Registry Secret in shop**, or make one with **New GHCR Secret…**.
4. Choose **Push**. The page says "Pushed target (digest)".

### How to save a registry login

1. Choose **Add GHCR / Registry Login** at the top of the page, or **New GHCR Secret…** in a form.
2. Type the **Secret name** (\`ghcr-cred\` by default), the **Registry server** (\`ghcr.io\` by default), the **Username** and the **Token or password**. For ghcr.io, use a personal access token with \`write:packages\`.
3. Choose **Save Secret**.

The console saves a Docker config Secret in the page's namespace, and chooses it in every form.

### How to inspect an image in a registry

1. On **Search & OCI Inspector**, type the reference in the inspector, or choose **Inspect OCI** on a search result.
2. For a private image, choose its login Secret.
3. Choose **Inspect**. While it reads, the card says "Querying registry manifest & tags…".

### How to build an image from FreeBSD packages

1. Search for the software, for example \`redis\`.
2. If no FreeBSD image is found, choose **Build from FreeBSD packages**.
3. The **Package & Push to GHCR** tab opens with a Containerfile that installs the package of that name. Check the package's name, for example on FreshPorts.
4. Set the push destination and Secret, and choose **Build & Push Image**.

### How to build and push an image

1. On **Package & Push to GHCR**, choose **Containerfile** or **Git repository**, and fill it in.
2. Set the **Push destination** and the **Registry credentials Secret**.
3. Optionally choose a Service in **Auto-rollout Service after push**.
4. Choose **Build & Push Image**. The page says "Started Build namespace/name → image", and the build's log opens in the workbench.

For a fuller form, use the [Builder](/docs/create/builder).

### How to remove an image from a node

1. In the row's menu, choose **Remove**.
2. Confirm "Remove cached image image from n1?".

### How to prune unused layers

1. Optionally choose a node in the node list.
2. Choose **Prune unused**.
3. Confirm "Prune unreferenced image layers on n1?" (or "on all ready nodes").
4. The page says how many layers it removed: \`Removed {n} layers no image uses\`. Images themselves are removed only with **Remove**.

Prune removes layers no image uses. Nodes also prune on their own: an image that no container has used for an hour is removed, but only if a registry serves it. Images named \`localhost/...\` are kept, because no registry could give them back.

## Permissions

| Action | Needs |
|---|---|
| See **Cluster Node Images**, pull, load, push, remove, prune, **Pre-pull** | Cluster admin. |
| Search and inspect | Any signed-in user. A login Secret must be in a namespace you may read. |
| Save a registry login, build and push | The \`edit\` or \`admin\` role in the page's namespace, or cluster admin. |

## Troubleshooting

**"No cached images reported on the selected nodes."** No ready node reported images, or none matches the workload filter. Choose **Jails & VMs** and **All nodes**, then **Refresh**.

**"No FreeBSD package database in this image: nothing to audit."** The image has no \`pkg\` database, so the scan has nothing to check.

**Inspect shows Not runnable.** The image is built for another OS. Legion runs FreeBSD images, and Linux ones on \`--linux\` nodes.

**A pull fails with an authentication error.** Choose the registry login Secret. The Secret must be in the page's namespace.

**"No Builds in this namespace yet. Label at least one FreeBSD node with legion.builder=true to execute jailer image builds."** No Build exists yet. Builds run only on nodes labelled \`legion.builder=true\`. A Build waits as \`Pending\` until one is free.
`,Q=`---
title: Protecting a Volume
summary: Set a ZFS Volume's replica, snapshot schedules, scheduled backups and size in a form, and review the change before it is saved.
pages:
order: 20
related: storage/volumes, storage/volume-replicas, storage/backup-targets, concepts/volume-replication, concepts/partitions, observe/availability
---
The **Protection** tab of a Volume's page sets what keeps its data safe, without editing YAML. It covers four things:

- A **replica**: a copy on another node, sent as often as you ask.
- **Snapshot schedules**: snapshots taken every so often, the oldest pruned.
- **Backups**: copies sent to a [backup target](/docs/storage/backup-targets) on a schedule.
- The Volume's **size**: its ZFS quota.

Each change is shown as a diff before it is saved. The tab only applies to ZFS Volumes. For an NFS, iSCSI or plugin Volume it says: "Its data is on nfs storage, as available as what serves it: nothing to set here." Its **Data** tab likewise offers no snapshots, backups or restores: see [Volumes](/docs/storage/volumes#the-data-tab).

## Opening it

1. Open the Volume's page from the [Volumes](/volumes) page.
2. Choose the **Protection** tab.

The [Availability](/availability) page links here when a Volume needs protection. Such a link fills in the form for you:

- A fix for a Volume without a replica ticks **Keep a replica**, with copies every 30 seconds and **Fail over on its own**.
- A fix for a replica that fails over by hand sets **Fail over on its own**.

Nothing is saved until you review and save the change.

## What it shows

The form is filled from the Volume as stored. If the Volume changes while the tab is open, the form is filled again, unless you have changed it meanwhile.

### Replica

| Field | What it does |
|---|---|
| **Keep a replica** | Keeps a copy on another node. The interval is the most data you can lose if the node holding the data is lost. |
| **Copy every (seconds, at least 10)** | Seconds between copies. Suggestions: 10, 30, 60, 300, 900 and 3600. The default is 300. |
| **If node n1 is lost** | **Fail over by hand (legion volume promote)** or **Fail over on its own**. |
| **Keep it on** | The node that keeps the copy. **A node the leader picks** lets the leader choose a ready, active node. Cluster admins see the other nodes in the list. |

When you choose **Fail over on its own**, every task using the Volume must stop when its node is cut off from the cluster (\`onPartition: stop\`). Otherwise the old copy could take writes after the replica took over. If a Service using the Volume does not stop that way, a box explains this. It shows, for each such Service, a button **Set onPartition: stop on web**, with its own review. Saving it rolls the Service out again, one task at a time.

### Snapshots

Each schedule has an **Every** field (a duration such as \`1h\` or \`1d\`) and a **Keep** field (1 to 1000). **Remove** deletes a schedule.

- **Add a schedule** adds \`every 1h, keep 24\`. It is disabled at 8 schedules.
- **Hourly for a day, daily for a month** replaces the list with \`1h\` kept 24 and \`1d\` kept 30.

"None scheduled." means there are none. Each schedule must be at least one minute apart, and no two may have the same **Every**.

### Backups

| Field | What it does |
|---|---|
| **Back it up to a target** | Turns scheduled backups on. |
| **Target** | A [backup target](/docs/storage/backup-targets). Without one, the tab says "No backup target yet." and links to **Add one**. |
| **Every** | How often, for example \`1d\`. |
| **Keep** | How many backups the target keeps. |

### Size

**Size** is the Volume's ZFS quota, for example \`20Gi\`. Snapshots count against it.

## Tasks

### How to add a replica

1. Tick **Keep a replica**.
2. Set **Copy every**. Lower values lose less data but send more often.
3. Choose how to fail over, and optionally the node in **Keep it on**.
4. Choose **Review the change**.
5. Read the diff under **What would change** and the notes under it. For example: "The first copy to a node the leader picks is whole: all of its data." and "Up to 300 s of writes may be lost with node n1."
6. Choose **Save**. A message says the change was saved, and the form closes.

The [Replica](/docs/storage/volume-replicas) tab then appears on the Volume's page.

### How to make a Volume fail over on its own

1. With **Keep a replica** ticked, choose **Fail over on its own**.
2. If a box lists Services, choose **Set onPartition: stop on …** for each, review and save.
3. Choose **Review the change**, then **Save**.

If a Service still runs on when cut off, the notes say "Refused while web may run on cut off: set onPartition: stop on them first (below)." Saving then fails.

### How to schedule snapshots

1. Under **Snapshots**, choose **Add a schedule** or **Hourly for a day, daily for a month**.
2. Change **Every** and **Keep** as needed.
3. Choose **Review the change**, then **Save**.

Scheduled snapshots are named \`legion-auto-<every>-<time>\`, for example \`legion-auto-1h-20261122T143005Z\`. They appear on the **Data** tab.

### How to schedule backups

1. Make sure a backup target exists. If not, [add one](/backup-targets) first.
2. Tick **Back it up to a target**, pick the **Target**, and set **Every** and **Keep**.
3. Choose **Review the change**, then **Save**.

The **Data** tab then shows when the last backup ran and what the target holds.

### How to change the size

1. Type the new **Size**, for example \`50Gi\`.
2. Choose **Review the change**, then **Save**.

### How to remove protection

Untick **Keep a replica** or **Back it up to a target**, or remove the schedules, then review and save. The notes say what follows. For example: "Its replica is dropped: if node n1 is lost, so is the data." and "No more backups are taken; those on offsite stay."

The same settings in YAML:

\`\`\`yaml
apiVersion: legion/v1
kind: Volume
metadata:
  name: pgdata
  namespace: shop
spec:
  driver: zfs
  size: 20Gi
  replica:
    everySeconds: 30
    failover: automatic
  snapshots:
    - { every: 1h, keep: 24 }
    - { every: 1d, keep: 30 }
  backup: { target: offsite, every: 1d, keep: 7 }
\`\`\`

A stateful Service's claim takes the same \`replica\`, \`snapshots\` and \`backup\` fields, for each task's Volume.

## Permissions

You need the \`edit\` or \`admin\` role in the Volume's namespace, or cluster admin. Otherwise the fields are disabled and the reason shows where **Review the change** would be. Only cluster admins see the list of nodes in **Keep it on**.

## Troubleshooting

**"At least 10 seconds."** **Copy every** is below 10 or not a whole number. **Review the change** stays disabled.

**Review the change is disabled.** A field is not valid: a schedule without **Every**, a **Keep** outside 1 to 1000, or backups on without a target, an interval or a count.

**"Nothing would change."** The form matches what is stored.

**"It changed meanwhile: review the change again."** Someone changed the Volume after you reviewed. Review again, then save.

**"A smaller size than its data is refused by its node."** This note warns that the node refuses a size below what the data already uses.

**The save fails with an error from the API.** The API checks the change as \`legion apply\` does. Its message names the field, for example a schedule under one minute.
`,ne=`---
title: Volume replicas
summary: Watch a ZFS Volume's copy on another node, see whether it can fail over, and promote it when the node holding the data is down.
pages:
order: 30
related: storage/volume-protection, storage/volumes, concepts/volume-replication, concepts/partitions, concepts/high-availability, observe/availability
---
A ZFS Volume can keep a **replica**: a copy of its data on another node. The node holding the data takes a snapshot and sends it there every so often. The first copy is whole. Later copies send only what changed. If the node holding the data is lost, the Volume carries on from the last copy, and loses only what was written since.

The **Replica** tab of a Volume's page shows that copy. You turn the replica on, and choose how it fails over, on the [Protection](/docs/storage/volume-protection) tab. For how replication works across the cluster, see [Volume replication](/docs/concepts/volume-replication).

## Opening it

1. Open the Volume's page from the [Volumes](/volumes) page.
2. Choose the **Replica** tab.

The tab appears only for a Volume whose spec asks for a replica, or whose status still has one. The **Replica** fact on the **Details** tab, and the **Replica** column of the \`/k/Volume\` list, give a short form: the state, the node and the time of the last copy.

## What it shows

Everything on the tab comes from the Volume's status, as the leader's replicator writes it. It updates live, and the ages count up every second.

### The heading

The first line shows:

- The replica's **state** (see the table below).
- **copying for 1m 20s**, while a copy is under way.
- **kept on n2**, or **no node keeps it yet**.
- How often a copy is taken, for example **every 5m**.
- **fails over on its own** (automatic failover) or **fails over when its node is removed** (manual).

| State | Meaning |
|---|---|
| \`pending\` | No copy yet. |
| \`ready\` | The last copy is at most three intervals old. |
| \`stale\` | The last copy is older than three intervals, whatever the attempts since. The \`replica-stale\` alert says the same. |
| \`failed\` | The last attempt failed, or no node can keep the copy, while the last copy is not yet stale. |

If the last attempt failed, a red box shows the reason. **Copy** puts it on the clipboard.

### The tiles

| Tile | What it shows |
|---|---|
| **Last copy** | How long ago the last copy was taken: what the Volume could lose with its node. The meter fills toward stale, at three intervals. It is green, then amber from a third of the way, and red once stale. Before the first copy: "none yet". |
| **Last sent** | The bytes the last good copy sent, and whether it was "a whole copy" or "what changed", with how long it took. |
| **Failover** | **Manual**, **Ready** or **Blocked**. See below. |

The **Failover** tile reads:

- **Manual**: the replica takes over when you remove the node holding the data (\`legion delete node\`), or when you promote it while that node is down.
- **Ready**: automatic failover is set and nothing stops it. If the node went down now, the Volume would carry on from this copy once the pods there have stopped.
- **Blocked**: automatic failover is set, but something stops it. The tile lists each reason, for example a task that may run on when cut off, or a replica node that is not ready.

### Promote the replica

**Promote the replica** hands the Volume to its replica now. It is enabled only when both of these hold:

- The replica holds a copy of the data from the node that holds it now.
- That node is \`down\`.

Otherwise the button is disabled and the text beside it says why. For example: "Its node, n1, is ready: only a Volume whose node is down is handed over", or "No copy of its node's data yet".

### Copies

The **Copies** table lists the last 10 copies, newest first.

| Column | What it shows |
|---|---|
| **When** | How long ago it began. Hover for the date and time. |
| **Took** | How long it took. |
| **Sent** | The bytes sent, or \`—\` for a failed copy. |
| **Kind** | **whole** or **changes**. |
| **Result** | **copied**, or the error. |

## Tasks

### How to check that a replica is current

1. Open the **Replica** tab.
2. Check that the state is \`ready\` and that the **Last copy** meter is green.
3. If the state is \`failed\` or \`stale\`, read the red message and the **Result** column of the **Copies** table.

### How to promote the replica

Promote only when the node holding the data is down and you know it will not come back soon.

1. Check that **Promote the replica** is enabled. The text beside it says "Its node is down: the Volume can carry on from this copy now."
2. Choose **Promote the replica**.
3. The console explains what happens: the Volume carries on from the copy taken some time ago. What was written on the old node since is lost. What still runs there writes to a copy that is dropped once the node is back.
4. Type the Volume's name and choose **Promote**.
5. A message says "pgdata carries on on n2". The Volume's tasks start on the replica's node, and a new replica is made.

The CLI does the same with \`legion volume promote\`.

### How to change or remove the replica

Use the [Protection](/docs/storage/volume-protection) tab. Untick **Keep a replica** to drop it, or change **Keep it on** to move it. A new node gets a whole copy, and the old copy is dropped.

## Permissions

| Action | Needs |
|---|---|
| See the tab | Any role in the Volume's namespace. |
| Promote the replica | The \`edit\` or \`admin\` role in the namespace, or cluster admin. |

The node's state comes from the node list. A user who cannot read nodes sees the node's state as "not known", and **Promote the replica** stays disabled.

## Troubleshooting

**"No copy yet: the first starts once a node can keep it."** The leader has not found a node for the copy. A replica node must be ready and active, have what Legion requires, and not be the node holding the data. Check the [Nodes](/k/Node) list.

**The state stays \`failed\`.** Read the message. A copy cut short (a dropped link, a restarted daemon) is resumed from where it stopped on the next attempt.

**The state is \`stale\`.** No copy has succeeded for three intervals. The data the Volume could lose grows with every minute. Fix the cause shown in the message.

**Failover shows Blocked.** Each reason is listed. A common one is a Service using the Volume without \`onPartition: stop\`. Set it from the [Protection](/docs/storage/volume-protection) tab.

**Every copy is whole.** A rollback removed the replica's base snapshot, or the data moved to another node. The next copy after a whole one sends only what changed.
`,re=`---
title: Volumes
summary: Create, inspect, snapshot, move, back up, restore and delete the Volumes that keep your services' data.
pages: /volumes, /k/Volume, /k/Volume/*
order: 10
related: storage/volume-protection, storage/volume-replicas, storage/backup-targets, storage/disk, concepts/volume-replication, apps/services
---
A Volume keeps a service's data across restarts and moves. It is one of three kinds of storage:

- A **ZFS dataset or block zvol** on one node (driver \`zfs\`, the default). \`volumeMode: filesystem\` (default) creates a ZFS filesystem mounted into jail pods; \`volumeMode: block\` creates a ZFS \`zvol\` (with required \`size\`, optional \`sparse: true\` thin provisioning and \`volblocksize\` in \`512B–128Ki\`) attached to bhyve VM pods via \`vm.disks\` (\`virtio-blk\` or \`nvme\`). Both support snapshots, moves to other nodes, replicas, scheduled snapshots and backups.
- An **NFS export** (driver \`nfs\`), mounted on every node whose tasks use it. Tasks on any number of nodes can use it at once.
- An **iSCSI LUN** with a UFS file system (driver \`iscsi\`). One node at a time logs in to it while its tasks use it.

A fourth driver, \`plugin\`, hands the Volume to an executable in the node's plugin directory. You can only create it in YAML.

A Service uses a Volume in two ways. A pod volume with \`volume: { name: pgdata }\` mounts a Volume you made. In a stateful Service (\`mode: stateful\`), a pod volume with \`claim: { size: 10Gi }\` makes one Volume for each task. Legion names that Volume \`<claim>-<service>-<ordinal>\`: a claim \`data\` in Service \`db\` gives \`data-db-0\`, \`data-db-1\`, and so on. Legion keeps claimed Volumes when the Service shrinks or is deleted.

## Opening it

- In the side bar, choose **Storage and images**, then **Volumes**.
- Press \`g\` then \`v\`.
- Open the command palette and type \`Volumes\`.

The **Volumes** page (\`/volumes\`) is the main view. Each Volume also has its own page at \`/k/Volume/<namespace>/<name>\`. Open it from a Volume's name in any table. The generic list at \`/k/Volume\` shows the same Volumes in the layout every kind uses. To open it, choose **Volumes** in the breadcrumb of a Volume's page.

The pages show the namespace chosen in the side bar, or every namespace you may read.

## What it shows

### The Volumes page

The page begins with status tiles. A tile appears only when the console has data for it.

| Tile | What it says |
|---|---|
| **Storage health** | How many of the nodes' ZFS pools are \`ONLINE\`, and how many read, write or checksum errors they report. Only for users who can see nodes. |
| **Capacity** | The share of pool space in use across all nodes, with the used, total and free bytes. |
| **Pool verification** | Whether a scrub is running, whether any pool was never scrubbed, and whether the last scrub found errors. The note gives the age of the oldest scrub. You schedule scrubs on the node's page. |
| **Live I/O** | The bytes read and written per second, and the read and write IOPS, summed over every node's pool. |
| **Volumes** | How many Volumes there are, how many are in use, detached, have a replica, or are lost. |

**Pools by node** shows one card per node that reports its ZFS pool. Each card gives the used and free space and a meter. The meter turns amber at 75% and red at 90%. The cards update with every node heartbeat.

**Volumes (n)** is the inventory table. Filter it with the box above it. The filter matches the namespace and name, the node, the driver and the Services that mount the Volume. Click a column heading to sort by it.

| Column | What it shows |
|---|---|
| **Volume** | \`namespace/name\`, linked to the Volume's page. A red **lost** tag means the node holding the data was removed from the cluster. An amber **moving to n2, copying** tag means its data is moving to another node. It turns red when the last attempt failed; hover it for the reason. |
| **Driver** | \`zfs\`, \`nfs\`, \`iscsi\` or \`plugin\`. |
| **Node** | The node holding the data, or the node the spec asks for. \`—\` until a task first uses it. |
| **ZFS space / Quota** | For a ZFS Volume the node reports: used of total space, the percentage and a meter. Otherwise the \`size\` from the spec, or \`—\`. |
| **Mounted by** | Each Service whose pod mounts this Volume, linked to the Service: one naming it under \`volume:\`, or a stateful Service whose claim made it (\`<claim>-<service>-<ordinal>\`). **detached** when none does. |
| **Actions** | **Snapshots & Migrate** and **Backup** (ZFS only), and **Delete**. **Backup** is disabled until a task has used the Volume, and for a lost Volume: there is no data to back up. Its tooltip says why. |

Under the table is **Restore Volume from ZFS backup stream**, a form that uploads a backup file. See [How to restore a backup file](#how-to-restore-a-backup-file).

### The Volume's page

The top of the page shows the Volume's name, its namespace and these buttons:

- **Keep events open** opens the Volume's events in the workbench at the bottom of the screen.
- **Edit YAML** opens the Volume in [Apply YAML](/docs/create/apply).
- **Move**, with a node name field, moves the data to another node. It is disabled for an NFS, iSCSI or plugin Volume, whose data is not on a node.
- **Delete** deletes the Volume.

The tabs are:

| Tab | What it holds |
|---|---|
| **Details** | Notes on the Volume, a move of its data while one runs or has just ended (see [Following a move](#following-a-move)), then its facts: **Driver**, **Node** (linked to the node), **Size**, **Lost** (the node it was lost with), **Replica** (the replica's state, node and the time of the last copy), **Version**, **UID** and **Labels**. Empty facts are left out. |
| **Data** | For a ZFS Volume: snapshot schedules, ZFS snapshots, scheduled backups, a backup download and a restore form. See [The Data tab](#the-data-tab). |
| **Protection** | A form for the replica, snapshot schedules, backups and size. See [Protecting a Volume](/docs/storage/volume-protection). |
| **Replica** | Only for a Volume that keeps a replica, or kept one. See [Volume replicas](/docs/storage/volume-replicas). |
| **Events** | What happened to the Volume lately, newest first, followed live. |
| **YAML** | The whole object, including its status. A move in progress is under \`status.migration\`. |

The page follows the Volume live. If someone deletes it while you look, a red **deleted** tag replaces the buttons.

### Following a move

While a Volume's data moves, the **Details** tab begins with a card for the move:

- **Moving to n2**, from the node the data is on, with the phase as the Volume's status gives it. \`copying\` sends a full copy while the tasks run. \`copied\` means the copy is on the new node and the tasks stop next. \`finishing\` sends what changed since the copy, with the tasks stopped.
- If the last attempt failed, the reason, in red. Legion tries again, waiting longer after each failure.
- The stages as the leader follows them (\`preparing\`, \`full-copy\`, \`stopping\`, \`switch-over\`, \`cleanup\`), the current one outlined, how long the move has run and the bytes sent.

When the move ends, the card says **Moved to n2**, **Move to n2 called off** or **Move to n2 failed**, with when it ended, how long it took and why. It stays as long as the leader keeps the operation, an hour. While the old node still holds a copy of the data, the page says so: the leader drops it.

The same move is in the workbench's **Activity** tab.

### The Data tab

Only a ZFS Volume has snapshots, backups and restores from a backup file. For an NFS, iSCSI or plugin Volume the tab says that its data is kept where it is served, and that you snapshot, back up and restore it there. The managers refuse a backup of such a Volume, and a backup file is always of a ZFS Volume.

For a ZFS Volume the tab begins with two sections.

**Snapshot schedules** lists each schedule as "Every 1h, the last 24 kept". Beside each one is the last snapshot it took, how long ago, and how many it keeps. If the last attempt failed, the reason shows in red. "none taken yet" means the schedule has not run yet. Without schedules, the tab shows an example to put in the YAML. Change schedules on the **Protection** tab.

**ZFS snapshots** lists the Volume's snapshots, oldest first, with a search box. Each row has **Roll back**, **Copy to a new Volume** and **Delete**. Above the table, a field and **Take snapshot** make a new one, and **Refresh** reads the list again. Legion's own snapshots start with \`legion-\`. Of those, only the scheduled ones (\`legion-auto-<every>-<time>\`) are listed.

The tab then shows:

- **Scheduled backups**: the target, how often and how many are kept, when the last backup ran, and a table of the backups the target holds, newest first. Each backup has **Restore…**.
- **Backup**: **Download a backup** streams a backup file of the Volume to your browser. Until a task has used the Volume, or once it is lost, the tab says instead that there is no data to back up.
- **Restore**: a file field, a node field and **Restore**, which uploads a backup file.

### The generic list

The \`/k/Volume\` list shows **Name**, **Namespace**, **Driver**, **Node**, **Size**, **Lost**, **Moving** (the node its data moves to and the phase, while it moves) and **Replica**. The filter takes words, which match names, and labels as \`key=value\`, \`key!=value\` or \`!key\`. The count beside it reads "n of total, live".

Click the arrow before a name to open the row. It shows the Volume's **Snapshots** and what happened to it **Lately**. For a Volume that is not ZFS, not placed yet or lost, **Snapshots** says why it has none. Tick rows to act on them: the toolbar then offers **Delete** and **Clear**.

## Tasks

### How to create a Volume

1. On the Volumes page, choose **New Volume**.
2. Choose the **Namespace** and type a **Volume name**, for example \`pgdata\`.
3. Choose a **Storage driver**: **ZFS dataset (copy-on-write, snapshots, live migration)**, **NFSv4 shared export** or **iSCSI block LUN**.
4. For ZFS, choose **Volume mode**: **Filesystem dataset (jail pods)** (optional **Quota size** such as \`10Gi\`) or **Block zvol (bhyve VM disk)** (required **Volume size** such as \`20Gi\`, optional **Thin provisioned (sparse)** and **Block size** \`512B–128Ki\`), and optionally a node in **Pin to node**. With no node, the Volume is placed with the first task that uses it.
5. For NFS, type the **NFS server** and the **Export path**.
6. For iSCSI, type the **iSCSI portal** (\`host:port\`), the **Target IQN** and the **LUN** number.
7. Choose **Create Volume**. The page says "Created Volume namespace/name".

The same Volume in YAML, for [Apply YAML](/docs/create/apply):

\`\`\`yaml
apiVersion: legion/v1
kind: Volume
metadata:
  name: pgdata
  namespace: shop
spec:
  driver: zfs
  size: 20Gi
\`\`\`

An NFS Volume:

\`\`\`yaml
apiVersion: legion/v1
kind: Volume
metadata:
  name: shared
  namespace: shop
spec:
  driver: nfs
  nfs:
    server: nas.internal
    path: /exports/shared
\`\`\`

> **Tip:** A stateful Service makes its own Volumes from its claims. You do not create those here.

### How to take a snapshot

1. Open the Volume's page and choose the **Data** tab. You can also choose **Snapshots & Migrate** on the Volumes page.
2. Type a name in the snapshot name field, for example \`pre-upgrade\`. A name may not start with \`legion-\`.
3. Choose **Take snapshot**.

ZFS takes the snapshot at once, while the tasks run. Snapshots hold what changed since, so they count against the Volume's size.

### How to roll back to a snapshot

1. In the snapshot table, choose **Roll back** on the snapshot.
2. The console asks: "Roll pgdata back to @pre-upgrade? Newer data and newer snapshots on this dataset will be discarded." Confirm.

> **Important:** A rollback destroys every later snapshot, including scheduled ones and the base of the replica and of backups. The next replica copy and the next backup are then whole copies.

### How to copy a snapshot into a new Volume

1. On the **Data** tab, choose **Copy to a new Volume** on the snapshot.
2. A field appears with the name \`<volume>-copy\`. Change it if you like.
3. Choose **Copy**. The page says "Made Volume name from @snapshot".

The new Volume is on the same node. The original Volume does not change.

### How to delete a snapshot

1. Choose **Delete** on the snapshot.
2. Confirm "Delete snapshot @name from volume?".

### How to move a Volume to another node

A ZFS Volume's data can move to another node. Legion copies the data while the tasks run, stops the tasks, sends what changed, and starts the tasks on the new node.

1. On the Volume's page, type the node name in the field beside **Move**, and choose **Move**. You can also choose **Snapshots & Migrate** on the Volumes page, pick the node under **Cross-node live ZFS migration** and choose **Migrate dataset**.
2. The console asks "Move pgdata to n2? Its tasks stop while its data moves." Under the question it checks what the move would do: tasks that stop, the data that moves and its size, and anything that blocks the move. **Move** stays disabled while the check runs or something blocks it.
3. Confirm. The page says "pgdata moves to n2".

Follow the move on the Volume's **Details** tab (see [Following a move](#following-a-move)), or in the workbench's **Activity** tab. Both show each stage (\`preparing\`, \`full-copy\`, \`stopping\`, \`switch-over\`, \`cleanup\`) and the bytes sent. On the Volumes page, the row's **moving** tag says where it goes and the phase.

### How to download a backup

- On the Volumes page, choose **Backup** on a ZFS Volume.
- Or on the **Data** tab, choose **Download a backup**.

Only a ZFS Volume a task has used can be backed up. Back up an NFS, iSCSI or plugin Volume's data where it is kept.

The file is named \`<namespace>-<name>-<time>.volume\`. The backup is a snapshot taken while the tasks run. It is crash-consistent: an application whose files must agree, such as a database, recovers from it as from a power cut.

### How to restore a backup file

A backup file names the namespace and Volume it came from.

1. On the Volumes page, under **Restore Volume from ZFS backup stream**, choose the file, or drop it on the field.
2. Choose the target node. Cluster admins pick it from a list; other users type it.
3. Choose **Upload & Restore**. When the upload ends, the page says "restored namespace/name on node (n bytes)".

The Volume the backup names must not exist yet. On a Volume's **Data** tab, the **Restore** form does the same and asks first.

### How to restore a lost Volume

A Volume is **lost** when its node was removed from the cluster with the data on it. No task uses it until you restore it or delete it.

1. Open the Volume's **Data** tab. It says "Lost with its node: restore a backup into it on another node."
2. Choose a backup file and type the node to restore onto.
3. Choose **Restore into it** and confirm.

### How to restore from a backup target

1. On the **Data** tab, under **Scheduled backups**, choose **Restore…** on a backup.
2. Type the node to restore onto, and the name of the new Volume. It defaults to \`<volume>-restored\`.
3. Choose **Restore**.

The backup becomes a new Volume. The original stays as it is.

### How to delete a Volume

1. On the Volumes page, choose **Delete** on the row. On the Volume's page, choose **Delete** at the top.
2. The console asks you to type the Volume's name. Its data is destroyed.

On the Volumes page, **Delete** is disabled while a Service names the Volume. The API refuses the deletion while a task uses it. On the \`/k/Volume\` list, you can delete several chosen Volumes at once. The console then asks you to type how many you chose.

> **Note:** Deleting a Volume leaves its replica's dataset on the replica's node.

## Permissions

| Action | Needs |
|---|---|
| See Volumes, snapshots, events | Any role in the namespace. |
| Create, snapshot, roll back, copy, delete, move, restore | The \`edit\` or \`admin\` role in the Volume's namespace, or cluster admin. |
| See pool health, verification and the node list for moves | Cluster admin. |

When you may only look, buttons stay visible but disabled. Their tooltip says why, for example "your role in shop is view". **New Volume** and **Upload & Restore** need a write role in at least one namespace.

## Troubleshooting

**"No Volumes found in this scope."** No Volume is in the namespace chosen in the side bar. Choose another namespace, or create one.

**"Volume is not placed on a node yet."** or **"Snapshots become available once the Volume is placed on a node."** A ZFS Volume is placed when its first task starts, or when you set its node. Snapshots are possible only after that.

**"Volume node is lost; restore a backup first."** The node with the data was removed. See [How to restore a lost Volume](#how-to-restore-a-lost-volume).

**A stateful Service's Volume shows detached.** Its claim is for an ordinal the Service no longer has (it was scaled down): the Volume is kept, with its data, for when it is scaled up again. Delete it once you no longer need that data.

**Delete is disabled with "In use by a Service".** A Service's pod names the Volume, or a stateful Service's member uses it as its claim. Remove it from the Service, or scale the Service down, first.

**A move does not start.** The confirmation lists what blocks it, after "Blocks:". Fix that first. If the check could not run, it says "Not checked first:" and the reason.

**Space shows \`—\`.** The node has not reported the Volume's space yet, or the driver is not ZFS.

**A move says "The last attempt failed".** The reason follows, for example a node out of space. Legion tries again by itself, waiting longer each time. Fix the cause, or move the Volume elsewhere.

**"No data yet: no task has used it."** A ZFS Volume has no dataset until its first task starts: there is nothing to back up yet.
`,ie=e({topics:()=>$}),$=t(Object.assign({"../docs/apps/cronjobs.md":ee,"../docs/apps/git-repos.md":n,"../docs/apps/jobs.md":r,"../docs/apps/resources.md":i,"../docs/apps/service-details.md":a,"../docs/apps/services.md":o,"../docs/apps/stacks.md":s,"../docs/apps/tasks.md":c,"../docs/cluster/audit.md":l,"../docs/cluster/clusters.md":u,"../docs/cluster/nodes.md":d,"../docs/cluster/operations.md":f,"../docs/cluster/plugins.md":p,"../docs/cluster/settings.md":m,"../docs/concepts/high-availability.md":h,"../docs/concepts/partitions.md":g,"../docs/concepts/preferred-placement.md":_,"../docs/concepts/replication.md":v,"../docs/concepts/volume-replication.md":y,"../docs/config/access.md":b,"../docs/config/alert-receivers.md":x,"../docs/config/configs.md":S,"../docs/config/image-policies.md":C,"../docs/config/namespaces.md":w,"../docs/config/quotas.md":T,"../docs/config/secrets.md":E,"../docs/config/workload-identity.md":D,"../docs/create/apply.md":O,"../docs/create/apps.md":te,"../docs/create/builder.md":k,"../docs/create/deploy.md":A,"../docs/create/import.md":j,"../docs/create/templates.md":M,"../docs/network/network-policies.md":N,"../docs/network/network.md":P,"../docs/network/routes.md":F,"../docs/observe/alerts.md":I,"../docs/observe/availability.md":L,"../docs/observe/diagnostics.md":R,"../docs/observe/log-sinks.md":z,"../docs/observe/overview.md":B,"../docs/observe/topology.md":V,"../docs/reference/glossary.md":H,"../docs/reference/shortcuts.md":U,"../docs/start/command-palette.md":W,"../docs/start/index.md":G,"../docs/start/signing-in.md":K,"../docs/start/tour.md":q,"../docs/storage/backup-targets.md":J,"../docs/storage/builds.md":Y,"../docs/storage/disk.md":X,"../docs/storage/images.md":Z,"../docs/storage/volume-protection.md":Q,"../docs/storage/volume-replicas.md":ne,"../docs/storage/volumes.md":re}));export{$ as n,ie as t};