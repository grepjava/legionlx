---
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
- Or select the **Nodes** tile on the [Overview](/), or press Ctrl+K and type `Nodes`.
- To open one, select its name, or a node's name in any list (a task's **Node** column, a Volume's). Its page is `/k/Node/_/<name>`.

> **Tip:** The side bar's **Nodes** switch shows the cluster as a tree, by node, with what runs on each.

## What it shows

### The list

| Column | What it is |
|---|---|
| **Name** | The node's name. |
| **State** | `ready`, `suspect`, `down` or `unknown`, from its heartbeats. See [Node states](#node-states). |
| **Availability** | `active`, `pause` or `drain`: whether it takes tasks. See [Availability](#availability). |
| **Role** | `manager` or `worker`. |
| **Platform** | Its operating system and architecture, for example `freebsd/amd64`. |
| **Address** | Where managers and other nodes reach its agent. |
| **Host** | `lacks ID, ...` when a host check keeps new tasks off it; empty otherwise. |

The list is live. The arrow before a name opens the row on **Lately**, the node's latest events.

### Node states

Agents send a heartbeat every 2 s. The leader judges them:

| State | When | What it means |
|---|---|---|
| `ready` | Heard from. | It takes tasks, as its availability allows. |
| `suspect` | Silent for 10 s. | Its tasks leave the services' endpoints, so no new connections reach them. It gets no new tasks. Nothing is replaced yet. |
| `down` | Silent for 40 s. | Its tasks are orphaned and replaced on other nodes. |
| `unknown` | Not reported yet. | |

A node heard from again is `ready` again. A new leader marks nothing `down` until it has led for 40 s. See [When a cluster splits](/docs/concepts/partitions).

### Availability

| Availability | What it means |
|---|---|
| `active` | Takes new tasks. The default. |
| `pause` | Keeps its tasks but takes no new ones. |
| `drain` | Its tasks move to other nodes, and its Volumes' data with them. |

### Roles

- **manager**: keeps a copy of the cluster's state and votes in Raft. One manager leads. Managers also run tasks, unless started with `--no-agent`.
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
- **Taints**: each taint as `key=value:Effect`, with **×** to remove it and a form to add one.
- **Host**: `has what Legion needs`, or each `legion doctor` check found lacking, as `ID required` or `ID advised`, its state (`unmet`, `unsupported`, `unknown`), what was found and `fix: ...`. When a required check is lacking, it says `Takes no new tasks until this is put right; what runs here stays.` **Also required here** lists advised checks this node treats as required.
- Tiles: **Host** (FreeBSD release, when it booted, load), **Storage health** (pools online, errors), **Capacity** (pool space used) and **Pool verification** (last scrub).
- **Host**: **FreeBSD** (release and kernel), **Boot** (`UEFI` or `BIOS`), **Load** (over 1, 5 and 15 minutes) and **Up since**.
- **Pools**: a row per ZFS pool with **Pool**, **Health** (`ONLINE`, `DEGRADED`, `FAULTED`...), **Used** (a meter and the space free), **Errors** (read, write and checksum, and how many were taken as seen) and **Last scrub**.
- Notes written on the node, kept as Configs in `default` (see [Notes](/docs/apps/resources#notes)). As the node is the cluster admin's, only the cluster admin adds or changes them here.

**Tasks** holds three cards, **Allocatable** (CPU and memory tasks may request), **In use now** (CPU and memory of the tasks you can see) and **Tasks** (how many, how many running), then a table with **Task**, **Namespace**, **State**, **IP**, **CPU** and **Memory**. It is live; CPU and memory come with the heartbeats.

## Tasks

### How to pause a node

On the node's page, select **Pause**. It keeps its tasks and takes no new ones. Select **Activate** to let it take tasks again. Neither asks first.

### How to drain a node

1. On the node's page, select **Drain**.
2. The confirmation says `Drain NAME? Its tasks move to other nodes.` and shows what the leader works out the drain would do: the Volumes that move, from where to where, and how much data; what blocks it; what to know first.
3. If something blocks it, the **Drain** button stays disabled: deal with what blocks it first. Otherwise select **Drain**.

The drain's progress shows in the bottom bar's activity. A replicated database's primary on the node is handed to a replica first. Select **Activate** to take the node back.

### How to hand leadership to a manager

On a manager's page that is not the leader, select **Lead** and confirm. The leader goes quiet while its lease runs out, then the manager you chose is elected. Nothing is placed or changed meanwhile; no node goes down and running tasks carry on. The toast says how long nothing was written.


To have a manager take leadership back by itself after a restart, label it `legion.lead=true`. See [Preferred leader and primary](/docs/concepts/preferred-placement).

### How to promote a worker to a manager

Select **Promote** on the worker's page and confirm. Its daemon takes the role up and starts again. The Overview's **Managers** tile then lists it, tagged `learner` until it votes.

### How to demote a manager to a worker

1. Select **Demote** on the manager's page.
2. The confirmation shows what it leaves the managers with: an election if it leads, fewer than three voters, only one manager left that may lead.
3. Demoting the last manager that may lead is refused. To move leadership, use **Lead** rather than demoting the leader.

### How to label a node

On **Details**, type `key=value` under **Labels** and select **Add**. Select **×** to remove one. Labels Legion reads:

| Label | Effect |
|---|---|
| `legion.lead=true` | The cluster prefers this manager as its leader. |
| `legion.ingress=true` | The node serves HTTPS routes. Once any node has it, only nodes with it may read routes' certificates. |

Services choose nodes by their labels in their placement constraints.

### How to taint a node

1. Under **Taints**, give a **key**, an optional **value**, and an **Effect** (see the table below).
2. Select **Add** and confirm. For `NoExecute`, the confirmation says `Tasks without a toleration for it move away.`

| Effect | What it does |
|---|---|
| `NoSchedule` | No new tasks, unless their Service tolerates the taint. |
| `PreferNoSchedule` | The node is a last choice. |
| `NoExecute` | Also moves running tasks away that do not tolerate it. |

To remove a taint, select **×** beside it and confirm.

### How to take pool errors as seen

When a pool's error counts rise, the `pool-errors` alert is raised. Once you have dealt with the cause, select **Take errors as seen** and confirm. Only more errors raise the alert again.

### How to scrub pools now or on a schedule

Select **Scrub now** on a pool row (or **Scrub all now** below the table) to start an immediate ZFS scrub on healthy idle pools.

To scrub on a recurring schedule, type a number of days in **Scrub every** and select **Set**. The node's agent scrubs its pools that often. Empty it and select **Set** for no scheduled scrubs. A pool unscrubbed longer than its schedule (35 days when none is set) raises `scrub-overdue`.

### How to remove a node

1. Drain it first, so its tasks and Volumes leave while it can still hand them over.
2. On its page, select **Delete**. The confirmation says `It leaves the cluster: its tasks are placed elsewhere, and it has to join again to come back.` and shows the leader's check of the removal.
3. Type the node's name and select **Delete**.

> **Important:** Removing a node is your word that it has stopped. Legion cannot stop a node it cannot reach. Before removing a node that is down but not drained, make sure it is off. See [When a cluster splits](/docs/concepts/partitions#removing-a-node).

## Permissions

Only the cluster admin may list, read, change or remove Nodes. A user sees the nodes their tasks run on by name only, and is refused the Nodes page (`user NAME may not read Nodes: they are cluster-scoped`).

## Troubleshooting

- **A node is `suspect` or `down`.** Its agent is not heard from. Check the machine, its network and its daemon (`service legion status`). See [Diagnostics](/docs/observe/diagnostics).
- **The Host column says `lacks ID`.** A required host check is lacking, and the node takes no new tasks. Open its page: **Host** says what is lacking and how to fix it.
- **`Its agent has not said yet: it reads the host every 10 s.`** The node has not reported its host. Its agent may be from an older build.
- **`No pools reported: the host has none, or its agent has not read them yet.`**
- **`The node changed meanwhile (its heartbeat, perhaps); try again.`** A taint was written over a version that changed. Try again.
- **The drain's button stays disabled.** The check found something that blocks it, such as work no other node would take, or a Volume that cannot move. Deal with it, or drain from the CLI with `--force`.
- **No Lead button on a manager.** It is already the leader, or the console does not know the leader yet.
