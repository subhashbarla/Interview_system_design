# 09 — Problem: Task Collaboration and Real-Time Sync (Asana)

**Self-test sheet. No answers here.** Reference guide: `09-solution-task-collaboration-sync.md`
**Time box:** 45 minutes for sections 1–2, then 30 minutes each for sections 3 and 4.
**Failure modes under test:** Hibernate N+1 and lazy loading; persistence-context bloat in bulk edits; lost updates and list-ordering races under concurrent edits; out-of-order change-feed events reaching clients.
**Patterns under test:** Command (edits as operations), Observer (change feed).

---

## 1. Business and scale context

### Problem statement

You own the **Task Service** and the **Sync Service** of a work-management product. Teams keep tasks in projects; a project is an ordered list of sections, each an ordered list of tasks. A task can live in several projects at once. Many people look at the same project at the same time, and every edit — rename, assign, set a due date, complete, drag to a new position — must appear on everyone else's screen within about a second, in a state that all clients agree on.

Clients (web, desktop, mobile) keep a local copy of the projects they have open. They apply their own edits optimistically, send them to the server, and receive everyone's edits over a WebSocket.

### Scale

| Metric | Value |
|---|---|
| Daily active users | 5 million, in about 150,000 organisations |
| Mutations per user per day | about 40 |
| Mutations per day | 5M x 40 = 200 million (average 2,300/s, peak 10,000/s) |
| Project loads per day | 5M x 60 = 300 million (average 3,500/s, peak 15,000/s) |
| Concurrent WebSocket connections at peak | 2 million |
| Live subscribers per changed project (average) | 4, so about 40,000–50,000 socket pushes/s at peak |
| Typical project | 200–500 tasks; the largest have 100,000 |
| Tasks created per day | 5M x 5 = 25 million |
| Task row | about 1.5 KB |
| Task storage, 5 years | 25M x 1.5 KB x 365 x 5 = about 68 TB before replication |
| Change record | about 0.5 KB; 200M/day = 100 GB/day (kept hot for 30 days = 3 TB) |

### Functional requirements

1. Edit task fields: name, description, assignee, due date, completion, tags, custom fields.
2. Reorder tasks within and across sections; add a task to several projects.
3. Bulk edit: select up to 20,000 tasks and change a field, move them, or import them from CSV.
4. Real-time propagation of every change to all viewers of the affected projects.
5. A client that was offline or disconnected catches up without reloading everything.

### Non-functional requirements

1. Edit latency p99 under 150 ms; project load p99 under 400 ms for a 500-task project.
2. Propagation to other viewers p99 under 1 second.
3. **Convergence:** all clients viewing a project end in the same state and the same order, whatever order messages reached them in.
4. No silently lost edits: two people changing different fields of one task both keep their change.
5. Editing stays available when the real-time path is degraded.

---

## 2. Architecture and scale pressure tests

**A1. Sharding key.** Compare `workspace_id` (tenant), `project_id` and `task_id` as the shard key, given that a task can belong to several projects and that "My Tasks" lists a user's tasks across all projects in a workspace. Pick one and say what you give up.

**A2. Where does the sequence come from?** Clients need a per-project sequence number to detect missed events. Compare three ways to produce it: (a) a counter row per project incremented inside the write transaction, (b) a database sequence or auto-increment id on the change table, (c) a downstream sequencer that numbers events after they leave the database. For each: is it gap-free, does it match commit order, and what does it cost?

**A3. Fan-out routing.** Changes land in Kafka. Two million sockets are spread over about 60 gateway nodes. How does a change for project P reach exactly the nodes that have viewers of P? Evaluate "every gateway consumes the whole topic and filters" against the alternatives.

**A4. Single points of failure.** Walk the edit path and the propagation path. For each component, say what users see when it fails. In particular: if the entire real-time path is down for ten minutes, what still works, and how do clients recover afterwards?

**A5. Consistency versus availability.** Which operations need a strongly consistent answer and which can converge later? A user edits a task and immediately reloads the page; the reload is served by a read replica. What can go wrong, and how do you prevent it without sending all reads to the primary?

**A6. Snapshot-to-stream handoff.** A client opens a project: it needs the current state and then a live stream. Describe a protocol with no window in which a change is missed or applied twice. What changes when the snapshot is paginated over several requests?

**A7. [Staff] The giant project.** One customer has a 100,000-task project with 5,000 concurrent viewers and runs bulk edits of 20,000 tasks during business hours. Which parts of your design break first, and what do you change — for that tenant only, or for everyone?

---

## 3. Java, Spring Boot, and concurrency drills

**J1. N+1 on project load.** The project view endpoint:

```java
@GetMapping("/projects/{id}/tasks")
public List<Task> tasks(@PathVariable long id) {
    return taskRepo.findByProjectId(id);      // returns JPA entities, serialized by Jackson
}

@Entity class Task {
    @ManyToOne User assignee;
    @ManyToMany List<Tag> tags;
    @OneToMany(mappedBy = "task") List<CustomFieldValue> customFields;
    @OneToMany(mappedBy = "parent") List<Task> subtasks;     // UI shows only the count
}
```

A 500-task project takes 900 ms and the database shows thousands of tiny queries per request.
- Count the queries and explain where each group comes from, including the one caused by a JPA default.
- Why does this endpoint work at all outside a transaction, and what setting makes that possible?
- With a pool of 10 connections per pod and 50 such loads per second per pod, what happens next?
- How do you detect this class of problem in CI, before production?

**J2. Fixing it without making it worse.** A teammate fixes J1 with one query: `select t from Task t join fetch t.tags join fetch t.customFields where ... ` plus `Pageable`.
- What goes wrong with two collection fetches in one query?
- What goes wrong when pagination is combined with a collection fetch?
- Give the query plan you would ship: how many queries for N tasks, and of what shape?
- When is `@BatchSize` / `default_batch_fetch_size` the right tool, and when is a DTO projection?

**J3. The lost update that optimistic locking was supposed to prevent.** Alice sets the due date; at the same moment Bob changes the assignee. The code is `task = repo.findById(id); task.setDueOn(...); repo.save(task);` with no `@Version`. Bob's change survives; Alice's due date silently reverts.
- Explain exactly which SQL Hibernate sends and why different fields still collide.
- Adding `@Version` makes one of them fail instead. Why is that still the wrong user experience here?
- Give two fixes and say which fields each suits.

**J4. Bulk edit and the persistence context.** "Move 20,000 selected tasks to another section" is implemented as:

```java
@Transactional
public void bulkMove(List<Long> taskIds, long sectionId) {
    for (Long id : taskIds) {
        ProjectTask pt = membershipRepo.findByTaskId(id);
        pt.setSectionId(sectionId);
        pt.setRank(rankService.nextRankAtEnd(sectionId));    // runs a query
        changeRepo.save(Change.moved(pt));
    }
}
```

It takes four minutes, heap climbs steadily, and other users of the project see timeouts.
- Why does it get slower the further it goes? Be specific about flush behaviour.
- Why does memory grow, and why by more than the size of the entities?
- Which JDBC batching settings matter, and which id generation strategy silently disables insert batching?
- Rewrite the approach. What is the trap with bulk JPQL/SQL updates and `@Version` or already-loaded entities?

**J5. Command pattern.** Edits arrive today as `PUT /tasks/{id}` with the whole task as the body.
- Why is that shape hostile to collaboration, offline clients and idempotent retries?
- Redesign edits as commands. Show the interface and one handler.
- What does the command need to carry to support idempotency, echo suppression on the originating client, and undo?

**J6. Observer inside the JVM.** To push changes, the team publishes a Spring application event and handles it with `@TransactionalEventListener`:

```java
@TransactionalEventListener            // default phase
@Transactional
public void onTaskChanged(TaskChanged e) {
    activityRepo.save(Activity.from(e));     // never appears in the database
    websocketBroker.publish(e);              // sometimes never arrives
}
```

- Why is the activity row never persisted?
- Why are some pushes lost for good, and which earlier topic's problem is this?
- On which thread does the listener run, and what does a slow broker do to edit latency?
- [Staff] What is the role you would leave for in-process events in the final design?

---

## 4. Database, transactions, and Kafka failure scenarios

**K1. Field-level concurrency policy.** For each of these, state the conflict rule and write the SQL: set due date; toggle complete; add a tag; edit the description (long text); delete a task while someone else edits it.

**K2. Fractional-index race.** Task order is stored as a string rank; inserting between two tasks takes the midpoint of their ranks. Two users drag different tasks into the same gap at the same moment.
- What do both servers compute, and what do clients then display?
- Give three defences, and say which one is the guarantee and which are optimisations.
- Why must the client send "place after task X" rather than a rank it computed itself?
- What goes wrong if the rank column uses the database's default collation?

**K3. Rank growth and alternatives.** Users habitually add new tasks at the top of a list.
- What happens to rank length, and when does it matter?
- How do you rebalance, and what do you tell clients while you do?
- Compare with integer positions (`UPDATE ... SET position = position + 1`), gapped integers, floating-point midpoints and a linked list.

**K4. Per-project counter contention.** You chose a counter row per project incremented inside each write transaction.
- What is the maximum write rate per project, and why?
- A task that lives in projects P1 and P2 is edited while another transaction bulk-edits tasks in P2 and P1. What can happen, and what rule prevents it?
- What useful side effect does the counter lock have on the race in K2?

**K5. Out-of-order at the client.** Events are keyed by project in Kafka. List the distinct ways a client can still observe events for one project out of order, duplicated, or missing.

**K6. Client sync protocol.** Specify what the client does on receiving an event with sequence `n` when its last applied sequence is `m`, for `n <= m`, `n == m + 1` and `n > m + 1`. How does it tell its own echoed edit from someone else's? When does it give up on catching up and reload?

**K7. Bulk edits and the feed.** The 20,000-task move produces 20,000 change events.
- What does that do to viewers, gateways and the catch-up endpoint?
- How do you coalesce without breaking gap detection?
- [Staff] The change log grows by 100 GB a day. How long do you keep it, how do you bound catch-up cost, and what happens to a mobile client that comes back after six weeks?

---

## Self-grading rubric

| Level | Signal |
|---|---|
| Below bar | Says "use `JOIN FETCH`" for every N+1; whole-object `PUT` with last-write-wins; integer positions with range updates; "Kafka keeps it ordered, so clients are fine" |
| Senior | Counts the queries and fixes them with a fixed number of set-based queries; explains full-column updates and field-scoped commands; chunked bulk writes with flush/clear or set-based SQL; fractional ranks with a uniqueness guarantee; clients detect gaps and catch up by sequence |
| Staff | All of the above plus: a defended choice of where the sequence is assigned and what it costs; snapshot/stream handoff that is correct on replicas; coalesced bulk events; the giant-project escape hatch; keeps editing available when real-time is down |
