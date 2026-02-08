# Trino SQL Query Lifecycle Deep Dive
*(Coordinator → Parser → Analyzer → Planner/Optimizer → Distributed execution → Result streaming)*

This note is written to help you learn **Trino internals** and **distributed systems concepts** by walking a SQL query from **“client submits SQL”** all the way to **tasks executing on workers** and **results streaming back**. It also highlights what Trino does differently from “traditional” SQL engines (single-node DBs, Hive/MapReduce, Spark SQL).

---

## 0) The mental model: Trino is a distributed **SQL compiler + runtime**
Think of Trino as:

1) **SQL compiler**: parse SQL → validate/resolve → build logical plan → optimize → produce a distributed physical plan  
2) **Distributed runtime**: schedule plan fragments across workers; stream pages through operators; exchange/shuffle when required; merge results and stream back.

Trino’s high-level concepts (coordinator/worker, stages/tasks/splits) are described in the official docs. citeturn0search0

---

## 1) Query enters the system (client → coordinator)

### 1.1 Client protocol
Clients (CLI, JDBC/ODBC, BI tools) connect to the **coordinator** (HTTP). The coordinator is the single entry point for query submission and result retrieval. citeturn0search0

### 1.2 Coordinator responsibilities
At a high level the coordinator:
- accepts SQL
- parses it
- analyzes it (names, types, functions, permissions)
- plans/optimizes it
- breaks it into distributed stages
- schedules tasks on workers
- streams results back to the client

This “brain + executors” architecture is core to Trino. citeturn0search0

---

## 2) SQL parsing: from text to AST

### 2.1 Trino uses ANTLR-based parsing
Trino’s SQL language is defined via grammar rules (ANTLR), producing a parse tree and then an AST. ANTLR is a widely used parser generator. citeturn0search19turn0search4

### 2.2 Where it lives in code
The entry point for parsing is `io.trino.sql.parser.SqlParser`. citeturn0search1

**What comes out of parsing**
- A syntax tree / AST representing the statement (`SELECT`, `INSERT`, `CREATE TABLE`, etc.)
- A statement object used by later phases

**Typical failures here**
- syntax errors
- invalid tokens
- unsupported SQL constructs

**Why this matters as a DS lesson**
Parsing is centralized at the coordinator: it’s cheap and globally consistent. The distributed part starts later.

---

## 3) Analysis: binding names, types, security, and semantics

Parsing only tells you “the query is syntactically correct.” Analysis answers:
- Which catalog/schema/table is referenced?
- Which columns exist? What are their types?
- Which functions/operators are used and are they valid?
- Are you allowed to access them?

Trino’s coordinator builds an internal representation often referred to in Trino docs/community as the *analysis* phase before planning. (This is also reflected in many Trino architecture explanations.) citeturn0search11turn0search18

### 3.1 Connector interaction begins here
During analysis/planning, Trino uses connectors to:
- resolve table handles and column handles
- fetch metadata (schemas, partitions)
- derive predicate/aggregation pushdown opportunities

**Distributed systems principle:**  
This is *location transparency* + *late binding*: SQL references are bound to real storage objects via connectors, but the query engine stays agnostic.

---

## 4) Logical planning and optimization: relational algebra with cost-based decisions

### 4.1 Logical plan
Trino converts the analyzed AST to a logical plan (relational operators: scan, filter, project, join, aggregate).

### 4.2 Optimizer transforms
Typical optimizer actions include:
- predicate pushdown
- projection pruning
- join reordering (cost-based)
- partial aggregations (local aggregation before shuffle)
- dynamic filtering (reduce join-side scan using runtime filters)
- distribution decisions: broadcast vs partitioned join

You can observe *what Trino decided* via `EXPLAIN` and `EXPLAIN (TYPE DISTRIBUTED)`:
- `EXPLAIN (TYPE DISTRIBUTED)` explicitly shows stage boundaries and exchanges between workers. citeturn0search15
- `EXPLAIN ANALYZE` executes the query and shows the distributed plan with runtime stats/costs. citeturn0search16

#### Hands-on snippet
```sql
-- logical plan
EXPLAIN
SELECT regionkey, count(*)
FROM tpch.tiny.nation
GROUP BY 1;

-- distributed plan: shows exchanges / stage graph
EXPLAIN (TYPE DISTRIBUTED)
SELECT regionkey, count(*)
FROM tpch.tiny.nation
GROUP BY 1;

-- run it and see runtime stats per operator
EXPLAIN ANALYZE
SELECT regionkey, count(*)
FROM tpch.tiny.nation
GROUP BY 1;
```

### 4.3 Execution policy (stage scheduling strategy)
Trino can schedule stages in different ways (e.g., `phased` vs `all-at-once`) via `query.execution-policy`. citeturn0search14

**DS principle:**  
This is a scheduler policy trade-off: maximize utilization and wall time vs reduce inter-stage blocking.

---

## 5) Distributed planning: stages, tasks, splits, and exchanges

Trino’s compiler ultimately produces a *distributed physical plan*:

### 5.1 Stage
A **stage** is a fragment of the plan that can be executed with a certain distribution boundary (often separated by an **exchange**). Stages run across the cluster. Distributed `EXPLAIN` displays these boundaries. citeturn0search15

### 5.2 Task
A stage is executed by multiple **tasks** across workers. Tasks are the unit of work scheduled to a worker.

### 5.3 Split (the unit of input partitioning)
A **split** is the smallest schedulable unit of data access for a connector (e.g., a file block/stripe, partition chunk, or table range). Splits enable massive parallelism and are central to Trino’s MPP behavior. citeturn0search9turn0search11

### 5.4 Exchange (shuffle / data movement)
When Trino needs to redistribute data (join/group-by), it uses **exchanges** to send columnar pages between stages/workers. citeturn0search9turn0search15

**DS principle:**  
Exchanges are the explicit *communication edges* in the plan graph. You can “see the network” in `EXPLAIN (TYPE DISTRIBUTED)`.

---

## 6) Execution inside a worker: operators, pipelines, and pages

Once tasks are on workers, Trino runs **pipelines** of **operators** on **pages** (columnar batches).

### 6.1 Pages are columnar batches
Workers process and produce data as **pages** (columnar format). Operators transform pages (filter, project, join, aggregate). citeturn0search9turn0search5

### 6.2 Operators and pipelining
Instead of materializing every intermediate step to disk, Trino pipelines operators in-memory for low latency (classic Presto/Trino design). This is a key difference vs traditional Hadoop batch engines. citeturn0search22

**DS principles Trino uses here**
- *streaming / pipelined execution* for latency
- *bounded memory* + backpressure (operators can block when downstream is slow)
- *vectorized-ish processing* via columnar pages to reduce per-row overhead

---

## 7) Output: result materialization and streaming to the client
Trino streams results to clients in chunks:
- coordinator fetches output pages from final stage
- client polls for next results (common in Trino’s HTTP protocol)
- results stream until completion or cancellation

This is why Trino can feel “interactive”: you often see rows quickly even if the query is still running.

---

## 8) Failures & resiliency during execution

### 8.1 Classic mode: fail-fast
Historically, a worker failure generally fails the query. This kept the engine fast and simple (no heavy checkpointing).

### 8.2 Fault-tolerant execution: granular retries
Trino now supports fault-tolerant execution via `retry-policy`:
- `QUERY`: retry whole query on worker failure (good for many small queries)
- `TASK`: retry individual tasks (requires an **exchange manager** for durable spooling) citeturn0search2

Trino also provides guidance on making clusters more resilient and using an external exchange (e.g., S3). citeturn0search32

#### Config snippet (conceptual)
```properties
# config.properties (coordinator and workers)
retry-policy=TASK

# plus exchange manager configuration (e.g., S3-based exchange)
# see resiliency docs for full setup
```

**DS principle:**  
This is a classic *checkpointing vs performance* trade-off. Trino can run “fast/interactive” or “fault-tolerant/batch” depending on cluster config and workload separation. citeturn0search2turn0search21

---

## 9) How Trino differs from “traditional” query tools

### 9.1 Traditional single-node RDBMS
- **Parsing/optimization/execution** happen on one machine
- parallelism is limited to that node (intra-node parallelism)
- storage and compute are tightly coupled (usually)

**Trino difference:**  
- distributed execution is first-class (tasks across many workers)
- separation of compute (Trino) and storage (connectors)
- explicit network exchanges in the execution plan

### 9.2 Hive (classic MapReduce-era)
- query translated to batch jobs
- heavy materialization to disk between stages
- strong fault tolerance from batch checkpoints, but high latency

**Trino difference:**  
- pipelined in-memory execution for low latency (interactive)
- stages/tasks/splits designed for streaming and MPP
- now optionally supports fault-tolerant mode, but it’s a configuration choice citeturn0search21turn0search2

### 9.3 Spark SQL
- great for ETL and iterative workloads
- DAG scheduler + fault tolerance via recomputation/lineage
- often higher startup overhead for short interactive queries

**Trino difference:**  
- purpose-built for SQL federation + interactive analytics
- persistent worker pool optimized for concurrency
- connector model designed for “SQL on everything” (not just files)

---

## 10) A practical end-to-end example (what to look at in the UI)

When you run:
```sql
SELECT o.orderstatus, count(*)
FROM hive.sales.orders o
JOIN hive.sales.lineitems l
  ON o.orderkey = l.orderkey
WHERE o.orderdate >= date '2025-01-01'
GROUP BY 1;
```

Look for:

1) **Plan shape**: scan → filter → join → aggregate  
2) **Join distribution**: broadcast vs partitioned (watch the exchange)  
3) **Dynamic filtering**: runtime filters pushing down into scan (if applicable)  
4) **Stage graph**: via `EXPLAIN (TYPE DISTRIBUTED)` to see exchanges citeturn0search15  
5) **Runtime hotspots**: via `EXPLAIN ANALYZE` operator stats citeturn0search16  

---

## 11) What to study next (to connect Trino ↔ distributed systems)
- Scheduling policies and fairness (`query.execution-policy`) citeturn0search14  
- Fault tolerant execution architecture (Project Tardigrade + exchange manager) citeturn0search21turn0search2  
- Connector pushdown & split generation (how partitioning becomes parallel work) citeturn0search0turn0search9  
- Reading and interpreting `EXPLAIN (TYPE DISTRIBUTED)` (stage boundaries, exchanges) citeturn0search15  

---

## Appendix A: Quick glossary
- **Coordinator**: parses, analyzes, plans, schedules, merges results citeturn0search0  
- **Worker**: executes tasks, reads splits, runs operators citeturn0search0turn0search11  
- **Split**: unit of input partitioning citeturn0search9turn0search11  
- **Stage**: plan fragment separated by exchange boundaries citeturn0search15  
- **Task**: unit of work for a stage on a worker  
- **Exchange**: data shuffle/transfer between stages/workers citeturn0search9turn0search15  
- **Page**: columnar batch processed by operators citeturn0search9turn0search5  

---
