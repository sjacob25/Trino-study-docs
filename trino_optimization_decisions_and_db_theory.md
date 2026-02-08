# Trino Query Optimization & Database Theory Notes
*(How Trino makes optimization decisions for SQL parsing → planning → distributed execution)*

This document focuses on **optimization decisions** Trino makes when turning SQL into a distributed execution plan, and the **database theories** behind those decisions. It’s intended for an intermediate reader who wants to connect Trino internals to classic DB/distributed query processing concepts.

---

## 1) Where “optimization” happens in Trino

Trino is a distributed SQL engine with a **coordinator** and **workers**. The coordinator performs parsing, analysis, planning, and scheduling; workers execute tasks in parallel.  
Trino’s `EXPLAIN` shows a **distributed plan** (plan fragments/stages) and the **exchanges** (data movement) between fragments.  
References: Trino Concepts, EXPLAIN.  
- https://trino.io/docs/current/overview/concepts.html  
- https://trino.io/docs/current/sql/explain.html

---

## 2) Key database theories Trino builds on

### 2.1 Relational algebra & logical equivalences
**Theory:** SQL is translated into relational operators (scan, selection, projection, join, aggregation). Many transformations preserve semantics (e.g., pushing selections down).  
**In Trino:** rule-based rewrites + cost-based choices produce an equivalent plan with lower cost.

### 2.2 Cost-based optimization (CBO) & cardinality estimation
**Theory:** Choose among alternative plans by estimating cost using statistics: row counts, distinct values, selectivity, etc.  
**In Trino:** CBO chooses join order (join enumeration) and join distribution (broadcast vs partitioned) based on cost and statistics.  
References: Cost-based optimizations + CBO intro blog.  
- https://trino.io/docs/current/optimizer/cost-based-optimizations.html  
- https://trino.io/blog/2019/07/04/cbo-introduction.html

### 2.3 Physical operator selection (hash join, partial aggregation)
**Theory:** A logical operator can be implemented by different physical algorithms. Hash join is common in MPP engines; partial aggregation reduces shuffle size.  
**In Trino:** hash joins + partial aggregations are central; the “exchange boundary” is where distributed shuffles occur.

### 2.4 Distributed query processing (MPP model)
**Theory:** A query is decomposed into fragments executed in parallel; data is partitioned (splits) and redistributed (exchange).  
**In Trino:** `EXPLAIN` shows fragments/stages and their distribution (SINGLE, HASH, etc.).  
Reference: EXPLAIN docs.  
- https://trino.io/docs/current/sql/explain.html

### 2.5 Late materialization & columnar batch processing (Pages)
**Theory:** Process data in batches/columnar form to reduce per-row overhead; pipeline operators for low latency.  
**In Trino:** workers process data in **pages** through operator pipelines; avoids materializing intermediates to disk in normal mode (interactive speed).

### 2.6 Runtime adaptivity (dynamic filters)
**Theory:** Some optimizations require runtime information (e.g., join build-side keys) to create “semi-join” style filters that reduce scan volume.  
**In Trino:** **dynamic filtering** creates runtime predicates from the join build side and pushes them into scans.  
References: dynamic filtering docs + blog.  
- https://trino.io/docs/current/admin/dynamic-filtering.html  
- https://trino.io/blog/2019/06/30/dynamic-filtering.html

---

## 3) Optimization decisions across the SQL lifecycle

Below is a practical, “begin-to-end” view of where Trino makes key decisions.

### 3.1 Parse-time
**What happens:** SQL is parsed into an AST (syntax tree).  
**Optimization relevance:** not “cost” optimization, but:
- robust grammar and parsing strategy
- standardized normalization for later planning

*(Deep parsing internals are in code, but this doc focuses on optimization decisions after parsing.)*

### 3.2 Analysis-time (semantic binding)
**What happens:** The coordinator resolves catalogs/schemas/tables/columns, types, functions, and connector metadata.  
**Optimization relevance:** enables:
- predicate/projection pushdown opportunities (connector capability discovery)
- statistics availability for CBO

### 3.3 Logical rewrite and rule-based optimizations
**Common decisions:**
- **Predicate pushdown (Selection pushdown):** apply filters as early as possible (ideally at scan / in connector).
- **Projection pruning:** read only columns needed downstream.
- **Constant folding:** compute constant expressions once.
- **Join re-association / filter re-ordering:** rewrite expression trees to enable better pushdown and estimates.

**Theory link:** relational algebra equivalences.

**What to look for:**
```sql
EXPLAIN
SELECT ...
```
This shows the logical/distributed plan where filters and projections land.

### 3.4 Cost-based join enumeration (join order)
**Decision:** If multiple joins exist, which join should happen first?  
**Why it matters:** join order can change intermediate cardinalities dramatically.

**Trino technique:** CBO enumerates join orders and picks the best (when stats are available).  
Reference: CBO intro blog, cost-based optimizations.  
- https://trino.io/blog/2019/07/04/cbo-introduction.html  
- https://trino.io/docs/current/optimizer/cost-based-optimizations.html

**Theory link:** Selinger-style optimization; DP-based join enumeration (classic CBO concept).

### 3.5 Join distribution: broadcast vs partitioned (hash distributed)
**Decision:** How should data be moved for a join?

- **Broadcast join:** replicate the smaller build-side to every worker (fast when build side is small, but memory-heavy per worker).
- **Partitioned (hash distributed) join:** shuffle both sides on join key across the cluster (scales better for large tables, but adds network shuffle).

Trino can choose automatically in cost-based mode; this is a cornerstone of Trino’s MPP behavior.  
References: cost-based optimizations + general properties describing `AUTOMATIC` join selection.  
- https://trino.io/docs/current/optimizer/cost-based-optimizations.html  
- https://trino.io/docs/current/admin/properties-general.html

**Key theory:** distributed join algorithms and network cost trade-offs.

### 3.6 Partial + final aggregation (two-phase aggregation)
**Decision:** for `GROUP BY`, Trino often does:
1) **partial aggregation** on each worker close to the scan (reducing rows early)
2) **shuffle by group key**
3) **final aggregation** after exchange

**Theory link:** combiners / two-phase aggregation in MPP systems.

**What to look for:** In `EXPLAIN (TYPE DISTRIBUTED)` you often see `PartialAggregation` in one fragment and `FinalAggregation` in another.

### 3.7 Dynamic filtering (runtime semi-join reduction)
**Decision:** Can the join’s build side produce a filter that reduces the probe-side scan?

**Technique:** Trino collects candidate join-key values from the build side (often a dimension table) and creates runtime filters that push into scan operators.  
Reference: dynamic filtering docs.  
- https://trino.io/docs/current/admin/dynamic-filtering.html

**Theory link:** semi-join reduction; runtime adaptive optimization.

### 3.8 Dynamic partition pruning (Hive-style partition elimination at runtime)
**Decision:** Can Trino avoid scanning entire partitions based on runtime filters?

Trino can prune partitions for partitioned Hive tables when dynamic filters are available.  
Reference: dynamic partition pruning blog + episode notes.  
- https://trino.io/blog/2020/06/14/dynamic-partition-pruning.html  
- https://trino.io/episodes/11.html

**Theory link:** partition pruning + runtime adaptive pruning.

### 3.9 Stage graph + exchanges (where the network cost happens)
**Decision:** Where to place exchange boundaries (hash partitioning, gathering results)?

`EXPLAIN` describes fragments and their distribution, and fragment separation represents data exchange between nodes.  
Reference: EXPLAIN docs.  
- https://trino.io/docs/current/sql/explain.html

**Theory link:** distributed plan fragmentation; “communication-avoiding” design.

---

## 4) Execution-time optimization choices and knobs

### 4.1 Split scheduling and data locality
**Decision:** which worker runs which split?

Trino’s node scheduler can try to schedule splits where data is located while keeping distribution balanced.  
Reference: node scheduler properties.  
- https://trino.io/docs/current/admin/properties-node-scheduler.html

**Theory link:** locality-aware scheduling; load balancing.

### 4.2 Execution policy (phased vs all-at-once)
**Decision:** how to schedule stages over time.

Trino has `query.execution-policy` to influence stage scheduling strategy.  
Reference: query management properties.  
- https://trino.io/docs/current/admin/properties-query-management.html

**Theory link:** pipelining vs barrier execution; throughput vs latency trade-off.

### 4.3 Fault tolerance vs performance (retry policies)
**Decision:** fail fast vs retry.

Trino can retry at the query level or the task level. Task retries require an exchange manager to spill intermediates.  
References: fault-tolerant execution docs + resiliency guide.  
- https://trino.io/docs/current/admin/fault-tolerant-execution.html  
- https://trino.io/docs/current/installation/query-resiliency.html

**Theory link:** checkpointing, replay, and exactly-once-ish outcomes via idempotency.

---

## 5) “Traditional query tools” vs Trino: what differs in optimization

### 5.1 Classic single-node RDBMS
- Most optimization focuses on **index selection**, **join order**, and **buffer pool** behavior on one node.
- Distribution decisions (broadcast vs shuffle) do not exist.

**Trino difference:** it must optimize *compute + network* across a cluster.

### 5.2 Hive-on-MapReduce (older Hadoop SQL)
- Heavy materialization between stages gives strong fault tolerance but high latency.
- Optimization is limited by batch boundaries.

**Trino difference:** pipelined operator execution + explicit exchanges aims for interactive latency; optional fault tolerant execution adds durability when needed.

### 5.3 Spark SQL
- Optimizes a DAG for batch and iterative workloads; resilient via lineage recomputation.
- Often higher per-job overhead for short interactive queries.

**Trino difference:** purpose-built interactive federated SQL engine with persistent workers and MPP-style distributed joins/aggregations.

---

## 6) Practical “study path” using Trino itself

### 6.1 Learn to read distributed plans
```sql
EXPLAIN (TYPE DISTRIBUTED)
SELECT ...
```
Look for:
- fragments (stages)
- `HASH` distribution for partitioned operations
- exchange boundaries for shuffles
Reference: EXPLAIN docs.  
- https://trino.io/docs/current/sql/explain.html

### 6.2 Verify optimizer choices
- Join distribution choice (broadcast vs partitioned)
- Dynamic filters present and pushed into scans
- Partial/final aggregation boundaries

### 6.3 Understand when Trino can’t cost-optimize well
CBO depends on stats. If stats are missing, Trino may default to safer heuristics (e.g., hash distributed joins).  
Reference: join distribution `AUTOMATIC` behavior depends on ability to compute cost.  
- https://trino.io/docs/current/admin/properties-general.html

---

## 7) Quick reference: the “big” optimization features to remember
1) **CBO join distribution** (broadcast vs partitioned)  
2) **CBO join order (enumeration)**  
3) **Predicate/projection pushdown** via connectors  
4) **Partial + final aggregation** (two-phase)  
5) **Dynamic filtering** (runtime predicate pushdown)  
6) **Dynamic partition pruning** (runtime partition elimination)  
7) **Stage/exchange design** (explicit network movement)  
8) **Split scheduling** (locality + balance)  
9) **Fault-tolerant execution** (retry policies + exchange manager)

---

## Appendix: Source links
- Concepts: https://trino.io/docs/current/overview/concepts.html  
- EXPLAIN: https://trino.io/docs/current/sql/explain.html  
- Cost-based optimizations: https://trino.io/docs/current/optimizer/cost-based-optimizations.html  
- Join distribution config: https://trino.io/docs/current/admin/properties-general.html  
- Dynamic filtering: https://trino.io/docs/current/admin/dynamic-filtering.html  
- Dynamic filtering blog: https://trino.io/blog/2019/06/30/dynamic-filtering.html  
- Dynamic partition pruning blog: https://trino.io/blog/2020/06/14/dynamic-partition-pruning.html  
- Episode 11 notes: https://trino.io/episodes/11.html  
- Node scheduler props: https://trino.io/docs/current/admin/properties-node-scheduler.html  
- Query management props: https://trino.io/docs/current/admin/properties-query-management.html  
- Fault tolerant execution: https://trino.io/docs/current/admin/fault-tolerant-execution.html  
- Query resiliency guide: https://trino.io/docs/current/installation/query-resiliency.html  
- CBO intro blog: https://trino.io/blog/2019/07/04/cbo-introduction.html  

