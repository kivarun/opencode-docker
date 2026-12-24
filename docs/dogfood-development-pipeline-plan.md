# Dogfood development pipeline plan

Status: **planned**

Last updated: 2026-11-20

Evidence baseline: `6b2ed6263efc8ec990dd6218c02b1434e702bf91`

## Purpose

Build a development pipeline that can safely work on `opencode-docker`, including
the orchestrator and pipeline definitions themselves. The pipeline must use
different execution profiles for planning, implementation and review, carry the
accepted run plan into the worker data plane, support real revision iterations,
and finish with the existing explicit Project Apply operation.

The current browser UI remains a diagnostic/operator surface until this pipeline
has completed a realistic dogfood UAT. UI design follows observed operator work;
it does not lead the backend work.

## Evidence from the proof-only audit

The proof-only audit at the evidence baseline established the following facts:

| Capability | As found |
| --- | --- |
| Different profile per agent state | Available |
| Different LLM server and model per profile | Available |
| Durable model/profile configuration identity | Missing; only the profile name is durable |
| Accepted task revision reaches the stage worker | Missing |
| Stage/plan/task/iteration context reaches the worker | Missing |
| Durable reviewer decision | Available |
| Operator-driven `continue-stage` / `revise-task` loop | Available |
| Automatic task-revision loop | Missing |
| Hard read-only reviewer workspace | Missing |
| General multi-task/multi-stage scheduler | Not ready |
| Pipeline definition frozen for an active run | Available |
| Profile definition frozen for an active run | Missing |
| Current browser UI can drive existing manual boundaries | Available, but diagnostic |

The decisive data-plane failure is that accepted plan and task revisions are
durable but worker-invisible. In the audit reproduction both stage activations
read the original protected pipeline input even after `revise-task`; the
`REVISION-ONE` and `REVISION-TWO` bodies existed only in run-plan manifests.

## Target topology

```mermaid
flowchart TD
    P["Planner profile"] --> I["Implementer profile"]
    I --> R["Read-only reviewer profile"]
    R -->|accepted| T["Terminal success"]
    R -->|changes requested| V["Durable task revision"]
    V --> I
```

The first useful pipeline deliberately supports one active task in one stage.
General task scheduling and arbitrary stage DAG execution are later work.

## Architectural decisions

1. **Profiles are semantic pipeline references.** Pipeline states refer to
   `architect`, `code` and `review` profiles. Deployment configuration binds
   those profiles to worker images, OpenCode configuration, providers, models,
   servers and credentials. Pipeline documents do not contain server URLs,
   credential paths or secrets.

2. **The active run remains frozen.** Pipeline identity continues to be bound by
   the execution snapshot digest. Applying a change to pipeline source must not
   alter the active run.

3. **The development pipeline is separate.** Keep `pipelines/default-v2/` as a
   minimal smoke/reference bundle. Add a separate development bundle only after
   the required runtime contracts exist.

4. **Project Apply remains explicit.** A terminal run never updates the registered
   project automatically. Review and Apply remain separate operator decisions.

5. **Hard filesystem authority is required for review.** Prompt instructions or
   OpenCode permissions do not constitute a read-only boundary.

6. **No implicit task selection.** The first stage-task data source is valid only
   when the selected stage has exactly one task. Zero or multiple tasks fail
   closed before a worker Session. This increment must not grow into a scheduler.

7. **UI work is deferred.** Record UI defects and workflow friction during UAT,
   but do not redesign the UI before the development pipeline has been exercised.

## Ordered increments

| Order | Increment | Status |
| ---: | --- | --- |
| 1 | Durable stage activation context | Complete (b63c4cf; CI 42043441341) |
| 2 | Durable profile/model epoch | Complete (8e304bf; CI 42242433550 — build evidence, not test evidence) |
| 3 | Hard read-only reviewer | Complete (9863be3 + a37fe9f + 1fb634c; CI 42621186802; live UAT 2026-11-09) |
| 4 | Separate development pipeline bundle | Complete (3c7caa1; CI 42831456815 — build evidence; bundle contract proven by the permanent suite, no live UAT required) |
| 5 | Real dogfood UAT with revision and Apply | Incomplete with attempts |
| 6 | UI model and implementation based on UAT evidence | Complete — IA accepted; prerequisites P-3 (afe57ca; CI 43466470183), P-1 (abf95e5; CI 43903686912) and P-2 (9b08980 + corrective 00422ee; CI 44103077865 / 44113220025) landed and Complete; UI slices S1–S3 Complete (see their records below) and S4 Complete (7f79b43 → 451e63b → 47adeb50; CI 45370189214 / 45376514804 / 45397965027); the S5 prerequisite S5-P0 is landed and Complete (d0a9e4c + b0d1abe; CI 45603562120 / 45638353441 — see its record below); UI slice S5 is Complete (f4f4918 → f619248 → 702a17c → acd6008 → 73c2a21 → de7f8ae → 0e8d2f2; CI 45665448794 / 50106504416 / 50275082142 / 50297512292 / 50309559536 / 50763108051 / 50786671010 — see its record below); UI slice S6 — the read-only plan-and-tasks slice — is landed and Complete (9760b14 → 03bf57b → f107e02; CI 45874583269 / 45970265843 / 45986117926 — see its record below); UI slice S7 — the read-only review slice — is landed and Complete (67a2567 → 11521ab; CI 47835439096 / 48034861386 — see its record below); UI slice S8 — the Apply capability card — is landed and Complete (54db267 → d5c2c63 → 1c8cd6d; CI 48091223238 / 48300239082 / 48324047710 — see its record below); S1–S8 are Complete; the overall Browser UAT is ACCEPTED WITH DOCUMENTED LIMITATIONS (see the Browser UAT acceptance record and Increment 6 completion record below; accepted matrix r2.8); Increment 5 remains Incomplete with attempts; Finding A and open decisions 1–2 remain unresolved and separately governed |

Drift-control record (2026-11-12): the plan contains no formal Complete-gate
for an increment's successor. Per explicit operator decision, Increment 6 is
permitted to proceed while Increment 5 is incomplete-with-attempts, provided
the Increment 5 final state and the carried findings below are recorded in
this file before dependent implementation begins (this commit is that
record).

Do not combine adjacent increments merely because they touch the same runner or
state schema. Each increment needs its own red-before evidence, contract,
permanent tests and delivery report.

## Increment 1: durable stage activation context

### Goal

Make the current accepted task revision and content-free orchestration identity
part of the exact worker-visible stage activation.

### Pipeline contract

Add one explicit data-port source form, provisionally:

```yaml
inputs:
  - id: task
    source:
      stage_task: {}
```

The final spelling may change during implementation if an existing source
vocabulary has a better fit, but the following semantics are fixed:

> Implementation note (2026-11-05): the provisional spelling
> `stage_task: {}` was kept; it is now a compiled source form of schema v2
> (`PipelinePortSourceStageTask`), valid only on an agent state whose compiled
> execution role is `stage`, with derived type `file`. The binding is durable:
> run-state schema v11 carries an optional `stage_task` field on agent
> executions (`task_id`, `task_revision`, `task_manifest_sha256`,
> `body_sha256`), recorded by `agent_data_prepared`. The schema bump was chosen
> because the worker-visible bytes digest had no durable anchor before this
> increment — the existing activation input binding proved only accepted
> outputs, not the stage-task input — so the durable-state rule below resolved
> to "schema bump required". The resolver is the single owner in
> `orchestrator/src/pipeline_v2_stage_task.ts`; failures carry the typed
> `stage_task_invalid` reason. Delivered in b63c4cf (CI run 42043441341);
> see the acceptance criteria below for the evidence mapping.

- valid only on an agent state whose trusted execution role is `stage`;
- the task is resolved only from the trusted accepted plan and current durable
  generation/stage context;
- no HTTP, UI, CLI or worker caller supplies a task ID, revision or path;
- the selected stage must contain exactly one task;
- zero tasks or multiple tasks produce a typed failure before Session creation;
- the worker-visible file is the exact UTF-8 byte encoding of the task revision's
  `body`, not the JSON task manifest;
- the input is published through the existing activation-data substrate and
  mounted read-only;
- the binding identifies at least task ID, task revision, task-manifest digest and
  digest of the exact worker-visible bytes;
- task body content does not enter `state.json`, public projections or
  diagnostics.

The execution document gains deterministic content-free orchestration metadata
sufficient to identify the activation:

- plan revision and plan digest;
- stage ID, position and template;
- task ID, revision and manifest digest;
- generation index;
- iteration index.

Previous results, reviewer feedback, profile identity, budget policy, reviewer
filesystem authority, Apply and UI are outside this increment.

### Durable-state rule

Reuse the existing immutable activation input binding if it can prove the exact
task revision and worker-visible bytes after restart. Add a versioned state field
and schema bump only if the existing durable substrate is insufficient. Do not
add duplicate digest or parser ownership merely to create a new schema version.

### Red-before

The permanent red-before must reproduce the observed production behavior:

1. task revision 1 contains `REVISION-ONE`;
2. the first stage activation receives the original pipeline input instead;
3. `revise-task` creates task revision 2 containing `REVISION-TWO`;
4. the next stage activation still receives the original pipeline input;
5. neither execution document contains stage/task/revision/iteration identity.

> Reproduced (2026-11-05) on baseline `68f902b` with a temporary harness that
> drove the real runner over a fake Docker Helper transport; both parts (the
> stale pipeline input on both stage activations, and the compile rejection of
> the new source form) were captured red before the implementation. The
> harness was removed after the permanent suites went green.

### Acceptance criteria

- before revision, the stage worker sees the exact bytes of
  `REVISION-ONE`;
- after `revise-task`, the next stage worker sees the exact bytes of
  `REVISION-TWO`;
- the selected task identity is recoverable and reverified after process restart;
- missing, substituted, non-canonical or digest-divergent task manifests fail
  before Session creation;
- missing or modified activation input artifacts fail closed;
- zero-task and multi-task stages fail before Session creation;
- a non-stage state cannot declare the source form;
- no caller-controlled filesystem path reaches the resolver;
- task bodies remain absent from durable state, public HTTP/UI documents,
  content-free errors and argv;
- existing pipeline-input and state-output source forms retain their behavior;
- no new event kind, UI surface, Apply behavior or profile-binding behavior is
  introduced.

Evidence (b63c4cf): the acceptance criteria are covered by the two permanent
suites — `orchestrator/tests/pipeline_v2_stage_task.test.ts` (compile and
resolver contract, binding mismatches, content-free diagnostics, WeakMap
isolation) and `orchestrator/tests/pipeline_v2_stage_task_runtime.test.ts`
(the real production runner and `revisePipelineV2Task` over a fake Docker
Helper transport: both stage activations receive the exact revision bytes,
the orchestration context appears in both execution documents without the
body, the durable binding is written exactly once per stage execution and
survives the restart boundary, multi-task and worker-tampered-input
refusals fail before any output acceptance, and the pre-Session
verification seam refuses deleted/modified/substituted artifacts). Local
`bun test` reports the apply/project-lock family as not run/not passed in
this environment (the libc-FFI metadata probe fails identically on the
clean baseline commit); CI build 42043441341 is the delivery evidence.

## Increment 2: durable profile/model epoch

Eliminate silent profile drift between separate mutating invocations.

The durable contract must bind a non-secret execution-profile epoch sufficient
to detect changes to the worker image and effective OpenCode/provider/model
configuration. Secrets and credential values remain outside durable state and
public documents.

Before implementation, choose and document whether the epoch is run-wide or
activation-specific. Either choice must make a post-restart execution's effective
profile identity provable and must reject silent substitution with a typed
failure. Explicit profile rebinding is not part of this increment unless
separately designed.

### Implementation note (2026-11-06): Complete as the durable run-wide profile epoch

The run-wide choice is implemented and documented (`AGENTS.md`, the durable
run-wide profile epoch bullet; `docs/orchestration-workflow.md`). One
`loadProfile` call per unique agent-state profile produces a deep-frozen
`ResolvedProfile` whose content-free identity projection builds the epoch
manifest (`pipeline-v2-profile-config\0`, `pipeline-v2-profile-env-value\0`
and `pipeline-v2-profile-epoch\0` digest domains; secrets never produce a
value digest, presence or length). The manifest is published once at
`<runRoot>/profile-epoch.json` and bound atomically into durable state
(schema v12, mandatory `profile_epoch {digest, profile_count}`). Every
mutating existing-run flow recomputes the epoch from the same loaded snapshot
the runtime factory receives and refuses drift with the typed
`profile_epoch_mismatch` before Launcher auth, Sessions, helper calls,
workers or any durable write. Secret rotation never changes the epoch;
profile rebinding and migrations stay out of scope. The plan was marked
complete only after the production commit `8e304bf` and its CI run
(`images`, success — build evidence, not test evidence).

## Increment 3: hard read-only reviewer

Add an OS-enforced read-only project workspace for reviewer activations while
leaving implementer activations read-write.

Required properties:

- the reviewer cannot modify the workspace through edit tools, shell,
  subprocesses, direct writes, rename/unlink or symlink tricks;
- Tool Session authority must not reintroduce write access;
- the policy is selected only by trusted compiled pipeline metadata;
- callers cannot request broader authority;
- direct write attempts are covered by runtime tests;
- prompt and OpenCode permission settings remain defense-in-depth only.

Do not combine this with reviewer decision semantics; durable agent outputs and
decision states already exist.

### Implementation note (2026-11-09): Complete as the compiled workspace access policy, live-UAT proven

Implemented and documented (`AGENTS.md`, the compiled orchestration metadata and
docker-helper runtime adapter bullets; `docs/orchestration-workflow.md`). A stage
role may declare `workspace_access: read_only` (closed vocabulary,
`pipeline_v2.ts`-owned; absence stays absence and compiles byte-identically);
`compiledWorkspaceAccessFor` is the single effective-policy owner with the single
`read_write` default site and is fail-closed on unknown/non-agent states. The
activation layout, execution document, Session filesystem policies and the worker
`POST /run` mount all report the compiled access; there is no read-only to
read-write fallback. Shipped as `9863be3`, corrected by `a37fe9f` (truthful
logical activation layout) and `1fb634c` (fail-closed resolver for
orchestration-less pipelines); CI run `42621186802` published the
`sha256:bddae3c6…ed75ce` orchestrator image.

Final live UAT (2026-11-09, report
`increment-3-final-uat-report.md` in the exchange outbox): the digest-pinned
orchestrator image ran the bundled-default-shaped UAT pipeline (stage role
declared read-only) through one `orchestrator run` to terminal success against
the real docker-helper 2.3.1 daemon with a real rotated Launcher credential and
real LLM workers (`local/glm53-flash`). Proven live: the Execution Session's
issued snapshot was run-root read-only with the activation outputs read-write
and the project read-only (subsumed by the run-root entry under the daemon's
documented normalization); the Tool Session carried exactly one entry — the
project — read-only, confirmed both by `session show` and by `GET /self` from
inside the worker; `/workspace` and `/pipeline/inputs` were kernel read-only
(bindfs `ro`, `docker_helper_ro_projection_t`) and `/pipeline/outputs`
read-write; a 13-probe write battery (create, overwrite, append, truncate,
read-write open, rename, unlink, mkdir, symlink, hardlink, chmod, and two
subprocess variants) was denied with `EROFS`/`EACCES` on every probe while the
project fingerprint stayed byte-identical; the reviewer's declared JSON output
was accepted through the existing digest/schema chain and published as the run
output; Tool-bearer escalation (`POST /run` with a read-write exposure of the
project) was refused `read_only_root` while the read-only control succeeded and
session management with a Session bearer stayed `unauthorized`; every
orchestrator-created Session was deleted (launcher session list empty after
cleanup) and all UAT trees, credential copies and sessions were removed.

## Increment 4: development pipeline bundle

Add a new bundle, provisionally `pipelines/development-v1/`, without expanding
`default-v2`.

Initial roles:

| State | Profile | Workspace |
| --- | --- | --- |
| Planner | `architect` | As required by the accepted planning contract |
| Implementer | `code` | Read-write |
| Reviewer | `review` | Hard read-only |

The first bundle uses one stage and one task. It must:

- consume the accepted task revision through the stage-task source;
- pass reviewer feedback through declared, digest-bound data ports;
- use the existing operator-driven `continue-stage` and `revise-task`
  controllers;
- reach terminal success only through reviewer acceptance;
- keep Project Apply explicit and post-terminal.

Automatic task rewriting, arbitrary task scheduling and multi-stage progression
remain out of scope.

### Implementation note (2026-11-10): Complete as the separate bundle `pipelines/development-v1/`

Shipped as `3c7caa1` (CI run `42831456815` published the
`sha256:14c7e86a…a42a` orchestrator image; the bundle ships through the existing
`pipelines/**` watch and wholesale `COPY` with no packaging change). The
implemented graph is `plan` (planning, `architect`) → `implement` (stage,
`code`, read-write, `stage_task` delivery) → `review` (stage, `review`,
read-only) → `review_gate` (deterministic decision, stage role) → accepted →
`done` / `changes_requested` → `relay` (stage, read-only, zero I/O) → `replan`
(planning, pointer-only proposal over the durable task ledger) → plan-ready
handoff → next iteration; reserved decision outcomes route to `failed`. The
relay correction is structural: a decision execution can never be the stage-wait
recognizer's last stage agent, so the changes-requested edge routes through a
dedicated stage-role relay agent whose `completed` transition enters the trusted
stage wait. Both planning roles declare `stage_wait {continue_stage,
revise_task}` and `plan_ready {stage_position: 1, initial_budget: 1}`: the fresh
`run` and a successful `orchestrator revise-task` each continue automatically
(plain `resume` is only the crash/restart path). The reviewer emits separate
`verdict`/`feedback` JSON ports — the evaluator validates the fact assignment
fail-closed, so a combined document is impossible — and the run output is the
required `review` JSON from `review.feedback`. The bundle declares only the
profile names `architect`/`code`/`review` and ships no profile definitions.

Contract proven by the permanent suite
`orchestrator/tests/pipeline_development_v1.test.ts` (15 tests through the
production loader and the production runner path over the deterministic
transport): loader/digest contracts (exact state graph, normalized orchestration,
exhaustive decision table, reserved-outcome routing through the engine resolver,
workspace-access matrix, digest sensitivity for the trusted policies, pinned
default-v2 byte-identity) and the full operator chain — accepted success
(revision 35), the changes-requested waiting boundary (revision 41),
`continue-stage` iteration 2 with unchanged task bytes (revision 68), one-command
`revise-task` with the revised stage-task bytes consumed by the next iteration
(revision 79), and both restart seams (a crash between the relay transition and
the wait entry; a revise-task interrupted inside the plan-ready continuation)
recovered by plain `orchestrator resume`. No live-LLM UAT is required for this
increment: the real-LLM behavior of the five prompts and the end-to-end
revise-and-Apply dogfood remain Increment 5's boundary.

## Increment 5: dogfood UAT

Run a real, moderately complex change against `opencode-docker`. The task should
touch production code, tests and documentation, but remain small enough for
manual inspection.

The UAT must traverse:

1. planning with the architect profile;
2. implementation with the code profile;
3. reviewer rejection or an intentional operator revision boundary;
4. a durable task revision;
5. a second implementation iteration that visibly consumes the revised task;
6. reviewer acceptance;
7. terminal success;
8. Project Changes and bounded content review;
9. explicit Project Apply;
10. restart and read-only recovery/inspection of the applied operation.

The scenario must guarantee a second iteration. A first-pass success is not
evidence that the revision loop works.

Capture:

- actual provider/model/profile identity per execution;
- exact task revision consumed by each iteration;
- reviewer filesystem authority;
- session cleanup;
- registered-project fingerprints before review and before Apply;
- UI actions that were unclear, missing or unnecessarily difficult.

### Final state (2026-11-12): Incomplete with attempts

Status is final. Three UAT attempts were launched under the frozen r5
protocol (`uat-inc5-1/2/3`); attempt 4 is excluded as verdict fishing — a
re-roll over unchanged frozen assets would select the convenient outcome of
the combined model implementation/review process, not corrected evidence.
The completion protocol, Project Apply, the A/B verification matrix, the
production commit/push/CI and the whole delivery tail were not executed.

Evidence split from the attempts:

- Proven (durable/verified evidence): plan-ready auto-continuation; stage
  generation/iteration; trusted stage-wait entry; the full revise-task
  revision-2 intervention chain through the CLI; fail-closed failure handling
  at every model deviation; profile/config identity (the durable profile
  epoch verified against config-root digests); the actual reviewer Tool
  session's issued snapshot showing the read-only project.
- Not proven: the live kernel-denial probe of the read-only reviewer during
  an Increment 5 review window; any browser/UI interaction; the Project
  Changes/content review/Apply/recovery live leg; the delivery tail.

## Findings carried from Increment 5

Two findings are record-only here; neither is implemented by this amendment.

**Finding A — non-deterministic task-revision boundary.** The
stage-revision gate is decided by the reviewer's `accepted` /
`changes_requested` verdict over locally-judged partial revisions; identical
frozen inputs through independent implementer/reviewer executions produced
opposite gate outcomes, and the evidence does not isolate reviewer verdict
variability from implementer-output differences. This finding is routed to a
**separate future design increment (no number)**: the preferred policy
direction is a deterministic operator-controlled boundary, but the exact
topology and action contract are **not selected** — the existing wait
contract offers only `continue_stage`/`revise_task` and provides no operator
action that terminally accepts a stage after a deterministic wait, so a
naive rerouting could deadlock; a new durable terminal operator action or a
different completion contract may be required. A **separate preflight is
required** before any design or implementation. This finding sharpens open
decision 1 without resolving it.

**Finding B — browser/UI reachability.** The control-plane HTTP service binds
inside the orchestrator container and docker-helper provides no port
publishing, so the shipped browser UI was never reachable during the UAT
(no browser/UI interaction coverage exists in the Increment 5 evidence).
Browser reachability is the **prerequisite of the Increment 6 baseline
browser exercise**, and therefore blocks the IA design and the
implementation; it does **not** block this amendment. Exactly one read-only
reachability probe of an operator-side forwarder is authorized after this
commit: GET-only surface (`GET /`, `GET /ui/app.js`, `GET /v1/projects`),
no run creation, no mutation routes, no Apply, no UAT-tree changes; a failed
probe stops for review.

## Increment 6: UI after dogfood

Design the operator UI from the dogfood workflow rather than extending the
current debug surface incrementally.

The UI model should be based on the observed primary operations:

- plan and task review;
- current stage/task/iteration identity;
- comparison between iterations;
- reviewer decision and feedback;
- explicit continue/revise actions;
- Project Changes/content review;
- explicit Apply and recovery state.

### Accepted UI architecture (2026-11-13)

The **run-centric operational workbench** from
`increment-6-ui-ia-proposal.md` is accepted as the UI architecture. The
accepted artifact is exactly 783 lines, SHA-256
`b3fa11660282ca1cbc7c90db179a3b40a9fa559e492c299a2e7420872e62a955`
(corrective-pass revision, kept as operator evidence outside the repository;
this entry is a contract summary, not a duplicate of the artifact). The
frozen baseline friction report
(`increment-6-ui-baseline-friction-report.md`) and the reachability probe
report are evidence inputs to it.

Contract essentials:

- the UI renders only fields with an established owner from the artifact's
  field-level source matrix — classes `[E]` (shipped route serves it),
  `[G]` (derivable without ambiguity through a named, permanently tested
  pure derivation) and `[P-k]` (bounded prerequisite projection);
- `[X]`-classified fields have no owner and are therefore REMOVED from the
  UI: they are never computed, guessed or substituted with heuristics, and
  they are not displayed;
- a typed absence/unavailable state is only ever rendered on the authority
  of a field WITH an established owner; `Unavailable in effective
  configuration` is derived from `[E] project_apply == false` (the
  discovery flag), and the Apply disable cause itself stays `[X]` and is
  not displayed (the run-list status filter and proactive busy chips are
  likewise removed);
- P-1 (plan/task revision artifact content), P-2 (accepted reviewer
  output content) and P-3 (durable-identity projection: stage position/
  template, settled roles, task bindings, closure reasons, historical wait
  actions/responses/grant amounts, ledger enumeration, decision records)
  remain **separate bounded prerequisite increments**, each with its own
  preflight — bound to the artifact's digest-domain owners (§4a) — and its
  own review; wire formats are not designed by the IA artifact;
- dependent UI slices S1–S8 cannot start before their named prerequisites
  are landed; S1–S3 are presentation-only over `[E]`/`[G]` fields, S4 adds
  the generic `respond` support, S5–S7's P-2 prerequisite is landed and
  Complete (P-3/P-1 landed earlier), S8 uses only shipped routes;
- generic `respond` for non-reserved declared action IDs is preserved
  (the IA routes by the shipped contract, never narrows to one pipeline;
  the reserved `continue_stage`/`revise_task` ids stay on their dedicated
  endpoints);
- security/authority topology is unchanged: operator-side forwarder
  listening only on loopback `127.0.0.1:<port>`, the container server on
  `0.0.0.0:<same-port>` (not itself the loopback boundary), browser
  Host/Origin authority `127.0.0.1:<port>`, foreign Host/Origin failing
  closed before route parsing.

The bounded prerequisites **P-3 (durable-identity projection)**, **P-1
(task/plan revision artifact content)**, **P-2 (accepted reviewer-output
content)** and **S5-P0 (the execution→generation/iteration binding and the
`execution-bindings` projection)** are landed and **Complete** (see their
records below). All UI slices **S1–S8 are Complete**: S1–S4 (records
below), S5 (the completion record below records the original `f4f4918`
landing, the accepted comparison corrective chain through `0e8d2f2` and
the targeted IA §8.3 / F4 re-verification), S6, S7 and S8 (records below).
The targeted Browser UAT re-verification of IA §8.3 / F4 is accepted
(PASS / RESOLVED) after the accepted r3.1 evidence corrections. The
overall Browser UAT acceptance is recorded separately below, and
Increment 6 is **Complete** under the existing drift-control rules;
S1–S8 remain Complete.

### Browser UAT acceptance (2026-12-24)

The overall Increment 6 Browser UAT is **ACCEPTED WITH DOCUMENTED
LIMITATIONS**. All eight IA §8 dispositions are accepted, the mandatory
F2–F5 live group is satisfied, and IA §8.8 is accepted on combined live
A/B2 evidence, explicit Continue UI fixture coverage and successful
backend I+E/H execution (20/20 pass). The accepted matrix is
`increment-6-browser-uat-consolidated-acceptance-matrix-r2.8.md`
(SHA-256 `a3172d46af4fddfb66d1a6bb59ba1d18fab03dfa19390229cfbc1d761e8e23ec`).

Evidence references: the accepted matrix records the complete IA/F
evidence map; the original backend execution report
`increment-6-browser-uat-backend-recovery-admissible-fs-r1.md`
(SHA-256 `ccd5ad9d8c6281d24aae71239bed72e051220dcd49a65bd2ee0442315a54b266`)
and its original evidence archive remain unchanged; the corrected
cleanup-scope reconciliation r2
(SHA-256 `34aa42e7dd196d401374fc085757223805f65de9d2bc0b05075878c6b9523d15`)
and derived cleanup JSON r2
(SHA-256 `3f3f677d615a49d35458ea60e272577df2029ece744dffb4dd22091f837fae1f`)
are authoritative for cleanup scope; the final close-out evidence package
r2 is `increment-6-browser-uat-final-closeout-evidence-r2.tar.gz`
(SHA-256 `ff9c828b771c615cefb371f6060a8b7fda5007284ac3a0441ea6451e7f2834c2`).
Earlier accepted reports, the disposition r2 and the r6/preflight basis
remain preserved.

Protocol exceptions and historical limitations are carried explicitly:
the original r6 §7 exact POST-trace deviation (Branch-S) is accepted as a
documented exception while the historical gate failure is preserved; the
six original NetLogs total 14 POST starts / 15 body transmissions, of
which CORE accounts for 8/9; A `3/0`, B2 `2/1`, B1 failed separate
`2/0`; confirmation evidence is
recorded-sequence only; original CORE Apply lost-response/Retry was not
exercised; Scenario A live storage-order is unproven; B2 D1/D2/D3,
CORE G-2/pre-Apply and F3 rev 74/83 historical gaps remain documented.
Cleanup scope records no direct preserved-tree mount and no recorded
preserved-tree writes, parent `/opt/docker-helper-uat` → `/uat-rw` mount
reported, preserved descendant visibility unverified and post-run
preserved-tree byte identity unverified.

Fixture-only boundaries remain: generic Respond positive coverage, browser
Continue UI coverage, forced digest-mismatch render, double-click gate,
isolated stale recovery and the F11 structural limit. **Backend recovery
convergence is not live browser `recovery_required → Continue → applied`
convergence**, and no such live browser claim is made. Outstanding product
findings remain recorded/record-only, including F13, `unexpected_kind`,
failed mutating POST reason, the task-panel pending placeholder and
**DARK-1** (dark-theme readability defect, contrast `~1.08:1` / `~1.92:1`,
`style.css:216–220,241–251`); none is a blanket implementation
prerequisite.

At the time of this acceptance record, Increment 6 remained **In
progress** pending separate disposition; it did not create a grace-period
entry rule or grace-period blocker finding, and it did not edit
production/tests or clean up fixtures. The Increment 6 completion record
follows below.

### Increment 6 Complete: UI model and implementation based on UAT evidence (2026-12-24)

Increment 6 is **Complete** under the existing drift-control rules
(2026-11-12). This marks the increment Complete after the accepted
Browser UAT and does not change the separate status of Increment 5:
Increment 5 remains **Incomplete with attempts**. Finding A and open
decisions 1–2 remain unresolved and separately governed; no grace-period
entry is started and no next-increment implementation is included.

**Delivery and verification.** Prerequisites P-3 (`afe57ca`), P-1
(`abf95e5`), P-2 (`9b08980` + `00422ee`) and S5-P0 (`d0a9e4c` + `b0d1abe`)
landed and are Complete; UI slices S1–S8 are Complete (detailed records
below): S4 `7f79b43 → 451e63b → 47adeb50` (CI 45370189214 / 45376514804 /
45397965027); S5 `f4f4918 → f619248 → 702a17c → acd6008 → 73c2a21 →
de7f8ae → 0e8d2f2` (CI 45665448794 / 50106504416 / 50275082142 /
50297512292 / 50309559536 / 50763108051 / 50786671010; accepted S5
re-verification r3/r3.1); S6 `9760b14 → 03bf57b → f107e02` (CI
45874583269 / 45970265843 / 45986117926); S7 `67a2567 → 11521ab` (CI
47835439096 / 48034861386); S8 `54db267 → d5c2c63 → 1c8cd6d` (CI
48091223238 / 48300239082 / 48324047710). The Browser UAT acceptance
record was committed at `0fda9d6f9ed416a11627764398cc8903014b7ee3` with
CI `images` run `51573206042` success at that exact SHA. This completion
record is a docs-only commit; its CI is verified at its exact pushed SHA.

**Accepted Browser UAT and evidence.** Matrix r2.8
(`increment-6-browser-uat-consolidated-acceptance-matrix-r2.8.md`, SHA-256
`a3172d46af4fddfb66d1a6bb59ba1d18fab03dfa19390229cfbc1d761e8e23ec`) records
the accepted overall verdict **ACCEPTED WITH DOCUMENTED LIMITATIONS**:
all eight IA dispositions accepted and mandatory F2–F5 live group
satisfied. Key evidence references are preserved: final close-out
evidence package r2
(`increment-6-browser-uat-final-closeout-evidence-r2.tar.gz`, SHA-256
`ff9c828b771c615cefb371f6060a8b7fda5007284ac3a0441ea6451e7f2834c2`),
cleanup reconciliation r2
(`increment-6-browser-uat-backend-recovery-cleanup-scope-reconciliation-r2.md`,
SHA-256 `34aa42e7dd196d401374fc085757223805f65de9d2bc0b05075878c6b9523d15`)
and derived cleanup JSON r2
(`increment-6-browser-uat-backend-recovery-cleanup-accounting-reconciled-r2.json`,
SHA-256 `3f3f677d615a49d35458ea60e272577df2029ece744dffb4dd22091f837fae1f`),
the original backend execution report
(`increment-6-browser-uat-backend-recovery-admissible-fs-r1.md`, SHA-256
`ccd5ad9d8c6281d24aae71239bed72e051220dcd49a65bd2ee0442315a54b266`)
and its original evidence archive, and the accepted matrix/earlier
reports (F3 r2, IA §8.6/F9 r2, disposition r2, preflight r6 and
historical UAT corrective records).

**Limitations, exceptions and findings carried forward.** The original
r6 §7 exact POST-trace deviation is explicitly accepted as a documented
exception while the historical gate failure is preserved; the six
original NetLogs total 14 POST starts / 15 body transmissions, of which
CORE accounts for 8/9; A `3/0`, B2 `2/1`, B1 failed separate `2/0`.
Accepted limitations include: recorded-sequence confirmation only;
original CORE Apply lost-response/Retry unexercised; Scenario A live
storage-order unproven; B2 D1/D2/D3; CORE G-2/pre-Apply and F3 rev
74/83 historical gaps; cleanup scope with no direct preserved-tree mount
recorded and no preserved-tree writes recorded, parent
`/opt/docker-helper-uat → /uat-rw` mount reported, preserved descendant
visibility unverified and post-run preserved-tree byte identity
unverified. Backend I+E/H execution (20/20 pass) proves backend recovery
convergence; **live browser `recovery_required → Continue → applied`
convergence was not observed and is not claimed**. Fixture-only
boundaries remain: generic Respond positive coverage, browser Continue
UI coverage, forced digest-mismatch render, double-click gate, isolated
stale recovery and F11's structural limit. Outstanding product findings
remain recorded/record-only: F13, `unexpected_kind`, failed mutating POST
reason, task-panel pending placeholder and **DARK-1** dark-theme
readability defect (`~1.08:1` / `~1.92:1`; `style.css:216–220,241–251`);
none is a blanket implementation prerequisite. S1–S8 remain Complete;
Increment 5 remains Incomplete with attempts; Finding A and open decisions
1–2 remain unresolved and separately governed.

### S6 Complete: read-only plan-and-tasks slice (2026-11-27)

The S6 slice is landed and **Complete** after a three-round review chain
whose production verdict is PASS at `f107e02aeff0c86da127f94d61ad5909a24bb079`.

Landing chain and CI (each run success on the exact SHA):

- `f4f4918` — landing base: the S5 lifecycle-history section (its own
  completion record is tracked separately).
- `9760b14` (CI 45874583269) — the S6 slice: the `Plan and tasks` read-only
  section as the second consumer of the versioned identity engine
  (`GET /v1/runs/:runId/identity`), the bounded task-body chunk stream
  (`GET /v1/runs/:runId/tasks/:taskId/revisions/:revision` — request
  default 65536 bytes, one-request wire cap 193536 bytes, retained-buffer
  cap 262144 bytes) and the paged plan projection (over the same identity
  engine's plan/task ledgers).
- `03bf57b` (CI 45970265843) — corrective 1: the retained-cap boundary is
  reachable and honest (truncation declared exactly at the 262144-byte
  boundary, load-more thereafter a closed no-op), and durable task evidence
  is fail-closed over EVERY `stage_task` binding (all-bindings agreement —
  never `.some()`).
- `f107e02` (CI 45986117926) — corrective 2: the cap boundary no longer
  flushes the decoder (a `stream:!terminal` decode; the decoder is
  destroyed without a flush at the cap; only the real wire-terminal chunk
  flushes), so a valid multi-byte UTF-8 sequence split exactly at the
  cap-boundary truncates cleanly — proven red-before at `03bf57b` with the
  permanent viewer pin.

Review rounds recorded by the reviewer: r1 REJECTED (four blockers: the
cap's boundedness, the `.some()` durable binding, evidence-set arithmetic,
the non-green focused gate); r2 REJECTED (the single remaining production
defect: UTF-8 at the cap boundary); r3 (this round) PRODUCTION PASS with
the evidence bundle rebuilt per the three docs corrections (empty tail
artifact replaced by the real end-of-run blocks, the 130-failure
classification corrected to the verified 117 + 10 + 3 split, and the base
inventory note replaced by the exact nine-name delta). The self-verifiable
evidence bundle (`increment-6-s6-evidence.tar.gz`,
`d1a8f3cc…b6ab884`, 25/25 manifest OK) plus the r4 preflight report
(`7c691cdf…`) are retained by the operator.

Verification at `f107e02`: targeted S6 suites plus the shared suites —
boundary suite 7/0, combined S6 band 110/0; `tsc --noEmit` 0 errors;
`git diff --check` clean; no `src/` change across the chain; official
isolated gate (`bun run test`): candidate B is the clean authoritative
run — 4618 pass / 130 fail; candidate A reports the identical totals and
a byte-identical 130-name fail set PLUS one runner bookkeeping line
`2 errors` in its summary block (recorded exactly as: same fail set,
two additional runner errors — the a2/a3 `waitFor timeout` diagnostics of
`control_plane_ui_project_apply.test.ts:114`, whose verbatim blocks exist
in both candidates' full logs).

Base-run correction (evidence round 5; discovered while correcting the
test-tree wording): the previously recorded "clean-base" run labelled
`f4f4918` (4510 pass / 130 fail across 163 files) was
in fact executed on the `1185cae` worktree — the S5-P0 docs commit, one
commit BEFORE the S5 lifecycle-history landing; its 163 runner files
cohere with `1185cae`'s 163-file `.test.ts` inventory. The comparison's
substance is unaffected — the candidate runs and that base run share a
byte-identical 130-name fail set — but the label was wrong. A fresh
official run at the TRUE base `f4f4918` (this round) yields 4554 pass /
131 fail / 4685 tests across 167 files; its fail-name set is exactly the
candidates' 130-name set PLUS one further name — the v1 `smoke.test.ts`
signal-timing test "7. signal during updateState(worker_running)", whose
file is untouched by the entire S6 chain and which PASSED in both
candidate runs and in the recorded `1185cae` base run (3 passes / 1
failure across the four full gate runs) — a run-to-run flake of the local
environmental gate, not an S6 regression. The 130-name fail set common to
both candidates remains the Apply environmental battery (117 + 10 + 3;
`security.selinux` xattr refusal). No further UI
changed; S7–S8 untouched and not started.

### S7 Complete: read-only review slice (2026-12-08)

The S7 slice (the `Review` tab: the third pinned identity consumer with the
accepted-output/decision projection, the streaming agent-output viewer and
the relocation of the run-outputs table into the review section) is landed
and **Complete** after a one-delivery-plus-corrective review chain whose
production verdict is GO at
`11521ab3fc7dbf35cf2a5dc58aed246991537b15` (delivery parent
`0fe6a62`; controlled A/B base
`f107e02aeff0c86da127f94d61ad5909a24bb079`, which precedes `0fe6a62`).

Landing chain and CI (each run success on the exact SHA):

- `67a256741b5719f2b2ef3712059f0f6a540d6afe` (CI 47835439096) — the S7
  slice: `createReviewState`/`applyReviewIdentityPage` (revision-pinned
  `nextAfter` continuation), `verifyAcceptedOutputIdentityStream`
  (agent-output ↔ execution joins plus `decision_active_constraint`/
  `decision_violated_relation` children per decision variant),
  `deriveReviewView` (rows only for a complete stream), the agent-output
  client/transport/merge (`requestAgentOutputJson`, the S7 single-flight
  transport over the shared stream factory, the first-chunk binding triple,
  envelope immutability, streaming UTF-8 decode, `decode_failed`, the
  262144-byte retained cap with the declared tail, `retention_cap`),
  `createReviewViewer`, the `#outputs-table` relocation and the constants
  (`S7_AGENT_OUTPUT_CHUNK_LIMIT_DEFAULT` 65536,
  `S7_BODY_RETAINED_BYTES_CAP` 262144). Four new batteries: `ui_review`
  (model), `ui_review_absence`, `ui_review_wiring` (fake-DOM) and
  `control_plane_ui_review` (real HTTP service + CLI subprocess + real
  reducer/sink/store over a 66-fixture decision/generation flow).
- `11521ab3fc7dbf35cf2a5dc58aed246991537b15` (CI 48034861386) — the
  corrective from the round-1 review verdict (four implementation
  blockers, all fixed and pinned): the full
  `page.revision === pin && page.after === requestedAfter &&
  requestedAfter === cursor` binding in `applyReviewIdentityPage` — and,
  as the same defect class, in the S5 shared stream core
  `acceptStreamPage` and the S6 ledger merge `applyPlanTasksIdentityPage`
  — each with terminal and non-terminal foreign-after pins; the retry pin
  rebuilt on a real split-multibyte vector (`"abc" + 0xc3 + 0xa9 +
  " body"`: the lead byte pending across the transport failure, one
  authoritative retry of the same offset, no U+FFFD, no loss, no
  duplication); the S7 URL builder bounding the request limit at 65536
  (65537 fail-closed `invalid_cursor`) instead of the retained cap; the
  exact three-member `{identityTransport, agentOutputTransport, onState}`
  IO contract (extra `appliedRunModelAccessor` refused); the honest
  `"stale_page"` source pin raised 9 → 12 across the three merge
  families.

Honest process records:

- The test materialization is a **retrospective red-on-base replay**, not
  a red-before run: production edits began before the four S7 test files
  were copied into a clean `f107e02` worktree. The red-first workflow is
  not proven for this increment (disclosed in the delivery reports).
- The r1 report's phrase "payload bytes never in the envelope" was
  corrected: the identity metadata stream carries no payload bytes; bytes
  appear only in the explicitly requested content document in
  `data_base64`.
- Evidence close-out rounds: the r3 package added the **full primary
  base log** (the r2 base logs had been discarded by capture filters, a
  fresh full base run re-derived them), the real timing-stripped sorted
  fail lists, and removed a false reference to a base tail inside
  `red-before.log`; the final wording fix records the runner identity
  exactly as the logs state it — `bun test v1.4.4 (38afee6c8) 2x
  PARALLEL` — and the two-run provenance: two separate clean worktrees
  both at content base `f107e02` (a fresh base run in its own worktree;
  the candidate run preserved byte-identically from round 2 with
  `git checkout 11521ab -- orchestrator` over its own worktree, not
  re-executed).

Official full-suite A/B (primary logs inside the accepted evidence tar):

- base `f107e02`: 4618 pass / 130 fail / 84172 expect() / 4748 tests
  across 172 files (486.39 s).
- candidate `11521ab` (content checked out over a separate clean
  `f107e02` worktree): 4681 pass / 130 fail / 87084 expect() / 4811 tests
  across 176 files (485.13 s).
- Failure-name sets: identical stripped sorted sets, 130 = 130, diff
  empty, `smoke.test.ts` absent from both runs; `candidate − base` =
  +63 tests / −0 failures (the four S7 batteries plus the three
  corrective pins), `base − candidate` empty. The 130-name set is the
  known environmental Apply/projection battery (114 "apply" names plus
  the cooperative-lock/metadata-probe/payload-sealing projections; the
  `security.selinux` xattr class). A base expect() drift of ±2 between
  base runs (84170 → 84172) at identical pass/fail/test counts is
  recorded as environmental run-to-run variance.

Evidence (accepted close-out):

- Delivery report (authoritative, embedded in the tar and shipped
  separately): `/exchange/outbox/increment-6-s7-delivery-report-r3.md`,
  SHA-256 `c0117d43e87e64ac69f1fb04119d3d99681c225adc8115981fcff30335f535ec`.
- Evidence archive: `/exchange/outbox/increment-6-s7-evidence-r3.tar.gz`,
  SHA-256 `b1cdc192d1e3aa6e215d64ab9c5da00c5782fc154a444b7744d668fc3ab248dc`
  (manifest 8/8 OK; both full logs, both verbatim and stripped fail
  lists derivable from the packaged logs, the red-on-base replay record).

Out of scope (unchanged): UI slice S8, any Apply/write-path work, content
redaction, final-workspace durable sealing, streaming downloads, and any
HTTP schema or orchestrator CLI change.

### S8 Complete: the Apply capability card (2026-12-09)

The S8 slice — the `#project-apply-capability` card in the `Project apply`
panel — is landed and **Complete** through a delivery-plus-two-correctives
review chain whose production verdict is GO at
`1c8cd6d766a3c5f4ade2e3dbf3a0e3a9d817c959` (corrective cycle-2), grown
from the card slice `54db267d6fc6e7c957959610c0fc713a6ee7b872` on the
pre-S8 base `8e87a6e41bc9f8ff2efaf140addf918ce82d09b4`.

Landing chain and CI (each run success on the exact SHA):

- `54db267…` (CI 48091223238) — the card: exactly three render sites
  driven by the single tri-state owner `deriveRunRailCapability` over the
  already-shipped registry/discovery state; `available` → "Available in
  effective configuration", `unavailable` → "Unavailable in effective
  configuration" (both through the one owner `authorityFor(state.runId)`
  resolved inside `renderProjectApply`, the runId binding gate, `none` →
  cleared+hidden, one `renderRuns` publish call plus the synchronous
  selection-transition clear); eligibility/machinery untouched; D-3
  (the no-recovery-record honest empty-state disposition) explicitly out
  of scope. The commit also fixed a latent defect its pins exposed:
  `createGenerationGuard.current()` was absent and every Load more click
  crashed with a TypeError before any page publish.
- `d5c2c63…` (CI 48300239082) — corrective cycle-1: the revived Load-more
  path closed as a single-flight contract (a second press while a request
  is in flight is inert; a response that lost the race against a Refresh
  stays byte-inert) plus the owner/interface pins.
- `1c8cd6d…` (CI 48324047710) — corrective cycle-2: the single-flight
  marker became a TOKEN `{after, generation}` — the r2 reviewer's reachable
  sequence (a held cursor-A request, a Refresh publishing cursor B, cursor
  B silently blocked forever by the stale flag) closed: the same active
  pair is inert, a generation-advancing publish permits the new cursor
  before the old release, the older response stays byte-inert through
  `isCurrent`, a request's `finally` clears only its own token, and a
  failed refresh permits a same-cursor retry in the new generation.

Honest process records:

- Red-first classification of the whole S8 window: 14 true red-before
  card pins (executed RED on clean `8e87a6e` before the first production
  edit), 2 mid-implementation Load-more card tests with NO red-before
  (disclosed as retrospective classification, never claimed red-first),
  the cycle-1 red is the double-click single-flight pin, the cycle-2 red
  is the stale-cursor pin (final form, after the fixture correction that
  keys the hold on `after=`-cursor requests only — the ordinal-keyed first
  form is shipped in the evidence as an insufficient, confounded
  attempt), and three disclosed green-at-base shipped-behavior pins
  (refresh-race byte-inert, owner `current()` non-consuming, the exact
  `{next,current,isCurrent}` interface).
- Version retraction (verbatim, binding for every future reference to the
  `54db267…` message): the message's clause "the single renderRuns
  publish call retires a published claim on Refresh and Load more flips"
  is RETRACTED — the actual and documented contract is that a flip
  re-delivered as a duplicate by a later (accumulated) runs page keeps
  the first-match authority; the retirement is Refresh-reachable.
- The r1 report's base expect() value (87084) was a transcription error;
  the r1 base log says 87083, so the r1 delta was +133, not +132.

Official full-suite A/B (stable pair, primary logs in the accepted
evidence tar):

- base `8e87a6e`: 4681 pass / 130 fail / 87083 expect() / 4811 tests
  across 176 files (487.12 s) — runner errors: 2 base-only unhandled
  between-test callbacks in `tests/ui_inspect_http.test.ts` (late
  after-teardown continuations touching `renderLifecycleHistory`), not
  Apply timeouts and not members of the 130-name fail set; the candidate
  run shows zero such errors and NO runner-error equality is claimed.
- candidate `1c8cd6d`: 4702 pass / 130 fail / 87291 expect() / 4832 tests
  across 176 files (484.02 s).
- Failure-name sets byte-identical (both SHA-256
  `50049ce527ba101b7f33a3768b33caec2aa53d6fb84fa9a11a7c9335d818a54a`,
  the stable value of the S7/S8 pairs), no `smoke` member; delta
  +21 tests / +208 expect() / −0 failures. One discarded first base run
  (4679/132) carried a flake pair of two extra `signal…`-named v1-smoke
  members absent from every prior base run and from the candidate; both
  its fail lists are shipped in the evidence.

Evidence (accepted close-out):

- Delivery report (authoritative):
  `/exchange/outbox/increment-6-s8-delivery-report-r3-rev2.md`, SHA-256
  `a49040767874e8b812a82687a842acace33ee344f207ddbe263d7111a4bdbc17`
  (documentary-revision chain r1 → r2 (NO-GO, production blocker) → r3
  (NO-GO, documentary only) → r3-rev1 → r3-rev2; preflight r3 GA earlier).
- Evidence archives: the card slice
  `increment-6-s8-evidence.tar.gz` (SHA-256
  `cce65a462366e8e57376c1665fbacbfbbca3a79773a97f382455fb8901f70445`),
  cycle-1 `increment-6-s8-corrective-evidence.tar.gz` (SHA-256
  `3e311bb55fd61e11d6338ec3f8703040f06de548499baa0c787beb145f6c6b26`),
  cycles/revision-window `increment-6-s8-corrective2-evidence.tar.gz`
  (SHA-256
  `30e5ad6551b78bbe66a5c7543020ca79b5cd1a4c6fcbd8dcebf7f341e9d6832d`;
  11 evidence files + `MANIFEST.sha256` — 12 archive members total,
  `sha256sum -c MANIFEST.sha256` verified 11/11 manifest entries).

Out of scope (unchanged): D-3 (the no-recovery-record honest
empty-state disposition), automatic Apply or
wait-action policy, content redaction, any new POST surface, and any HTTP
schema or orchestrator CLI change.

### Prerequisite P-3 landed: durable-identity projection (2026-11-13)

P-3 is delivered as one full-stack read-only surface and marked Complete.

- Production commit `afe57ca` ("pipeline v2: add the read-only durable
  identity projection (P-3)"), CI run `43466470183` — success on the exact
  delivered SHA; delivery report
  `/exchange/outbox/increment-6-p3-delivery-report.md`
  (SHA-256 `fb7239e204bfa1ec5af4ce50ed57b799882cce115fe53be7eb0cbd00b5c4c314`).
- Shipped contract (as accepted in the P-3 preflight r3; not reopened here):
  one composite `GET /v1/runs/:runId/identity` over the 17-route inventory;
  CLI `orchestrator identity`; the 12-kind content-free durable record
  stream over the schema-v7 ledgers with flattened generations/iterations,
  wait actions, decision id lists and the mandatory stage-task binding;
  revision-pinned pagination with the 256 KiB full-document cap;
  path-free CLI/HTTP documents; `stale_snapshot` as the one new request-layer
  reason (409), `invalid_cursor` reusing the existing request-layer 400.
- Verification truth (recorded honestly): P-3 added exactly **29 green
  tests** (32-test projection matrix plus the appended CLI/routing/
  subprocess/HTTP batteries net of fixture edits) and `tsc --noEmit -p .`
  is clean. The local full orchestrator suite is **not green**: it reports
  130 failures, and those same 130 failures fully reproduce on the clean
  parent `6004b0c` run — they are not attributable to P-3. The cause is
  environmental: in the current execution container the filesystem carries
  a SELinux context, so every ordinary file bears a `security.selinux`
  xattr, and the fail-closed Apply metadata probe correctly classifies that
  as `unsupported_metadata`, cascading through the Apply/metadata/lock
  suites. No P-3 code path overlaps that layer.
- Not started (unchanged scope): prerequisites P-1/P-2, the UI
  implementation, live Browser UAT, and Finding A. The accepted P-3
  contract and the accepted IA artifact are not revisited by this record.

### Prerequisite P-1 Complete: task/plan revision artifact content (2026-11-16)

P-1 is delivered as one full-stack read-only surface and marked **Complete**
after the accepted implementation/test review through `abf95e5`. The
delivery chain is four single thematic commits, each with CI success on
its exact SHA:

- `fd4c56f` — the P-1 implementation (module, CLI `task-revision`/
  `plan-revision`, control-plane routing/wire, two HTTP routes, the 19-route
  inventory pin) — CI `43854088076`;
- `ff37fea` — the r3 corrective (closed eight-value producer vocabulary in
  `src/pipeline_v2_content_reasons.ts`; the bounded monotone plan projection
  cursor with page-only materialization; real-owner envelope evidence;
  wire/HTTP/CLI `invalid_options` negative pins) — CI `43870829578`;
- `815df62` — the full-document evidence proof (full top-level CLI documents
  with the trailing LF and full top-level HTTP response documents through the
  shipped request handler; measured 258767 / 258776 / 47749 / 47754 bytes) —
  CI `43877684000`;
- `abf95e5` — the boundary proof (grammar-derived worst-case envelope
  expansion on the exact production serializations: task CLI ≤ 771, task
  HTTP ≤ 780, both ≤ the unchanged 1 024-byte reserve; plan envelope ≤ 1024
  independently per surface with record bytes owned by the page budget;
  `full-surface-boundary` naming) — CI `43903686912`.

All four commits leave this plan untouched; all four are test- or
contract-scoped single commits on a clean tree with `git diff --check`
clean and a byte-identical `bun.lock`. Delivery report:
`/exchange/outbox/increment-6-p1-delivery-report.md`
(SHA-256 `463d62d05d28d41ad8716b2b5b65131906b8951fc23f8c39e36ca5ab6cee333f`,
final; it also records the red-before table, the per-commit test deltas —
base delta +50, 4242 → 4292 — and the retry-scope statement: the bounded
retry exists only inside the boundary-test harness, one initial call plus
up to three retries, four total calls maximum, and is not evidence of
one-shot transport reliability).

- Verification truth (recorded honestly): the local full orchestrator suite
  reports **4303 pass / 130 failures**, and those same 130 failures are
  set-identical to the clean-parent A/B runs in the same environment (exact
  failure-set equality against `e499f30` for the base commit and against
  `815df62` for the boundary-proof commit). The cause is the same
  environmental one as the P-3 record: the container filesystem carries a
  SELinux context, so every ordinary file bears a `security.selinux` xattr
  and the fail-closed Apply metadata probe classifies that as
  `unsupported_metadata`, cascading through the Apply/metadata/lock suites.
  No P-1 code path overlaps that layer. `tsc --noEmit -p .` is clean and the
  `bun.lock` is byte-identical throughout.
- Not started (unchanged scope): the P-2 prerequisite (accepted
  reviewer-output content), every UI slice S1–S8, live Browser UAT, and
  Finding A. The accepted P-1 contract (preflight r2 plus the reviewed r3
  correctives and the boundary-proof correction) is not reopened by this
  record.

### Prerequisite P-2 Complete: accepted reviewer-output content (2026-11-17)

P-2 is delivered as one full-stack read-only surface — the bounded,
digest-bound raw-byte slice of one accepted agent execution output — and
is marked **Complete** after the accepted preflight r4 review, the
implementation commit and the operator corrective. Delivery chain:

- `9b08980e56f21aac8b31536127b2d77fa06a2a63` — the P-2 implementation
  (the private `hashByteLength` framing owner with byte-identical
  `hashBytes`; the typed one-handle streaming helper with open-time
  identity/size linearization; the durable-record selection facade
  `orchestrator agent-output` with the closed 9-value producer
  vocabulary and the shared `PIPELINE_V2_OUTPUT_SLICE_LIMIT_MAX = 262 144`;
  CLI command #19; routing kind `agent_output`; the 20th HTTP route
  `GET /v1/runs/:runId/agent-outputs/:executionIndex/:outputId`) —
  CI run `44103077865` — success on the exact SHA;
- `00422eef9b004dce6347bb7bf0a6deb39669571a` — the operator corrective
  (mandatory wire terminal-page invariant; the `activations`-root
  real-directory gate in the token mint; the exact grammar-derived
  envelope proofs) — CI run `44113220025` — success on the exact SHA.

Both commits leave this plan untouched, are clean-tree commits with
`git diff --check` clean and a byte-identical `bun.lock`. Red-before was
materialized on the clean `5b40780` parent before any source change:
baseline digest literals captured with the pre-refactor
`acceptedOutputDigest`, fixtures straddling the 128 KiB chunk boundary,
and the red run showing exactly the new P-2 test material as red
(everything else in the delta was the documented environmental drift).
Final delivery report:
`/exchange/outbox/increment-6-p2-delivery-report.md`
(SHA-256
`bc8403e58b404234860b9679853b678833f05f0c7b112cfb39d3e96f24a74710`,
including §4b recording the corrective).

- Verification truth (recorded honestly): focused suites green — the
  owner suite 25 tests and 452 tests across the touched
  CLI/routing/wire/HTTP suites; `tsc --noEmit -p .` clean; the
  `bun.lock` byte-identical. The full corrective-branch run is
  **4471 tests, 4339 pass, 132 failures**; this is deliberately NOT
  claimed as a set-identical A/B: 130 of the failures belong to the
  pre-existing SELinux/load environmental families recorded under P-3
  and P-1, and the remaining two are 15-second wall-clock timeouts in an
  untouched signal battery (an isolated rerun of that file passes
  42/42); agent-output failures: zero.
- Closed corrective invariants (per the operator corrective):
  1. a terminal wire chunk (`nextOffset: null`) must reach exactly
     `byteCount` (`offset + returnedByteCount === byteCount`), so an
     offset at the byte count admits only the empty terminal chunk;
  2. the token mint verifies the `<runRoot>/activations` root as a real
     non-symlink directory before the activation leaf (absent →
     `artifact_missing`, symlink/wrong kind → `artifact_modified`), with
     the symlinked-ancestor-inside-the-run-root refusal pinned;
  3. the wire negative battery pins `limit: 0` and the unsafe
     `stateId`/`outputId` identity fields as separate refusals;
  4. the grammar-derived envelope bounds are proven exactly on measured
     production documents: CLI document + LF `350 246`, HTTP body
     `350 254` (payload-free envelopes `718` / `726`;
     `4·ceil(262144/3) = 349 528` payload exactly).
- Not started (unchanged scope): every UI slice S1–S8, live Browser UAT,
  and Finding A. The accepted P-2 contract (preflight r4 plus the
  operator corrective) is not reopened by this record.

### S1 Complete: run rail identity line + capability chip (2026-11-20)

S1 (the run-rail identity line plus the Project Apply capability chip in
the Browser UI runs list) is delivered over the shipped read-only surfaces
(`GET /v1/runs`, `GET /v1/runs/:runId`, `GET /v1/runs/:runId/events`,
`GET /v1/projects`) and is marked
**Complete** after the accepted implementation review plus the operator
corrective demanding a strict timeline-shape gate and an authoritative
run-entry source for the chip.

- Implementation `95de891fde12331a94e8730131eb6dec67d2549f` — CI run
  `44531848737` — success on the exact SHA;
- corrective `29b548ce39462c02d9e763c27c1c10ac45538e7b` ("ui: enforce the
  corrective S1 shape gates (timeline shape owner + authoritative run
  entry)") — CI run `44548172198` — success on the exact SHA. Both commits
  touch UI files and their suites only, leave this plan untouched, and are
  clean-tree commits with `git diff --check` clean and a byte-identical
  `bun.lock`.
- Evidence: implementation report
  `/exchange/outbox/increment-6-s1-implementation-report.md`
  (SHA-256 `0596a59597a1de3be6ee4e8699ff603fe6104003a9ad91734434e5579c991b3e`);
  smoke-failure diagnosis
  `/exchange/outbox/increment-6-s1-smoke-failure-diagnosis.md`
  (SHA-256 `fe98a6988ed40b08c4e9f37a93686d15d6927493538fe247b127b1d989654dcd`).
- Verification truth (recorded honestly, full-run equality is
  deliberately NOT claimed): targeted S1 suites green (35-test
  `ui_rail_identity` suite incl. the 13 corrective shape/authority pins;
  touched `ui_model`/`ui_events_wiring`/`ui_inspect_wiring`/
  `ui_inspect_http` green); focused A/B 528 pass / 9 fail with the
  failure-name set equal to the baseline set; full run 4514 tests,
  4383 pass, 131 failures; `tsc --noEmit` and `git diff --check` clean;
  `bun.lock` unchanged. The run contains **one additional failure name
  relative to the recorded 130-name baseline**, in the pre-existing
  `orchestrator/tests/smoke.test.ts` signal battery (test 7, exact vector
  `b2: expected "session_created", received "worker_running"`). Controlled
  A/B (60 full-file runs per side over `1727a69` vs `29b548c` worktrees)
  proved the whole smoke/lifecycle/state chain byte-identical between the
  two commits: the identical test-name family reproduces on the clean
  base (9 failing runs / 60, incl. the exact `b2 → worker_running` vector
  in base runs i17 and i59), so the failure is **pre-existing, not
  S1-caused** — S1 causality is excluded, while the exact mechanism of
  that 691-vector remains unresolved. The inherited smoke signal/FIFO
  harness instability is not fixed and stays out of S1 scope (separate
  harness finding, not started).
- Not started (unchanged scope): UI slices S2–S8, live Browser UAT,
  Finding A, and the smoke-harness fix. The accepted S1 scope and the
  corrective shape-gate/authority invariants are not reopened by this
  record.

### S2 Complete: worker-logs in-place Load-log affordance (2026-11-20)

S2 (the in-place `Load log` row affordance of the Worker logs section,
served over the shipped read-only logs endpoints only) is delivered and
marked **Complete** after the accepted implementation review plus the
operator corrective that established the descriptor ownership.

- Implementation `7cbfe447f3f7a0f668771784d50f844e2f205218` ("ui: add the
  S2 worker-log row load affordance with the desire-liveness descriptor")
  — CI run `44743285931` — success on the exact SHA; the review then
  found the descriptor-ownership defect (a metadata desire could replace
  a live content descriptor) and one false selection race-pin in the
  test suite.
- Corrective `9a1398a9b740d116ad25bd16483c4f3cd5039c1c` ("ui: give the
  S2 worker-log descriptor a desire-token owner (corrective)") — CI run
  `44753687087` — success on the exact SHA. Both commits touch UI files
  and their suites only, leave this plan untouched, and are clean-tree
  commits with `git diff --check` clean and a byte-identical `bun.lock`.
- Evidence: implementation report (final, including the §6 corrective
  record) `/exchange/outbox/increment-6-s2-implementation-report.md`
  (SHA-256
  `612fa579054f1e7c543b5253895763e1cc62850b09b23d41b26b560072a855ff`,
  291 lines).
- Closed corrective contract (C1/C2/C3): the published request descriptor
  (`requestKind`/`requestExecutionIndex`) is owned by the viewer's
  private desire-liveness registry and derived at every publish — a live
  content desire carries the presentation priority over metadata; a
  metadata desire requested during a content GET stays queued/live
  (the transport's existing arbitration) without replacing
  `content/executionIndex`, so the row keeps the disabled `Loading…`
  affordance through the overlap; every terminal — settle, failure
  (including `applyFailure`), a transport settlement without a result —
  removes its token and re-derives the descriptor from the remaining
  live desires (a content terminal with a live metadata desire yields
  `metadata/null`; the last terminal yields `null/null`); stale and
  superseded callbacks are byte-inert; the ownership tokens stay private
  viewer state and never appear in the published document. The closed
  row-affordance vocabulary is `View` / `Load log` / disabled `Loading…`
  / disabled `Loaded`, derived only from the published viewer state; the
  standalone `logs-next-chunk` control is unchanged.
- Verification truth (recorded honestly): focused S2 suites
  (`ui_worker_logs` + `ui_worker_logs_wiring` + `ui_model` +
  `control_plane_ui_worker_logs`) 161/161 pass; the corrective added
  exactly 8 new tests — 7 in `ui_worker_logs.test.ts` (1 structural
  ownership pin plus 6 reverse-overlap/failure-path pins) and 1
  production-DOM wiring pin in `ui_worker_logs_wiring.test.ts`; the
  existing selection-seam race test was corrected in place to fire the
  actual killed content desire (`desires[1]`) and is therefore not one
  of the new tests. The materialized red-before on the clean S2 base is
  7 fail / 90 pass and refers to the seven new viewer tests; no separate
  red-before claim is made for the new wiring test. `tsc --noEmit`
  clean; `git diff --check` clean; `bun.lock` byte-identical. Full A/B
  against the S2 base commit (candidate tree vs `7cbfe447` worktrees,
  identical environment/bun, concurrent whole-suite runs): base 4534
  tests / 4404 pass / 130 failing names, candidate 4542 tests / 4412
  pass / 130 failing names — the failing-name sets are set-identical and
  every name on both sides sits inside the recorded 130-name environment
  baseline, with no smoke-family name failing on either side this run;
  the cross-side test delta is exactly the 8 new passing S2 tests.
- Not started (unchanged scope): UI slices S4–S8, live Browser UAT,
  Finding A, and the smoke-harness fix. The accepted S2 scope, the
  corrective ownership contract and the row-affordance vocabulary are
  not reopened by this record.

### S3 Complete: Project changes review panel placement (2026-11-23)

S3 (anchoring the inline Project change content review panel inside the
Project changes table, directly behind its change row, without affecting
any other section or request) is delivered and marked **Complete** after
the accepted implementation review plus three operator corrective cycles
(production, evidence, evidence-scope).

- The delivery chain is four single thematic commits, each with CI
  success on its exact SHA; all four touch UI files and their suites
  only (the last two are test-only), leave this plan untouched, and are
  clean-tree commits with `git diff --check` clean and a byte-identical
  `bun.lock`:
  - `6d186bbe9664ed9bdc07a41198c4dc75aa6ed1ba` — implementation — CI
    run `44785209551`;
  - `f4700a50a9667a9234b40ca54ad27d6ade0ec885` — production corrective
    (observation-equality gate + `insertBefore` no-op guard) — CI run
    `45148948514`;
  - `e2e2289faa92bebbb441bafb2a02b30e93ab11c9` — abort/evidence
    corrective (abort-contract test renames, abort assertions) — CI run
    `45163817851`;
  - `d0aa57a5759a6b945e0672280c58a6cb320aba1d` — owner-scoped evidence
    pin (the gate asserted once globally and once inside the
    `placeContentReviewPanel` body) — CI run `45182392460`.
- Evidence: implementation report (final revision)
  `/exchange/outbox/increment-6-s3-implementation-report.md`
  (SHA-256
  `ddae94b340702bee3c9fab01e2abea61fb77726b643e2194e6bd08d87fb469d5`).
- Final contract (as reviewed, not reopened by this record):
  one placement/visibility owner (`placeContentReviewPanel` — park,
  gate, wrap, anchor, register; the map owner
  `reviewRowReferences` is rebuilt per render); a valid
  `tbody > tr > td[colspan=6] > panel` topology; connected hidden
  parking (body-last, `hidden=true`, wrapper removed); the run +
  observation binding (no anchor for a foreign run, a stale observation
  or an absent index — the panel hides without discarding viewer
  state); terminal succeeded and failed runs preserve the existing Project Changes
  section, summary, table and anchoring behavior; S3 introduces no new
  visibility behavior; no new requests, mutations, routes, timers or
  storage introduced; the production-like abort path never delivers a
  post-abort response and the DOM stays byte-equivalent — no delivered
  late-callback execution evidence is claimed.
- Verification truth (recorded honestly): focused suites green at
  every stage; a controlled full A/B at the production corrective —
  candidate tree vs `9237925` worktrees, sequential runs: base 4412
  pass / 130 suite-environment failures, candidate 4430 pass / 130,
  failing-name sets set-identical to the recorded environment baseline
  (`candidate − base = 0`); the final owner-scoped pin is red on
  `6d186bb` (measured on the base worktree) and green 59/59 `ui_model`
  on `d0aa57a` (test-only; no new full A/B was required); TypeScript
  and `git diff --check` clean; lockfile, `package.json`,
  `ui/index.html` and `ui/style.css` byte-identical throughout.
- Not started (unchanged scope): UI slices S4–S8, live Browser UAT,
  Finding A, and the smoke-harness fix. The accepted S3 scope, the
  corrective observation-gate contract and the abort-contract test
  wording are not reopened by this record.

### S4 Complete: generic respond confirmation with one-shot admission (2026-11-24)

S4 (declared non-reserved wait actions route through the generic
`respond` endpoint behind a single page-level confirmation with a
per-submit one-shot token admission and the one global mutation gate)
is delivered and marked **Complete** after the accepted implementation
review plus two accepted corrective rounds.

- The delivery chain is three single thematic commits, each with CI
  success on its exact SHA; all three touch UI files and their suites
  only (`451e63b`: `ui/app.js`, `tests/ui_model.test.ts`,
  `tests/ui_inspect_wiring.test.ts` — the wiring file carries the
  behavioral c15 gate-leak pin; `47adeb50`: `ui/app.js` and
  `tests/ui_model.test.ts` only), leave this plan untouched, and are
  clean-tree commits with `git diff --check` clean and a byte-identical
  `bun.lock`:
  - `7f79b43` — implementation — CI run `45370189214`;
  - `451e63b` — corrective r1 (direct-submit gate leak fixed for the
    direct path; confirmation holder restored to the frozen
    contract) — CI run `45376514804`;
  - `47adeb50` — corrective r2 (structural gate-owner restructure;
    owner-scoped exact holder pin) — CI run `45397965027`.
- Both post-first-delivery defects are recorded explicitly:
  - **Gate leak (C1):** at `7f79b43` the direct-submit branch of
    `submitAction` ran `mutationGate.begin()` before
    `buildMutationRequest`, so every rejected form left the global
    mutation gate in flight and the next valid submit produced zero
    POSTs (regression vs `a161e4e`; red-before wiring pin c15
    materialized this on `7f79b43`). The r1 fix covered only the
    direct path, while the r1 record's claim that the entire
    post-begin path was covered proved **false at `451e63b`** — the
    Confirm path still consumed the confirmation between the
    successful `begin()` and the `try`. r2 restructured `submitAction`
    so the invariant holds structurally: exactly one
    `mutationGate.begin()` site, one common `try/finally` opened
    immediately after the admission decision, the confirmation
    consumption, panel removal, direct request build and every await
    inside the gate-owned region, exactly one `mutationGate.end()` in
    the `finally`; stale-token and busy-gate checks remain
    pre-admission and byte-inert. The gate-region structure is pinned
    permanently in `ui_model`.
  - **Holder contract drift (C2):** at `7f79b43` the confirmation
    holder was a mutable five-field record carrying the derived
    describe, the DOM panel and a revise-authority object with an
    `equals` method. r1 restored the accepted contract: exactly one
    frozen `Object.freeze({token, request, sourceIdentity})`
    construction (seven-field frozen `sourceIdentity`), the DOM panel
    in a separate non-authoritative element variable, the describe
    label derived, and frozen pure authority data compared by a
    separate pure function. r2 added the owner-scoped exact pin: the
    `const entry = Object.freeze({...})` initializer is extracted
    inside `openConfirmation`, its exact top-level key set and its
    normalized record form are proved (`token`, `request`,
    `sourceIdentity` only — no panel, no describe, no methods), and
    the panel element is proven absent from and assigned strictly
    after the initializer.
- Evidence: implementation report (final revision, corrective r2)
  `/exchange/outbox/increment-6-s4-implementation-report.md`
  (SHA-256
  `3bfc9604297f028ea1f495f74bd5c6a3cd564ec8da86eb7c867f7d660e920efd`).
  Per operator direction the unrelated `RESULTS.md` (MNB37a package
  lifecycle) was not used as S4 evidence.
- Final contract (as reviewed, not reopened by this record): the
  closed per-action parser keeps a shape-damaged waiting boundary
  `unusable_boundary` with zero POST; declared action ids route to
  `respond` (`POST /v1/runs/<runId>/respond`, exact `{wait_index,
  action_id}` body built once by `buildMutationRequest`; reserved
  `continue_stage`/`revise_task` stay on their dedicated endpoints and
  a forged reserved respond is refused `no_mutation`); one page-level
  confirmation with a read-only saved-request panel (endpoint and
  canonical body shown before any POST); one-shot admission through
  the per-submit token with atomic consume-and-destroy behind the
  successful gate begin; the invalidation matrix (changed applied
  inspect identity, changed wait index, mixed→single action-set
  change, non-waiting boundary, disappeared action, synchronous run
  switch, revise-authority content change) never re-arms a consumed
  confirmation.
- Verification truth (recorded honestly): focused suites green at the
  delivered SHA (`ui_model` 67/67, `ui_inspect_wiring` 32/32; the
  pre-existing `control_plane_ui_project_apply` environment failures
  unchanged); a controlled sequential full A/B against a clean
  `a161e4e` worktree: candidate 4455 pass / 130 fail / 4585 tests,
  base 4432 pass / 130 fail / 4562 tests, failing-name sets
  set-identical to the recorded 130-name environment baseline
  (`candidate − base = 0`); TypeScript (`tsc --noEmit`) and
  `git diff --check` clean; `package.json`, `bun.lock`,
  `ui/index.html` and `ui/style.css` byte-identical throughout.
- Not started (unchanged scope): UI slices S5–S8, live Browser UAT,
  Finding A, and the smoke-harness fix. The accepted S4 scope, the
  one-shot admission contract and the confirmation-holder contract are
  not reopened by this record.

### S5-P0 Complete: execution→generation/iteration binding + projection (2026-11-25)

S5-P0 — the durable `execution → (generation, iteration)` binding at
state schema version 13 plus the versioned read-only
`execution-bindings` projection (CLI command, routing kind and HTTP
route) — is delivered and marked **Complete** after the r3 preflight
contract (`/exchange/outbox/increment-6-s5p0-preflight-report.md`) and
three review rounds: the first delivery was rejected on three findings,
the corrective pass fixed them, and a boundedness evidence corrective
closed the last defect.

- Delivery commits, each with CI success on its exact SHA and a clean
  tree:
  - `d0a9e4c` ("orchestrator: S5-P0 execution→generation/iteration
    binding (state schema v13) + execution-bindings projection") — the
    production change plus both overlay batteries and the
    green-preservation wave — CI run `45603562120`;
  - `b0d1abe` ("orchestrator: S5-P0 grammar-bound boundedness evidence
    test (test-only)") — `src/` byte-identical to `d0a9e4c` — CI run
    `45638353441`.
- The rejected-first-delivery findings are recorded honestly:
  - **D1:** the v1 report mis-stated the durable invariant
    (`generation_index present ⇔ stage`), while the real defect was the
    loader's planning/control positional check — corrected to the
    allowed positional candidate set with the recorded value as
    tie-breaker (present must name a candidate open at the start
    ordinal; absence refused when a generation is provably open strictly
    before the boundary; same-anchor boundary records cannot disprove
    either form; the established `starts inside the open iteration`
    diagnostic keeps precedence). The "null unreachable" claim was
    removed — reducer-absent riding is genuinely reachable and
    permanently tested (initial planning; control after a
    same-boundary closure; both replan dispatch orders).
  - **D2:** the v1 report described a four-kinded stream duplicating
    the P-3 ledgers; the code never contained it — the shipped stream
    is exactly the frozen r3 grammar (one
    `{record:"execution_binding", execution_index, generation_index,
    iteration_index}` per durable execution, null-normalized).
  - **D3:** the v1 pass was a candidate worktree, not a delivery;
    corrected by the thematic commit/push/CI/clean-tree chain.
  - **Boundedness evidence (post-acceptance):** the grammar-max fixture
    permanent test (128-code-unit safe run id, 200 maximal records of
    16-digit safe integers, widest revision/after, non-null maximal
    `next`) rendered through the real CLI formatter and the real HTTP
    serializer: CLI 27,676 bytes incl. LF (SHA-256
    `4c6bcdbe10b93bd18a8650cce5e89d1ce19e234bf35f84168983989d89c36c70`),
    HTTP body 27,683 bytes (SHA-256
    `5a070ac2933852ceb628e42b7e90643ffd2c051ff53d881712e1da89513adb7c`)
    — ≈ 10.56% of the 262,144-byte page cap each (the cap is ≈ 9.47×
    the documents; 234,468 and 234,461 bytes free respectively).
- Delivery report (accepted): v3 with the arithmetic fix,
  `/exchange/outbox/increment-6-s5p0-delivery-report-v3.md` (SHA-256
  `3f7f01141551aadfa09a8e5feed791de00711a7f57ad0d00dfd675e8e5d8aff2`).
- Verification truth (as recorded in the accepted report): sequential
  full A/B against a clean `855b434` worktree — candidate 4509 pass /
  130 fail / 76,567 expect(), base 4455 pass / 130 fail / 76,215
  expect(), failing-name sets identical to the accepted 130-name
  baseline (`candidate − base = 0`); overlay batteries 54/54 and the
  grammar-max suite 31/31; `tsc --noEmit` and `git diff --check`
  clean; the A/B was not re-run after the test-only corrective
  (`src/` byte-identical).
- Not started (unchanged scope): UI slice S5 and the remaining S5–S8,
  live Browser UAT, Finding A, and the smoke-harness fix. The accepted
  S5-P0 contract is not reopened by this record.

### S5 Complete: lifecycle-history iteration comparison (2026-12-21)

The S5 UI slice — the read-only lifecycle-history section plus the
accepted iteration-comparison contract (selection owner, per-iteration
derivation, role-coherent placement and render/selection wiring) — is
**Complete**. The historical original landing is preserved below, followed
by the accepted corrective chain, verification, live UAT failure and
re-verification, and the accepted r3.1 evidence corrections. S1–S8 are
Complete; Increment 6 remains **In progress**, and this record does not
declare the overall Browser UAT passed.

**Original landing (2026-11-25).** `f4f4918de07bbdd33cacf64fd116a1fa9fa284f3`
("ui: add the S5 lifecycle-history section (identity +
execution-bindings pinned streams, placement, compare, historical)"),
parent `1185cae`; `images` CI run `45665448794` at the exact SHA —
success. The delivery report recorded the read-only lifecycle-history
section as the first S5 slice (identity + execution-bindings pinned
streams, per-iteration placement, waiting-anchor section, compare and
historical battery; one HTTP query whitelist line for the bindings
continuation), red-before overlay 4 red / 2 green (6 pass / 0 fail on the
landing), focused suites green, and an A/B gate of 4554 pass / 131 fail /
4685 tests (including the disclosed one-off
`control_plane UI project apply … a6` flake) versus base `1185cae`
4510 pass / 130 fail / 4640 tests; the delivery report's base pass count
of 4554 was arithmetic-incorrect and is corrected here from the original
base log. That
landing did not yet contain the accepted iteration-comparison contract;
the live UAT failure below is what established the need for the corrective
chain.

**Accepted corrective chain through `0e8d2f2`.** Each listed `images` push
run was success at the exact SHA; test-only commits left production bytes
unchanged.

| Commit | CI (`images`) | Scope and accepted verification |
| --- | --- | --- |
| `f619248ff10fcf9d315394aa7aab985400531cba` | `50106504416` | Iteration-comparison contract implementation (compare selection owner, `deriveIterationComparison`, stream-merge authority, role-coherent binding placement, selection/render wiring; reviewer GO after C–F). Gate: 4807 pass / 130 fail / 4937 tests; normalized failure-name set byte-identical to pristine `7175d481` baseline SHA `50049ce527ba101b7f33a3768b33caec2aa53d6fb84fa9a11a7c9335d818a54a`; +79 passing over baseline; focused suites and `tsc` clean. |
| `702a17c6fb9f061777d9d321296a471a8c0b3acc` | `50275082142` | Corrective round 1 (C1–C4): coherent draft lifetime/retirement, incomplete-basis refusal with P9 presentation gate, model-owned ordered per-side execution projection with full decision-outcome mapping, unified draft feedback. Gate: 4825 pass / 130 fail / 4955 tests, same failure-name set SHA. Red-before provenance corrected in round 2 (§D3): the 14 recorded runner failures were real, but the earlier "14 intended reds + 3 green-before guards" classification is withdrawn — c26 failed in setup/observation, original c22 failed on the stale wait, and c24's green-before classification is withdrawn; 18 tests were added (the earlier 17 omitted the C2-3 complete-positive counterpart). Separately, the retrospective replay of the committed 702a17c test overlay against f619248 production recorded 15 pass / 5 fail model, 7 pass / 0 fail fixture and 27 pass / 8 fail wiring (13 failures: model C2-1/C2-2/C3-A/C3-B/C3-B-freeze; wiring c21/c22/c23/c27–c31) — retrospective evidence, not the original red-before logs. |
| `acd60083d6a2fbeae0a58897ac34d910073cb11b` | `50297512292` | Corrective round 2 (D1–D4): viewer-instance retirement isolation via instance-owned callback, pure `compareRenderRetirement` owner consumed by both publication branches, c24/c26 coverage repair, corrected red-before provenance. Ten focused suites 211/211; full gate 4831 pass / 130 fail / 4961 tests, same failure-name set SHA. |
| `73c2a219eea8163855638218fa25d62e39b03817` | `50309559536` | Corrective round 2.1 (test-only): c24 fresh-consumption proof and exact P9 R2-C shape. Ten focused suites 211/211; `tsc`/`git diff --check` clean; full gate not rerun per authorization (accepted `acd6008` full-suite evidence stands); production byte-identical. |
| `de7f8ae81fd000ba76f745c255029c57f49ab707` | `50763108051` | Task-digest corrective: frozen per-execution task projection carries `taskManifestSha256` and `bodySha256` from the authoritative `stage_task` binding; both 16-hex digest lines render after each task-bearing execution. Red-first 9 fail / 68 pass across the three compare files; ten focused suites 220/220; full gate 4840 pass / 130 fail / 4970 tests, normalized failure-name set identical (SHA `50049ce5…`); `tsc` clean. |
| `0e8d2f21795c86ed5fcf36fd35d20be73eb47cc1` | `50786671010` | D1 test-only: W3 reuses one compare harness for both pairs (explicit second S-A Apply), fixing the afterEach FIFO shim-restoration leak; wiring suite 42/42, ten focused suites 220/220, `tsc`/`git diff --check` clean; full gate not rerun (test-only; retained full log 4840 pass / 130 fail / 4970 tests, failure-set SHA `50049ce5…`); production bytes identical to `de7f8ae`. D1 evidence bundle SHA `c2147a6b658a1c0714068c8928435174319042ce7d1ca364d01484bbafae6416`. |

**Live UAT failure and successful re-verification.** The initial live
Browser UAT report (corrective cycle r2.2) claimed IA §8.3 PASS and F4
RESOLVED, but the evidence-only live corrective rounds withdrew that
claim: the live comparison showed generation-only selectors, each side
labelled by its last iteration and no reviewer outcomes — IA §8.3
**FAIL** / F4 **OPEN**. The S5 corrective chain above was then delivered.
The bounded live re-verification
(`increment-6-browser-uat-reverify-r3-report.md`, original preserved)
ran against the preserved CORE run `uat-inc6-ui-1` at revision 112 using
the pinned image from `de7f8ae`
(`sha256:0fa59598dd5fd1b3163070e1981f70913285f5db5a42308e86ba73de8eeae4bb`)
with the repository clean at `0e8d2f2`, a read-only helper session
(deleted afterwards), and no new run, Project Apply, CORE cleanup, plan
edit or grace period. It recorded **25 checks, 0 failures**, IA §8.3
**PASS** / F4 **RESOLVED**, zero-write before==after run-tree
fingerprints (`META_SHA 80bf55b07d200085c34cb84142c9cb3236daa8df0d9ef7e2873d6bf9a0c0c1ba`,
`FILES_SHA 74cf98a5247737ed5d78d81b2185e9d6c67ddaa7b203c3ef61cd73a5f80e70df`,
`state.json 57ee78265806dd8abaf35da7431645591d36a65d81e120656872507cead65c8b`,
`registry.json b3054e0092e2d66fceb895845dbdc89f18b5fa5e92d6dec81360ef62271dfe51`),
and read-only CLI cross-checks byte-identical to the preflight baselines.
The re-verification was accepted after the evidence-only corrective r3.1
below; no live rerun was performed for r3.1.

**Accepted r3.1 evidence corrections.** Versioned deliverables:
`increment-6-browser-uat-reverify-r3.1-report.md` (SHA-256
`92197d3fc0e8768dd9406ce3387940df12428f75e1129e381c27782101aba7c2`) and
`increment-6-browser-uat-reverify-r3.1-evidence.tar.gz` (SHA-256
`f0b43a41cdee0b1ab33035b484f234b3aa90160522388c5324fbe64dfaba6560`,
manifest verified); original r3 report/bundle remain byte-unchanged
(`445ba90bb9452ea104f6933acc9563bdcfc720f5c277837de8ce7f02dd7b6552` /
`3eacd306b877a17a4642dee8609a4d16aaca55210462bf698ba8d4c146957047`).
The corrections include two actual protocol deviations, one
evidence-method correction and the E3 selector-reset attribution:

- **Protocol deviation 1 — strict session-wide zero-POST violated:** the
  earlier strict zero-POST presentation is withdrawn session-wide. The
  NetLog contains **2 session-wide POSTs**, both external Chromium
  background requests (`accounts.google.com/ListAccounts` 1 byte;
  `optimizationguide-pa.googleapis.com/v1:GetModels` 1016 bytes). Zero
  POST holds only for **application requests to `127.0.0.1:4711`** (15
  GET, 0 application POSTs, 0 upload bytes).
- **Protocol deviation 2 / E2 — pre-test served-asset verification not
  demonstrated:** the r3 heading/claim "Served-asset verification (before
  testing)" and the pre-test timing claim are withdrawn because the
  retained evidence cannot demonstrate that the served-asset hash
  verification occurred before the browser session. Retained served-asset
  headers carry `Date: Mon, 21 Dec 2026 12:39:18 GMT`, after the browser
  session; no pre-test served-asset capture is retained (bundle mtimes
  are staging-normalized to `12:41`, and the local
  `served-assets/sha256.txt` mtime is not preserved in the bundle). The
  request-start interval ends at `12:36:49.775Z` (the final application
  request, a second same-revision inspect), while the actual final NetLog
  event is at `12:36:56.100Z`. Post-session byte identity stands: the
  served assets are byte-identical to the repository (`app.js` SHA-256
  `a08930e145e18c34cf749948dbbf826373d105fa8bf012f82861c8664ab2fa0c`)
  and the in-session `GET /ui/app.js` returned HTTP 200 at
  `12:36:41.205Z`.
- **Evidence-method correction — NetLog HTTP/2 accounting:** the r3
  ledger mislabelled the two `HTTP_TRANSACTION_SEND_REQUEST` events per
  request as `sends=2` and counted only
  `HTTP_TRANSACTION_SEND_REQUEST_BODY`, missing HTTP/2 DATA uploads.
  Corrected: **21 BEGIN + 21 END** markers (one BEGIN and one END per
  request); upload bodies are **2 `HTTP2_SESSION_SEND_DATA` frames**, 1
  and 1016 bytes (total 1017), cross-checked against
  `UPLOAD_DATA_STREAM_INIT.total_size`; HTTP/2 GET headers are
  `fin:true` with no DATA. Corrected counts: **15 application GETs, 0
  application POSTs** (14×200 + 1×404 `/favicon.ico`); external Chromium
  background **4 GET + 2 POST** (3×200 + 3×403). External query values
  are redacted as `?<redacted>` in all r3.1 derivatives; the raw NetLog
  is not copied into the r3.1 bundle.
- **E3 — selector-reset attribution:** corrected to **Apply consumes the
  drafts; the same-revision Inspect refresh preserves the applied sides**.
  The `lh-compare-apply` handler clears `lhCompareDraft.a`/`.b` and
  re-renders at `orchestrator/ui/app.js:13571–13574` ("the drafts are
  consumed by the explicit Apply"); the driver clicked Apply only for
  S-A/S-B/S-C, so `13-preservation-state.json` reflects consumed drafts,
  not a refresh reset. Before/after refresh DOM is identical (945 chars)
  with applied S-C sides intact and no re-Apply.

The targeted re-verification is accepted (IA §8.3 PASS / F4 RESOLVED)
and S5 is Complete. The overall Browser UAT is **not** declared passed
(other live UAT gaps such as §8.8 recovery remained unexercised), and
Increment 6 remains **In progress**.

## Deferred work

The following are intentionally deferred until after the first development
pipeline UAT:

- multiple active tasks per stage;
- dependency scheduling;
- automatic progression across arbitrary stages;
- automatic task rewriting from reviewer output;
- automatic Apply;
- rollback;
- final-workspace sealing;
- broad UI redesign;
- migration to OpenCode V2.

## Drift-control rules

This file is the durable owner of the agreed ordering and scope.

- Update this document in the same commit that intentionally changes an
  increment's contract, ordering or status.
- Mark an increment complete only after its delivery commit, tests and CI result
  exist; add the commit SHA and evidence links to the status table.
- Implementation reports may refine evidence but must not silently expand the
  next increment.
- A later audit finding may change the plan, but the change must be explicit in
  this file before dependent implementation begins.
- Production documentation describes shipped behavior; this plan may describe
  future behavior and must remain clearly marked as such.
- Keep one production theme per increment and per commit.

## Open decisions

These are deliberately unresolved and must not be silently chosen by unrelated
work:

1. Whether reviewer feedback alone is sufficient for the next iteration or
   whether a separate operator-authored task revision is always required.
2. Multi-task scheduling semantics after the single-task dogfood pipeline.

Note (2026-11-12): decision 1 is sharpened by Finding A (see "Findings
carried from Increment 5"); decisions 1–2 remain open and are not resolved
by that referred finding or by this record.

Trace-note (2026-11-13): the former open decision 3 — the future UI
information architecture — is resolved by the accepted IA artifact of
2026-11-13 recorded under "Increment 6: Accepted UI architecture" (783-line
proposal, SHA-256 `b3fa1166…0872e62a955`). Finding A and decisions 1–2
(reviewer-feedback semantics, multi-task scheduling) remain unresolved.

Previously open and now resolved by their increments:

- Run-wide versus activation-specific durable profile epochs — resolved by
  Increment 2 (durable run-wide profile epoch, `8e304bf`).
- Exact schema spelling for trusted per-state workspace access — resolved by
  Increment 3 (optional stage-role `workspace_access: read_only | read_write`,
  `9863be3` + `a37fe9f` + `1fb634c`).
