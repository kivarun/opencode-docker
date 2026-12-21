import { afterEach, describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { createUiHarness, jsonResponse, projectsDocument, runDocument, runsPageDocument, type FakeElement, type UiHarness } from "./ui_dom_harness.ts";
import type { PipelineV2RunState } from "../src/pipeline_v2_state.ts";
import { projectPipelineV2IdentityPage } from "../src/pipeline_v2_identity.ts";
import { projectPipelineV2ExecutionBindings } from "../src/pipeline_v2_execution_bindings.ts";
import { apply } from "./pipeline_v2_commit_history_fixture.ts";
import { COMPARE_RUN_ID, PLAN_R1_SHA, PLAN_R2_SHA, TASK1_R1_BODY, TASK1_R1_SHA, TASK1_R2_BODY, TASK1_R2_SHA, lifecycleCompareCommands, lifecycleCompareNullResultCommands } from "./pipeline_v2_commit_history_compare_fixture.ts";
import { createExecutionBindingsTransport, createIdentityTransport, createLifecycleHistoryViewer, applyBindingsPage, applyIdentityPage, createLifecycleHistoryState, deriveIterationComparison, deriveLifecycleHistory, parseExecutionBindingsDocument, parseIdentityDocument } from "../ui/app.js";

/**
 * The wiring battery of the S5 corrective overlay (r2.1 §1, reviewer
 * rounds C3 and D2/D3/D4): the retirement contract (P1–P8), the §2
 * selection-owner wiring and the §4.4 comparison scope, driven through
 * the real `app.js` under the fake DOM. Selector values are set through
 * ACTUAL change events, every response is served through deterministic
 * request-aware plans with explicit consumption records (no queued
 * final pages for already exhausted streams, all three identity
 * consumers accounted for), every per-side assertion queries each
 * `.lh-compare-side` independently by its explicit Side A / Side B
 * identity AND exact generation/iteration heading and reads the
 * collected descendant LINES (FakeElement.textContent does not
 * aggregate descendants), and feedback / disabled state is asserted
 * BEFORE any Apply click (the fake DOM's click() ignores `disabled`,
 * so the app itself must guard).
 *
 * RED-FIRST NOTE: every case below that is a behavioral red fails on the
 * retirement/validation/per-side assertion itself, never on an import.
 */

const RUN = COMPARE_RUN_ID;
const RUN_B = "run-compare-other";

const state: PipelineV2RunState = apply(lifecycleCompareCommands());
const REVISION = state.revision;

const identityRecords = projectPipelineV2IdentityPage(state, { after: 0, limit: 200, revision: REVISION }).records as unknown[];
const bindingRecords = projectPipelineV2ExecutionBindings(state, { after: 0, limit: 200 }).records as unknown[];

const eventsPage = (runId: string, revision: number) => ({
  schema_version: 1,
  kind: "events",
  run_id: runId,
  revision,
  events: [],
  next_after: null,
});
const workerLogsPage = (runId: string, revision: number) => ({
  schema_version: 1,
  kind: "worker_logs",
  run_id: runId,
  revision,
  logs: [],
});
const stalePage = () =>
  new Response(JSON.stringify({ schema_version: 1, kind: "error", layer: "request", reason: "stale_snapshot" }), {
    status: 409,
    headers: { "content-type": "application/json" },
  });
const failedCommandResult = (runId: string, reason = "run_not_found") => ({
  schema_version: 1,
  kind: "command_result",
  run_id: runId,
  outcome: "failed",
  exit_code: 1,
  reason,
});

interface ServedRequest {
  readonly path: string;
  readonly status: number;
}

/** One identifiable held S5 request: its individual start, release and
 * completion are recorded separately, so a late-delivery proof can never
 * be confused with a previously completed request. The real transport
 * semantics are preserved (round F1): the probe never fabricates the
 * response path, the request keeps its transport AbortSignal, and the
 * abort state plus the served revision pin at intercept time are recorded
 * as evidence. */
interface HeldRequestRecord {
  path: string | null;
  startedAt: number | null;
  releasedAt: number | null;
  deliveredAt: number | null;
  /** The transport's AbortSignal of exactly this request (never faked). */
  signal: AbortSignal | null;
  /** The probe's served revision pin at the moment of intercept. */
  revisionAtRequest: number | null;
}

interface HoldHandle {
  readonly record: HeldRequestRecord;
  release(): void;
}

interface Probe {
  readonly fetchImpl: (path: string, init?: RequestInit) => Promise<Response>;
  readonly gets: string[];
  readonly posts: string[];
  /** Explicit consumption records: every identity/bindings response that
   * was actually handed to a fetch caller, with its HTTP status. */
  readonly servedIdentity: ServedRequest[];
  readonly servedBindings: ServedRequest[];
  /** Response-side record of every served identity PAGE document (round
   * F2): the exact `after`/`revision`/record-count/`next_after` the probe
   * handed over, so a continuation cursor can never be misreported by the
   * request side alone. */
  readonly servedIdentityPages: {
    readonly after: number;
    readonly revision: number;
    readonly recordCount: number;
    readonly nextAfter: number | null;
  }[];
  /** Every inspect GET that was actually served, with its run id, HTTP
   * status and whether it was a failed-inspect envelope. */
  readonly servedInspects: { readonly runId: string; readonly status: number; readonly failed: boolean }[];
  /** While set, the EXACT inspect GET of this run id receives the failed
   * inspect envelope (round E1: the failed inspect itself, not the
   * streams that a failed inspect never requests). */
  failInspectRun: string | null;
  /** While set, every identity request of this run id receives a failed
   * command result. */
  failIdentityRun: string | null;
  /** While set, every bindings request receives a failed command result. */
  failBindings: boolean;
  /** Serves one 409 stale answer for the next identity request. */
  staleNext: boolean;
  /** Applied to every identity document before serving (consumption is
   * observable both here and through the rendered feedback). */
  identityTransform: ((doc: Record<string, unknown>) => Record<string, unknown>) | null;
  /** How many identity documents were served through the transform. */
  transformedServed(): number;
  /** Hold the NEXT execution-bindings GET of one run id until release()
   * is called. The returned handle records the individual start, release,
   * completion, transport abort state and served revision pin of exactly
   * that one request (round F1). */
  holdBindings(runId: string): HoldHandle;
  /** Release every outstanding hold of this probe (test-cleanup safety:
   * a red assertion must never leave a request held past the test). */
  releaseAllHolds(): void;
  /** The revision pin the probe currently serves by default. */
  currentRevision(): number;
}

/** The record source of one probe: the accepted full fixture by default,
 * or an alternative producer-coherent projection (the E3 null-result
 * prefix). */
interface ProbeRecords {
  readonly identity: readonly unknown[];
  readonly bindings: readonly unknown[];
  readonly revision: number;
}

function makeProbe(options: {
  runs?: string[];
  inspect?: { revision: number; status?: string; boundary?: Record<string, unknown> };
  /** From this revision on, the default identity answer is a partial page. */
  incompleteFrom?: number;
  terminalRuns?: { revision: number; status?: string; boundary?: Record<string, unknown> }[];
  /** Overrides the served projection records (E3 null-result prefix). */
  records?: ProbeRecords;
  /** Round-F refinement (production GO): per-revision record sources —
   * each applied inspect's revision serves the GENUINE reducer-projected
   * records of exactly that revision (107: the active null-result prefix
   * with execution 13 evaluating and a null result; 112: the succeeded
   * full projection with execution 13 evaluated and the accepted
   * outcome). A served revision without an entry is a fail-closed probe
   * error. */
  recordsByRevision?: readonly ProbeRecords[];
}): Probe {
  let inspectSeq = 0;
  let currentRevision = options.records?.revision ?? options.inspect?.revision ?? REVISION;
  let transformed = 0;
  const gets: string[] = [];
  const posts: string[] = [];
  const servedIdentity: ServedRequest[] = [];
  const servedBindings: ServedRequest[] = [];
  const servedIdentityPages: {
    after: number;
    revision: number;
    recordCount: number;
    nextAfter: number | null;
  }[] = [];
  const servedInspects: { runId: string; status: number; failed: boolean }[] = [];
  const holds = new Map<string, { resolve: () => void; record: HeldRequestRecord }>();
  const pending: HeldRequestRecord[] = [];
  const runs = options.runs ?? [RUN];
  /** Per-request record-source resolution: a `recordsByRevision` probe
   * serves the genuine projection of the CURRENT served revision; every
   * other probe keeps its single source (the full fixture by default). */
  const recordSource = (): { identity: readonly unknown[]; bindings: readonly unknown[] } => {
    if (options.recordsByRevision !== undefined) {
      const match = options.recordsByRevision.find((entry) => entry.revision === currentRevision);
      if (match === undefined) {
        throw new Error(`probe: no record source for served revision ${currentRevision}`);
      }
      return match;
    }
    return options.records ?? { identity: identityRecords, bindings: bindingRecords };
  };
  /** Round F2: the served continuation document carries the REQUESTED
   * cursor (`after: 20` for the single continuation of this fixture) —
   * the unchanged production `acceptStreamPage` validation rejects a page
   * whose `after` differs from the requested cursor (`stale_page`). The
   * record source resolves per request (round-F refinement: per-revision
   * genuine projections). */
  const identityPage = (runId: string, revision: number, slice?: readonly unknown[], after = 0) => ({
    schema_version: 1,
    kind: "identity",
    run_id: runId,
    revision,
    after,
    records: JSON.parse(JSON.stringify(slice ?? recordSource().identity)) as unknown[],
    next_after: null,
  });
  /** Arms one identifiable hold; the interception inside fetchImpl records
   * the individual request facts and suspends exactly that request. */
  const holdKey = (kind: "identity" | "bindings", runId: string): string => `${kind}:${runId}`;
  const takeHold = async (kind: "identity" | "bindings", runId: string, path: string, signal: AbortSignal | null): Promise<boolean> => {
    const held = holds.get(holdKey(kind, runId));
    if (held === undefined) {
      return false;
    }
    holds.delete(holdKey(kind, runId));
    held.record.path = path;
    held.record.startedAt = Date.now();
    held.record.signal = signal;
    held.record.revisionAtRequest = currentRevision;
    await new Promise<void>((resolve) => {
      holds.set(holdKey(kind, runId), { resolve, record: held.record });
    });
    return true;
  };
  const probe: Probe = {
    failInspectRun: null,
    failIdentityRun: null,
    failBindings: false,
    staleNext: false,
    identityTransform: null,
    gets,
    posts,
    servedIdentity,
    servedBindings,
    servedIdentityPages,
    servedInspects,
    transformedServed: () => transformed,
    holdBindings: (runId) => {
      const record: HeldRequestRecord = {
        path: null,
        startedAt: null,
        releasedAt: null,
        deliveredAt: null,
        signal: null,
        revisionAtRequest: null,
      };
      pending.push(record);
      holds.set(holdKey("bindings", runId), { resolve: () => {}, record });
      return {
        record,
        release: () => {
          const held = holds.get(holdKey("bindings", runId));
          if (held === undefined) return;
          holds.delete(holdKey("bindings", runId));
          record.releasedAt = Date.now();
          held.resolve();
        },
      };
    },
    releaseAllHolds: () => {
      for (const runId of [...holds.keys()]) {
        const held = holds.get(runId);
        holds.delete(runId);
        if (held !== undefined && held.record.releasedAt === null) {
          held.record.releasedAt = Date.now();
          held.resolve();
        }
      }
    },
    currentRevision: () => currentRevision,
    fetchImpl: async (path, init) => {
      const method = init !== undefined && typeof init.method === "string" ? init.method : "GET";
      if (method === "POST") {
        posts.push(path);
        throw new Error("no POST is expected in the compare wiring suite");
      }
      gets.push(path);
      const identity = /^\/v1\/runs\/([^/?]+)\/identity\?/.exec(path);
      if (identity !== null) {
        const runId = identity[1] ?? RUN;
        await takeHold("identity", runId, path, init?.signal ?? null);
        let answer: unknown;
        if (probe.failIdentityRun !== null && runId === probe.failIdentityRun) {
          answer = failedCommandResult(runId);
        } else if (probe.staleNext) {
          probe.staleNext = false;
          servedIdentity.push({ path, status: 409 });
          return stalePage();
        } else if (options.incompleteFrom !== undefined && currentRevision >= options.incompleteFrom) {
          const after = /after=(\d+)/.exec(path)?.[1] ?? "0";
          const source = recordSource().identity;
          answer = after === "0" ? { ...identityPage(runId, currentRevision), records: JSON.parse(JSON.stringify(source.slice(0, 20))) as unknown[], next_after: 20 } : identityPage(runId, currentRevision, source.slice(20), Number(after));
        } else {
          answer = identityPage(runId, currentRevision);
        }
        if (probe.identityTransform !== null) {
          answer = probe.identityTransform(answer as Record<string, unknown>);
          transformed += 1;
        }
        servedIdentity.push({ path, status: 200 });
        // round F2: the response-side record of the served page document —
        // the exact cursor the consumer receives, never inferred from the
        // request side alone
        const servedDoc = answer as { kind?: unknown; after?: unknown; revision?: unknown; records?: unknown; next_after?: unknown };
        if (servedDoc.kind === "identity") {
          servedIdentityPages.push({
            after: typeof servedDoc.after === "number" ? servedDoc.after : -1,
            revision: typeof servedDoc.revision === "number" ? servedDoc.revision : -1,
            recordCount: Array.isArray(servedDoc.records) ? servedDoc.records.length : -1,
            nextAfter: typeof servedDoc.next_after === "number" ? servedDoc.next_after : null,
          });
        }
        for (const record of pending) {
          if (record.path === path && record.deliveredAt === null) {
            record.deliveredAt = Date.now();
          }
        }
        return jsonResponse(answer as Record<string, unknown>);
      }
      const bindings = /^\/v1\/runs\/([^/?]+)\/execution-bindings\?/.exec(path);
      if (bindings !== null) {
        const runId = bindings[1] ?? RUN;
        // round F1: the individually identified held request keeps the
        // REAL transport AbortSignal; the hold suspends exactly this one
        // request until release(), and its delivery is recorded when the
        // response is actually handed to the transport caller
        await takeHold("bindings", runId, path, init?.signal ?? null);
        if (probe.failBindings) {
          servedBindings.push({ path, status: 200 });
          return jsonResponse(failedCommandResult(runId) as unknown as Record<string, unknown>);
        }
        servedBindings.push({ path, status: 200 });
        for (const record of pending) {
          if (record.path === path && record.deliveredAt === null) {
            record.deliveredAt = Date.now();
          }
        }
        return jsonResponse({
          schema_version: 1,
          kind: "execution_bindings",
          run_id: runId,
          revision: currentRevision,
          after: 0,
          records: JSON.parse(JSON.stringify(recordSource().bindings)) as unknown[],
          next_after: null,
        });
      }
      const runMatch = /^\/v1\/runs\/([^/?]+)$/.exec(path);
      if (runMatch !== null) {
        const runId = runMatch[1] ?? RUN;
        if (probe.failInspectRun !== null && runId === probe.failInspectRun) {
          servedInspects.push({ runId, status: 404, failed: true });
          return new Response(
            JSON.stringify({ schema_version: 1, kind: "error", layer: "binding", reason: "binding_not_found" }),
            { status: 404, headers: { "content-type": "application/json" } },
          );
        }
        const plan = options.terminalRuns?.[inspectSeq] ?? options.inspect ?? { revision: REVISION };
        inspectSeq += 1;
        // round F1: a probe driving an inspect SEQUENCE of revisions tracks
        // the inspect plan's revision per applied inspect (the served pin
        // moves with every applied inspect); a record-backed probe without
        // a sequence keeps its record source's revision pinned
        currentRevision = options.terminalRuns !== undefined ? plan.revision : options.records?.revision ?? plan.revision;
        servedInspects.push({ runId, status: 200, failed: false });
        return jsonResponse(runDocument(runId, plan.revision, plan.status ?? "running", plan.boundary ?? { kind: "in_flight" }));
      }
      if (path === "/v1/projects") {
        return jsonResponse(projectsDocument());
      }
      if (path.startsWith("/v1/runs?")) {
        return jsonResponse(runsPageDocument(runs));
      }
      const events = /^\/v1\/runs\/([^/?]+)\/events\?/.exec(path);
      if (events !== null) {
        return jsonResponse(eventsPage(events[1] ?? RUN, currentRevision));
      }
      const logs = /^\/v1\/runs\/([^/?]+)\/logs$/.exec(path);
      if (logs !== null) {
        return jsonResponse(workerLogsPage(logs[1] ?? RUN, currentRevision));
      }
      throw new Error(`unexpected probe request ${method} ${path}`);
    },
  };
  return probe;
}

/**
 * Test-cleanup safety (round E4): every probe hold and every live harness
 * is released/disposed after each test REGARDLESS of the assertion
 * outcome, so a red assertion can never leave an outstanding held request
 * or an installed DOM/fetch shim behind for the next test. The holds are
 * released first and the late settlements drain WHILE the shims are still
 * installed, then the harnesses are disposed.
 */
const liveProbes: Probe[] = [];
const liveHarnesses: UiHarness[] = [];

const harnessOf = async (probe: Probe): Promise<UiHarness> => {
  const harness = await createUiHarness({ fetchImpl: probe.fetchImpl });
  liveProbes.push(probe);
  liveHarnesses.push(harness);
  harness.click("refresh-runs");
  await Bun.sleep(2);
  return harness;
};

afterEach(async () => {
  for (const probe of liveProbes.splice(0)) {
    try {
      probe.releaseAllHolds();
    } catch {
      // cleanup never masks the test outcome
    }
  }
  await Bun.sleep(5);
  for (const harness of liveHarnesses.splice(0)) {
    try {
      harness.dispose();
    } catch {
      // cleanup never masks the test outcome
    }
  }
});

interface FakeNode {
  children: unknown[];
  textContent: string;
  className: string;
}

const walkLines = (node: FakeNode, lines: string[]): void => {
  if (node.className.split(" ").includes("lh-kv") && node.children.length > 0) {
    const joined = node.children.map((c) => String((c as { textContent: string }).textContent)).join(" ");
    if (joined !== "") lines.push(joined);
    return;
  }
  if (node.children.length === 0) {
    if (node.textContent !== "") lines.push(node.textContent);
    return;
  }
  for (const child of node.children) walkLines(child as FakeNode, lines);
};

const lhSectionText = (harness: UiHarness): string[] => {
  const lines: string[] = [];
  for (const id of ["lh-status", "lh-identity-meta", "lh-bindings-meta", "lh-iterations", "lh-compare", "lh-historical"]) {
    walkLines(harness.element(id) as unknown as FakeNode, lines);
  }
  return lines;
};

const lhStatus = (harness: UiHarness): string => harness.element("lh-status").textContent;

const waitComplete = async (harness: UiHarness, timeoutMs = 2000): Promise<boolean> => {
  const start = Date.now();
  for (;;) {
    if (lhStatus(harness) === "Streams complete.") return true;
    if (Date.now() - start > timeoutMs) return false;
    await Bun.sleep(5);
  }
};

const waitStatus = async (harness: UiHarness, status: string, timeoutMs = 2000): Promise<boolean> => {
  const start = Date.now();
  for (;;) {
    if (lhStatus(harness) === status) return true;
    if (lhStatus(harness).startsWith("identity stream:") || lhStatus(harness).startsWith("bindings stream:")) return lhStatus(harness) === status;
    if (Date.now() - start > timeoutMs) return false;
    await Bun.sleep(5);
  }
};

/** Sets both selector values and dispatches actual change events — the
 * selection owner validates drafts on change, never on read. */
const selectPair = (harness: UiHarness, valueA: string, valueB: string): void => {
  harness.element("lh-compare-a").value = valueA;
  harness.element("lh-compare-a").dispatch("change");
  harness.element("lh-compare-b").value = valueB;
  harness.element("lh-compare-b").dispatch("change");
};

const applyDisabled = (harness: UiHarness): boolean => (harness.element("lh-compare-apply") as unknown as { disabled?: boolean }).disabled === true;

const optionValuesOf = (harness: UiHarness, id: string): string[] =>
  (harness.element(id).children as { value?: string }[]).map((child) => child.value ?? "").filter((value) => value !== "");

const optionValues = (harness: UiHarness): string[] => optionValuesOf(harness, "lh-compare-a");

const compareSides = (harness: UiHarness): string[] => lhSectionText(harness).filter((line) => line.startsWith("Side "));

/** Each comparison side is queried independently, identified by its
 * explicit Side A / Side B label AND its exact generation/iteration
 * heading, and read through the collected descendant LINES. */
interface CompareSide {
  readonly heading: string;
  readonly lines: string[];
}

const compareSideEls = (harness: UiHarness): FakeElement[] =>
  harness.element("lh-compare").querySelectorAll(".lh-compare-side") as unknown as FakeElement[];

const sideView = (el: FakeElement): CompareSide => {
  const headingEl = el.querySelector("h5");
  const lines: string[] = [];
  walkLines(el as unknown as FakeNode, lines);
  return { heading: headingEl === null ? "" : headingEl.textContent, lines };
};

const sideFor = (harness: UiHarness, sideLabel: string, generationText: string, iterationText: string): CompareSide | null => {
  const found = compareSideEls(harness)
    .map(sideView)
    .find((side) => side.heading.includes(sideLabel) && side.heading.includes(generationText) && side.heading.includes(iterationText));
  return found ?? null;
};

const sideHas = (side: CompareSide | null, ...fragments: string[]): boolean =>
  side !== null && side.lines.some((line) => fragments.every((fragment) => line.includes(fragment)));

const sideLacks = (side: CompareSide | null, fragment: string): boolean => side === null || !side.lines.some((line) => line.includes(fragment));

/** The exact execution-index membership of one side, parsed from the
 * side's own descendant `execution <index>` lines. */
const executionIndexesOf = (side: CompareSide | null): number[] => {
  if (side === null) return [];
  const indexes = side.lines
    .filter((line) => line.startsWith("execution "))
    .map((line) => Number((/^execution (\d+)/.exec(line) ?? [])[1]))
    .filter((value) => Number.isInteger(value));
  return [...indexes].sort((a, b) => a - b);
};

const feedbackLine = (harness: UiHarness, fragment: string): boolean => lhSectionText(harness).some((line) => line.includes(fragment));

/** The complete rendered compare surface at one observation point: BOTH
 * selectors with BOTH option lists, both values, the rendered sides and
 * the Apply state (round E1; round F1 widened it to both option lists). */
const captureSurface = (harness: UiHarness) => ({
  optionsA: optionValuesOf(harness, "lh-compare-a"),
  optionsB: optionValuesOf(harness, "lh-compare-b"),
  selectA: harness.element("lh-compare-a").value,
  selectB: harness.element("lh-compare-b").value,
  sides: compareSides(harness).length,
  applyDisabled: applyDisabled(harness),
});

/** One observed DOM mutation of a compare container (round F1). */
interface DomMutationRecord {
  readonly container: string;
  readonly op: "appendChild" | "replaceChildren";
  readonly childTag: string;
  readonly childClass: string;
  readonly childValue: string;
  readonly at: number;
}

/** The independent DOM-repopulation observation (round F1): the INSTANCE-
 * LEVEL appendChild/replaceChildren of the three compare containers are
 * wrapped, so transport application is proven through the ACTUAL option
 * and side-node append operations — never inferred from a non-empty final
 * DOM alone. The wrapped instances are the persistent `getElementById`
 * elements the production renderer mutates in place; the production
 * module is untouched. */
const observeCompareAppends = (harness: UiHarness): DomMutationRecord[] => {
  const log: DomMutationRecord[] = [];
  const targets: ReadonlyArray<readonly [string, FakeElement]> = [
    ["lh-compare-a", harness.element("lh-compare-a")],
    ["lh-compare-b", harness.element("lh-compare-b")],
    ["lh-compare", harness.element("lh-compare")],
  ];
  for (const [name, element] of targets) {
    const proto = Object.getPrototypeOf(element) as {
      appendChild(child: FakeElement): FakeElement;
      replaceChildren(): void;
    };
    element.appendChild = (child: FakeElement): FakeElement => {
      log.push({
        container: name,
        op: "appendChild",
        childTag: child.tagName,
        childClass: child.className,
        childValue: String(child.value ?? ""),
        at: Date.now(),
      });
      return proto.appendChild.call(element, child);
    };
    element.replaceChildren = (): void => {
      log.push({ container: name, op: "replaceChildren", childTag: "", childClass: "", childValue: "", at: Date.now() });
      proto.replaceChildren.call(element);
    };
  }
  return log;
};

/** The repopulation labels: non-empty OPTION appends on either selector
 * and `.lh-compare-side` appends on the compare container. Placeholder
 * options (empty value), note paragraphs and clears are never counted. */
const repopulationAppends = (log: DomMutationRecord[]): string[] =>
  log
    .map((entry) => {
      if (entry.op !== "appendChild") return null;
      if ((entry.container === "lh-compare-a" || entry.container === "lh-compare-b") && entry.childTag === "OPTION" && entry.childValue !== "") {
        return `${entry.container}:OPTION=${entry.childValue}`;
      }
      if (entry.container === "lh-compare" && entry.childClass.split(" ").includes("lh-compare-side")) {
        return `${entry.container}:.lh-compare-side`;
      }
      return null;
    })
    .filter((label): label is string => label !== null);

const waitUntil = async (predicate: () => boolean, timeoutMs = 2000): Promise<boolean> => {
  const start = Date.now();
  for (;;) {
    if (predicate()) return true;
    if (Date.now() - start > timeoutMs) return false;
    await Bun.sleep(5);
  }
};

/** Complete both streams for the selected run and render one comparison
 * from the ACTUAL option values, through real change events. */
async function renderComparison(probe: Probe, harness: UiHarness): Promise<void> {
  probe.identityTransform = null;
  harness.element("lh-identity-load-more").click();
  expect(await waitComplete(harness)).toBe(true);
  const values = optionValues(harness);
  selectPair(harness, values[0] ?? "", values[values.length - 1] ?? "");
  harness.element("lh-compare-apply").click();
  await Bun.sleep(5);
}

describe("ui compare wiring: retirement, selection owner and comparison scope", () => {
  test("c1 (P1): selecting another run retires the rendered comparison immediately", async () => {
    const probe = makeProbe({ runs: [RUN, RUN_B] });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    // the run switch retires the comparison synchronously — before run
    // B's streams have answered anything
    harness.clickRunInspect(1);
    expect(compareSides(harness)).toEqual([]);
    await Bun.sleep(5);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c2 (F1/E1/P2a): B's exact inspect request fails; the held rev-112 bindings request of A is still active at handoff and its late settlement restores nothing", async () => {
    // round F1: the INDEPENDENTLY REPRODUCED scenario — render run A on
    // the genuine revision-107 prefix, apply another inspect of A at the
    // full-fixture revision 112, hold exactly the rev-112
    // execution-bindings GET, let the rev-112 identity response settle,
    // select B (whose exact inspect request fails), then release the
    // individually identified A bindings request. The real transport
    // semantics are preserved: the probe never fabricates the response
    // path, the held request keeps its transport AbortSignal, and the
    // abort state plus the served revision pin are recorded as evidence.
    const nullState = apply(lifecycleCompareNullResultCommands());
    const probe = makeProbe({
      runs: [RUN, RUN_B],
      terminalRuns: [
        { revision: nullState.revision },
        { revision: REVISION, status: "succeeded", boundary: { kind: "succeeded" } },
      ],
      // round-F refinement (production GO): each revision serves the
      // GENUINE reducer-projected records — 107: the active null-result
      // prefix (execution 13 evaluating, result null); 112: the succeeded
      // full projection (execution 13 evaluated, outcome accepted)
      recordsByRevision: [
        {
          identity: projectPipelineV2IdentityPage(nullState, { after: 0, limit: 200, revision: nullState.revision }).records as unknown[],
          bindings: projectPipelineV2ExecutionBindings(nullState, { after: 0, limit: 200 }).records as unknown[],
          revision: nullState.revision,
        },
        {
          identity: identityRecords,
          bindings: bindingRecords,
          revision: REVISION,
        },
      ],
    });
    // the FAILED INSPECT ITSELF is the trigger — a failed inspect never
    // reaches the stream phase, so no identity/bindings request of B may
    // exist, and the late A settlement must restore nothing
    probe.failInspectRun = RUN_B;
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    // the independent DOM-repopulation observation starts here; everything
    // before the handoff is sliced away at the handoff instant
    const appends = observeCompareAppends(harness);

    // ARM the hold for A's rev-112 bindings request, THEN trigger the
    // second inspect of A: the pin moves 107 -> 112 and both streams
    // restart at the new pin. Exactly ONE identifiable outstanding S5
    // request of A exists, with its own start/release/completion record.
    const hold = probe.holdBindings(RUN);
    harness.click("inspect-selected");
    expect(await waitUntil(() => hold.record.path !== null)).toBe(true);
    expect(hold.record.path).toContain(`/runs/${RUN}/execution-bindings?`);
    expect(hold.record.path).toContain(`revision=${REVISION}`);
    expect(hold.record.revisionAtRequest).toBe(REVISION);
    expect(hold.record.startedAt).not.toBeNull();

    // the rev-112 identity response SETTLES while the bindings request is
    // held — proven through the response-side page record, never through
    // the request side alone
    expect(await waitUntil(() => probe.servedIdentityPages.some((page) => page.revision === REVISION))).toBe(true);

    // THE HANDOFF: select run B — its EXACT inspect GET fails. A small
    // separation guarantees the held request's start is STRICTLY before
    // the handoff instant (Date.now() has millisecond resolution, so an
    // unsleep'd capture could land in the same millisecond as the start).
    await Bun.sleep(2);
    const handoffAt = Date.now();
    harness.clickRunInspect(1);
    await Bun.sleep(10);

    // (a) the failed inspect is asserted through the real failure path
    expect(probe.servedInspects.some((entry) => entry.runId === RUN_B && entry.failed === true)).toBe(true);
    expect(harness.status()).toContain(`Run ${RUN_B} could not be inspected`);
    expect(harness.error()).toContain("binding: binding_not_found");

    // (b) NO identity/bindings request of B resulted from the failed
    // inspect — the streams are never reached
    expect(probe.servedIdentity.filter((entry) => entry.path.includes(`/runs/${RUN_B}/`))).toEqual([]);
    expect(probe.servedBindings.filter((entry) => entry.path.includes(`/runs/${RUN_B}/`))).toEqual([]);

    // (c) PRECONDITION FACT on the unchanged baseline: the individually
    // identified held A bindings request is STILL ACTIVE at handoff — the
    // failed inspect never touches the viewer, so the request keeps its
    // real transport AbortSignal, un-aborted and undelivered
    const signal = hold.record.signal;
    expect(signal).not.toBeNull();
    expect(signal?.aborted).toBe(false);
    expect(hold.record.deliveredAt).toBeNull();
    const bindingsActiveAtHandoff = signal !== null && signal.aborted === false && hold.record.deliveredAt === null;
    expect(bindingsActiveAtHandoff).toBe(true);

    // the surface at handoff, while the held A request is still
    // outstanding: the run switch has already retired the comparison
    const atHandoff = captureSurface(harness);
    const appendsAtHandoff = appends.length;

    // release the held request: the handle records the individual
    // release and the delivery of exactly that one request
    hold.release();
    expect(hold.record.releasedAt).not.toBeNull();
    await Bun.sleep(10);
    expect(hold.record.deliveredAt).not.toBeNull();

    // the late-delivery proof is THIS request ONLY — its own individual
    // start/release/completion record, never an aggregate count that could
    // be confused with a previously completed A request: it started before
    // the handoff and was delivered after it
    expect(hold.record.startedAt!).toBeLessThan(handoffAt);
    expect(hold.record.releasedAt!).toBeGreaterThanOrEqual(handoffAt);
    expect(hold.record.deliveredAt!).toBeGreaterThanOrEqual(handoffAt);

    // distinguish the delivery explicitly from the rendered surface: the
    // response WAS delivered to the real transport (deliveredAt above);
    // whether the consumer APPLIED it is observed through the ACTUAL DOM
    // repopulation (option and side-node append operations after the
    // handoff) — never inferred from a non-empty final DOM alone
    const repopulationAfterHandoff = repopulationAppends(appends.slice(appendsAtHandoff));
    const afterSettle = captureSurface(harness);
    const delivery = repopulationAfterHandoff.length > 0 ? "applied" : "dropped";

    // the contract: the late delivery into an already-retired comparison
    // is DROPPED — never applied, never resurrecting either selector's
    // options or value, the sides or Apply. One evidence-dense assertion
    // so every observation appears in the red diff.
    const retired = { optionsA: [] as string[], optionsB: [] as string[], selectA: "", selectB: "", sides: 0, applyDisabled: true };
    expect({ atHandoff, bindingsActiveAtHandoff, delivery, repopulationAfterHandoff, afterSettle }).toEqual({
      atHandoff: retired,
      bindingsActiveAtHandoff: true,
      delivery: "dropped",
      repopulationAfterHandoff: [],
      afterSettle: retired,
    });
    expect(probe.posts).toEqual([]);
  });

  test("c3 (P2b): the reload's bindings request actually consumes the failed command result, then recovery re-applies", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    // fail EVERY bindings request until the failure is actually applied
    // (the reload path may supersede its first request; the request-aware
    // plan makes the applied failure deterministic)
    probe.failBindings = true;
    harness.element("lh-reload").click();
    expect(await waitStatus(harness, "bindings stream: orchestrator: run_not_found")).toBe(true);
    probe.failBindings = false;
    // consumption proof: the failure was served to a real bindings request
    expect(probe.servedBindings.length).toBeGreaterThanOrEqual(1);
    expect(compareSides(harness)).toEqual([]);
    // recovery happens only through the explicit reload + a new Apply
    harness.element("lh-reload").click();
    expect(await waitComplete(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
    const values = optionValues(harness);
    selectPair(harness, values[0] ?? "", values[values.length - 1] ?? "");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    expect(compareSides(harness).length).toBe(2);
  });

  test("c4 (P3): a stale answer during the real restart proves the automatic restart at the same pin and clears the comparison", async () => {
    const probe = makeProbe({ terminalRuns: [{ revision: REVISION }, { revision: REVISION + 1, status: "running" }] });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    // the applied inspect moves the pin; the FIRST identity request of
    // the restart receives the stale answer, and the consumer must
    // restart automatically at the SAME (new) pin
    probe.staleNext = true;
    harness.click("inspect-selected");
    await Bun.sleep(5);
    const restartGets = probe.gets.filter((path) => path.endsWith(`/identity?after=0&revision=${REVISION + 1}&limit=100`));
    // three consumers request the restart; at least one automatic
    // restart re-issues the identical request at the same pin
    expect(restartGets.length).toBeGreaterThanOrEqual(4);
    // the streams complete under the new pin and the applied comparison
    // did not survive the restart
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c5 (P4): a revision change invalidates the comparison until a new Apply", async () => {
    const probe = makeProbe({ terminalRuns: [{ revision: REVISION }, { revision: REVISION + 1, status: "running" }] });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    harness.click("inspect-selected");
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c6 (P5): the replacement stream is a real partial page at the new revision, never a stale answer", async () => {
    const probe = makeProbe({
      terminalRuns: [{ revision: REVISION }, { revision: REVISION + 1, status: "running" }],
      incompleteFrom: REVISION + 1,
    });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    // the restart serves only the first identity page: the streams are
    // incomplete and the comparison must show no sides
    harness.click("inspect-selected");
    await Bun.sleep(5);
    // the served identity pages at the new revision are REAL 200 partial
    // pages (actual partial status, never a stale_page refusal)
    const newRevisionGets = probe.servedIdentity.filter((entry) => entry.path.includes(`revision=${REVISION + 1}`));
    expect(newRevisionGets.length).toBeGreaterThanOrEqual(3);
    expect(newRevisionGets.every((entry) => entry.status === 200)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
    expect(lhStatus(harness)).toBe("Waiting for more stream pages.");
  });

  test("c7 (P6): the explicit reload retires the rendered comparison", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    harness.element("lh-reload").click();
    await Bun.sleep(5);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c8 (P7): an applied inspect at the unchanged revision preserves the comparison", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    harness.click("inspect-selected");
    await Bun.sleep(5);
    expect(compareSides(harness).length).toBe(2);
  });

  test("c9 (§4.4): a load-more on an exhausted stream issues zero GETs and preserves the comparison", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    const before = probe.gets.length;
    harness.element("lh-identity-load-more").click();
    await Bun.sleep(5);
    harness.element("lh-bindings-load-more").click();
    await Bun.sleep(5);
    expect(probe.gets.length).toBe(before);
    expect(compareSides(harness).length).toBe(2);
  });

  test("c10a: the options are iteration-pair keys, never bare generation keys", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    expect(optionValues(harness)).toEqual(["g1i1", "g1i2", "g2i1"]);
  });

  test("c10b: selecting the same pair on both sides shows the feedback and keeps Apply disabled BEFORE any Apply click", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    const values = optionValues(harness);
    // drafts are set through real change events; the feedback and the
    // disabled state are asserted BEFORE the Apply click (the fake DOM's
    // click() ignores `disabled`, so the app itself must guard)
    selectPair(harness, values[0] ?? "", values[0] ?? "");
    await Bun.sleep(5);
    expect(feedbackLine(harness, "Select two different iterations.")).toBe(true);
    expect(applyDisabled(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c10c: the mixed-template document is delivered on real requests, consumed, and refused before any Apply", async () => {
    const mixedTemplate = (doc: Record<string, unknown>): Record<string, unknown> => {
      const records = doc.records as Record<string, unknown>[];
      const generation = records.find((record) => record.record === "generation" && record.index === 2) as { template_id: string };
      generation.template_id = "staging";
      return doc;
    };
    const probe = makeProbe({});
    probe.identityTransform = mixedTemplate;
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    // consumption proof: the transform was applied to real served pages
    expect(probe.transformedServed()).toBeGreaterThanOrEqual(1);
    const values = optionValues(harness);
    selectPair(harness, values[0] ?? "", values[values.length - 1] ?? "");
    await Bun.sleep(5);
    // the cross-template refusal is visible BEFORE any Apply click
    expect(feedbackLine(harness, "different templates")).toBe(true);
    expect(applyDisabled(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c10d: after pagination completes, Apply stays disabled until a valid distinct same-template pair is selected", async () => {
    const probe = makeProbe({ incompleteFrom: REVISION });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    // partial streams: no usable options, no enabled Apply, no sides
    expect(optionValues(harness)).toEqual([]);
    expect(applyDisabled(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
    // the explicit continuation completes both streams
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    expect(optionValues(harness)).toEqual(["g1i1", "g1i2", "g2i1"]);
    // completeness alone does not enable Apply — the operator must
    // select a valid distinct same-template pair first
    expect(applyDisabled(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
    selectPair(harness, "g1i1", "g2i1");
    await Bun.sleep(5);
    expect(applyDisabled(harness)).toBe(false);
    // the explicit Apply of the valid pair renders the sides
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    expect(compareSides(harness).length).toBe(2);
  });

  test("c10e (pair g1i1 vs g2i1): each side carries exactly its own iteration's execution indexes, tasks and decision outcomes", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g1i1", "g2i1");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 2", "iteration 1");
    expect(sideA).not.toBeNull();
    expect(sideB).not.toBeNull();
    // exact execution-index membership
    expect(executionIndexesOf(sideA)).toEqual([2, 3, 4, 5]);
    expect(executionIndexesOf(sideB)).toEqual([11, 12, 13]);
    // task and decision ownership by execution index
    expect(sideHas(sideA, "execution 2", "task-1 r1")).toBe(true);
    expect(sideHas(sideA, "execution 4", "changes_requested")).toBe(true);
    expect(sideHas(sideA, "grant", "+1")).toBe(true);
    expect(sideHas(sideB, "execution 11", "task-1 r2")).toBe(true);
    expect(sideHas(sideB, "execution 13", "accepted")).toBe(true);
    // opposite-side exclusions
    expect(sideLacks(sideA, "execution 6")).toBe(true);
    expect(sideLacks(sideA, "execution 9")).toBe(true);
    expect(sideLacks(sideA, "execution 11")).toBe(true);
    expect(sideLacks(sideA, "task-1 r2")).toBe(true);
    expect(sideLacks(sideA, "accepted")).toBe(true);
    expect(sideLacks(sideB, "execution 2")).toBe(true);
    expect(sideLacks(sideB, "execution 5")).toBe(true);
    expect(sideLacks(sideB, "task-1 r1")).toBe(true);
    expect(sideLacks(sideB, "changes_requested")).toBe(true);
    expect(sideLacks(sideB, "grant")).toBe(true);
    expect(compareSideEls(harness)).toHaveLength(2);
  });

  test("c11: the reversed pair renders each iteration's content under its own side", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g2i1", "g1i1");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    const sideA = sideFor(harness, "Side A", "Generation 2", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 1", "iteration 1");
    expect(sideA).not.toBeNull();
    expect(sideB).not.toBeNull();
    expect(executionIndexesOf(sideA)).toEqual([11, 12, 13]);
    expect(executionIndexesOf(sideB)).toEqual([2, 3, 4, 5]);
    expect(sideHas(sideA, "execution 11", "task-1 r2")).toBe(true);
    expect(sideHas(sideA, "execution 13", "accepted")).toBe(true);
    expect(sideHas(sideB, "execution 2", "task-1 r1")).toBe(true);
    expect(sideHas(sideB, "execution 4", "changes_requested")).toBe(true);
    expect(sideLacks(sideA, "execution 2")).toBe(true);
    expect(sideLacks(sideB, "execution 11")).toBe(true);
    expect(compareSideEls(harness)).toHaveLength(2);
  });

  test("c12 (pair g1i1 vs g1i2): repeated task identity and repeated decision outcome stay distinguishable by execution index", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g1i1", "g1i2");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 1", "iteration 2");
    expect(sideA).not.toBeNull();
    expect(sideB).not.toBeNull();
    // exact execution-index membership: both iterations delivered the
    // SAME task identity (task-1 r1) and the SAME decision outcome
    // (changes_requested) — only the execution indexes distinguish them
    expect(executionIndexesOf(sideA)).toEqual([2, 3, 4, 5]);
    expect(executionIndexesOf(sideB)).toEqual([6, 7, 8, 9]);
    expect(sideHas(sideA, "execution 2", "task-1 r1")).toBe(true);
    expect(sideHas(sideA, "execution 4", "changes_requested")).toBe(true);
    expect(sideHas(sideB, "execution 6", "task-1 r1")).toBe(true);
    expect(sideHas(sideB, "execution 8", "changes_requested")).toBe(true);
    // the grant belongs to iteration 1 only
    expect(sideHas(sideA, "grant", "+1")).toBe(true);
    expect(sideLacks(sideB, "grant")).toBe(true);
    // opposite-side exclusions
    expect(sideLacks(sideA, "execution 6")).toBe(true);
    expect(sideLacks(sideA, "execution 8")).toBe(true);
    expect(sideLacks(sideB, "execution 2")).toBe(true);
    expect(sideLacks(sideB, "execution 4")).toBe(true);
    expect(compareSideEls(harness)).toHaveLength(2);
  });

  test("c13 (P1, run-change reset): the run switch retires the rendered comparison immediately", async () => {
    const probe = makeProbe({ runs: [RUN, RUN_B] });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    harness.clickRunInspect(1);
    expect(compareSides(harness)).toEqual([]);
    // drain the new run's in-flight fetches before the harness is torn
    // down (no settlement may fire after the test ends)
    await Bun.sleep(10);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c14 (P8/E4, A→B→A reset/retention): returning to the original run does not restore the destroyed applied selection", async () => {
    const probe = makeProbe({ runs: [RUN, RUN_B] });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    harness.clickRunInspect(1);
    await Bun.sleep(5);
    // returning to the original run must NOT restore the applied
    // comparison: the disposal destroyed the selection (retention
    // prohibition), so the selectors come back empty and Apply stays
    // disabled until a new explicit selection
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
    expect(harness.element("lh-compare-a").value).toBe("");
    expect(harness.element("lh-compare-b").value).toBe("");
    expect(applyDisabled(harness)).toBe(true);
    // only an explicit new Apply brings the sides back
    const values = optionValues(harness);
    selectPair(harness, values[0] ?? "", values[values.length - 1] ?? "");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    expect(compareSides(harness).length).toBe(2);
  });

  test("c15: unchanged-revision drafts survive re-renders and are consumed only by an explicit Apply", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    // set drafts through real change events WITHOUT applying
    selectPair(harness, "g1i2", "g2i1");
    await Bun.sleep(5);
    expect(compareSides(harness)).toEqual([]);
    // an applied inspect at the unchanged revision re-renders the
    // surface: the drafts must survive it (P7 + §2.2 draft persistence)
    harness.click("inspect-selected");
    await Bun.sleep(5);
    expect(compareSides(harness)).toEqual([]);
    expect(harness.element("lh-compare-a").value).toBe("g1i2");
    expect(harness.element("lh-compare-b").value).toBe("g2i1");
    // the explicit Apply consumes the drafts and renders the sides
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    expect(compareSides(harness).length).toBe(2);
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 2");
    const sideB = sideFor(harness, "Side B", "Generation 2", "iteration 1");
    expect(sideA).not.toBeNull();
    expect(sideB).not.toBeNull();
  });

  test("c16 (D4): the decision child id of the compared iteration renders on its own side only", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g1i1", "g2i1");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 2", "iteration 1");
    expect(sideA).not.toBeNull();
    expect(sideB).not.toBeNull();
    // decision #4 of iteration 1 carries the active-constraint child id
    // HC1; it renders on side A and never on side B
    expect(sideHas(sideA, "HC1")).toBe(true);
    expect(sideLacks(sideB, "HC1")).toBe(true);
  });

  test("c17 (E3): a decision execution with a null result records no outcome on its side", async () => {
    // producer-coherent records — NO forgery, NO identityTransform: the
    // truncation prefix ends at the last start_decision_execution, so
    // decision #13 (gen2/it1) is genuinely still evaluating with a null
    // durable result, exactly as the producer would have it at rev 107
    const nullState = apply(lifecycleCompareNullResultCommands());
    const probe = makeProbe({
      inspect: { revision: nullState.revision },
      records: {
        identity: projectPipelineV2IdentityPage(nullState, { after: 0, limit: 200, revision: nullState.revision }).records as unknown[],
        bindings: projectPipelineV2ExecutionBindings(nullState, { after: 0, limit: 200 }).records as unknown[],
        revision: nullState.revision,
      },
    });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g1i1", "g2i1");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 2", "iteration 1");
    expect(sideA).not.toBeNull();
    expect(sideB).not.toBeNull();
    // side B genuinely carries the null-result decision execution 13: it
    // is represented by its execution index and POSITIVELY reports the
    // absence of a recorded outcome ("no recorded outcome", r2.1 §6.2) —
    // and never invents one (the full lifecycle's "accepted" is absent)
    expect(sideHas(sideB, "execution 13")).toBe(true);
    expect(sideB?.lines.some((line) => line.includes("no recorded outcome"))).toBe(true);
    expect(sideLacks(sideB, "accepted")).toBe(true);
    // side A's own decision outcome is untouched by side B's null result
    expect(sideHas(sideA, "changes_requested")).toBe(true);
  });

  test("c18 (E3): the open iteration renders truthfully open, the closed one carries its grant closure", async () => {
    // the full fixture is a TERMINAL-SUCCESS run whose gen2/it1 iteration
    // stayed open — the inspect document is coherent with that state
    // (r2 §5: an open iteration at a terminal renders "open" truthfully
    // and is never shown as closed)
    const probe = makeProbe({
      inspect: { revision: REVISION, status: "succeeded", boundary: { kind: "succeeded" } },
    });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g1i1", "g2i1");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    // consumption proof: the terminal-success inspect was actually served
    expect(probe.servedInspects.some((entry) => entry.runId === RUN && entry.status === 200 && entry.failed === false)).toBe(true);
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 2", "iteration 1");
    expect(sideA).not.toBeNull();
    expect(sideB).not.toBeNull();
    // side A's iteration was closed by the grant: its closure positively
    // carries the grant attribution (exactly one matching grant, §4.4 C5)
    expect(sideA?.lines.some((line) => line.startsWith("closed") && line.includes("grant"))).toBe(true);
    // side B's iteration is open at this terminal run: it renders the
    // truthful closure "open" positively — never presented as closed by a
    // reason (the closure-reason blacklist is gone; "open" is asserted as
    // the rendered closure token, not by the absence of a reason)
    expect(sideB?.lines.some((line) => line.endsWith("open"))).toBe(true);
  });

  test("c19 (F3/E4): the viewer dispose contract — viewer-state disposal, outstanding-request invalidation and absence of state resurrection (the shipped reset() is NOT a refusal)", async () => {
    // COVERAGE STATEMENT (round F3, exact): this case pins exactly three
    // shipped facts of createLifecycleHistoryViewer — viewer-state
    // disposal, invalidation of outstanding requests, and the absence of
    // state resurrection after dispose. It does NOT claim exactly one
    // publication across the whole scenario, and it does NOT claim that
    // reset() is refused after dispose: the shipped reset() carries no
    // disposed guard — it invalidates, destroys the (already null) state
    // and publishes null a SECOND time, which is pinned here as the exact
    // shipped behavior. Retirement of the selection when the viewer is
    // disposed in the production app flow remains an explicit production
    // integration obligation under I5; the run-change retention pin stays
    // in c14 unchanged.
    // dispose coverage through the EXISTING exported interface (the booted
    // viewer instance is module-internal): a second viewer is constructed
    // from the same factories with BOTH streams held, driven to a loaded
    // state, then disposed
    let identityCalls = 0;
    let bindingsCalls = 0;
    let releaseIdentity: () => void = () => {};
    let releaseBindings: () => void = () => {};
    const published: (unknown | null)[] = [];
    const hold = (which: "identity" | "bindings"): Promise<unknown> =>
      new Promise((resolve) => {
        const release = () => resolve({ ok: false, failure: { layer: "transport", reason: "network_error" } });
        if (which === "identity") {
          identityCalls += 1;
          releaseIdentity = release;
        } else {
          bindingsCalls += 1;
          releaseBindings = release;
        }
      });
    const viewer = createLifecycleHistoryViewer({
      identityTransport: createIdentityTransport({
        fetchIdentity: async () => hold("identity"),
        onStarted: () => {},
        onSettled: () => {},
      }),
      bindingsTransport: createExecutionBindingsTransport({
        fetchBindings: async () => hold("bindings"),
        onStarted: () => {},
        onSettled: () => {},
      }),
      onState: (state) => {
        published.push(state);
      },
    });

    // drive to a loaded (non-null) state with BOTH streams outstanding
    viewer.inspectApplied({ kind: "run", runId: RUN, revision: 1 });
    await Bun.sleep(5);
    expect(viewer.currentState()).not.toBeNull();
    expect(identityCalls).toBe(1);
    expect(bindingsCalls).toBe(1);
    const callsBeforeDispose = { identity: identityCalls, bindings: bindingsCalls };
    const publicationsBeforeDispose = published.length;

    // dispose publishes EXACTLY ONE null and destroys the state
    viewer.dispose();
    expect(viewer.currentState()).toBeNull();
    expect(published.length).toBe(publicationsBeforeDispose + 1);
    expect(published[published.length - 1]).toBeNull();
    const publicationsAfterDispose = published.length;

    // the GUARDED entry points are refused after dispose: no publication,
    // no state change, no new requests
    viewer.loadMoreIdentity();
    viewer.loadMoreBindings();
    viewer.reload();
    viewer.inspectApplied({ kind: "run", runId: RUN, revision: 2 });
    expect(published.length).toBe(publicationsAfterDispose);
    expect(viewer.currentState()).toBeNull();
    expect(identityCalls).toBe(callsBeforeDispose.identity);
    expect(bindingsCalls).toBe(callsBeforeDispose.bindings);

    // the shipped reset() is NOT refused after dispose: it invalidates,
    // destroys the (already null) state and publishes null a SECOND time —
    // pinned exactly as shipped, never described as a refusal
    viewer.reset();
    expect(published.length).toBe(publicationsAfterDispose + 1);
    expect(published[published.length - 1]).toBeNull();
    expect(viewer.currentState()).toBeNull();

    // the outstanding held requests were dropped by the dispose invalidate:
    // releasing them after dispose never resurrects the state and never
    // publishes anything
    releaseIdentity();
    releaseBindings();
    await Bun.sleep(5);
    expect(viewer.currentState()).toBeNull();
    expect(published.length).toBe(publicationsAfterDispose + 1);
    expect(published[published.length - 1]).toBeNull();
    expect(identityCalls).toBe(callsBeforeDispose.identity);
    expect(bindingsCalls).toBe(callsBeforeDispose.bindings);
  });

  test("c20 (F2): the identity continuation reaches Streams complete — the served page carries the REQUESTED after cursor (the fixture-side repair; the production cursor validation stays unchanged)", async () => {
    // round F2 regression: the Round-E fixture rewrite had hardcoded
    // `after: 0` on the served continuation page, while the unchanged
    // production `acceptStreamPage` requires `page.after === requestedAfter`
    // (a mismatch is a `stale_page` refusal). The fixture now serves the
    // REQUESTED cursor with `next_after: null` preserved. This case is the
    // independently reachable positive check of the cursor contract
    // itself — request-side GET AND response-side served-page record —
    // plus completion through the real transport. It deliberately asserts
    // NOTHING about partial-stream options, so c10d's earlier comparison
    // red (the baseline renders options mid-pagination) stays untouched.
    const probe = makeProbe({ incompleteFrom: REVISION });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    // the first identity page is partial: exactly 20 records, cursor 20
    harness.element("lh-identity-load-more").click();
    // request side: the continuation GET carries after=20 at the current pin
    expect(
      await waitUntil(() => probe.gets.some((path) => path.includes(`/identity?after=20&revision=${REVISION}`))),
    ).toBe(true);
    // response side: the served continuation page carries the REQUESTED
    // cursor — the exact document the consumer receives
    expect(await waitUntil(() => probe.servedIdentityPages.some((page) => page.after === 20))).toBe(true);
    const continuationPages = probe.servedIdentityPages.filter((page) => page.after === 20);
    expect(continuationPages.length).toBeGreaterThanOrEqual(1);
    expect(continuationPages[0]!.revision).toBe(REVISION);
    expect(continuationPages[0]!.recordCount).toBe(identityRecords.length - 20);
    expect(continuationPages[0]!.nextAfter).toBeNull();
    // the unchanged production cursor validation ACCEPTS it: the identity
    // stream completes and the lifecycle section reports full completion
    expect(await waitComplete(harness)).toBe(true);
  });
});

/**
 * The corrective-round-1 wiring battery (reviewer C1–C4): draft lifetime
 * and retirement (C1), the incomplete-basis presentation gate (C2), the
 * model-owned ordered execution projection in the DOM (C3) and the draft
 * feedback contract (C4). Every case drives the REAL app.js under the
 * fake DOM through real change events and real request-aware probes.
 */
describe("ui compare wiring: corrective round 1 (C1–C4)", () => {
  /** The exact execution-index sequence of one side, parsed from its
   * rendered lines WITHOUT sorting — the rendered order itself is the
   * assertion (C3-B). */
  const executionIndexesInOrder = (side: CompareSide | null): number[] => {
    if (side === null) return [];
    return side.lines
      .filter((line) => line.startsWith("execution "))
      .map((line) => Number((/^execution (\d+)/.exec(line) ?? [])[1]))
      .filter((value) => Number.isInteger(value));
  };

  test("c21 (C1): unapplied drafts do not survive a run switch — B's completed streams restore nothing", async () => {
    const probe = makeProbe({ runs: [RUN, RUN_B] });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    // drafts staged WITHOUT any Apply
    selectPair(harness, "g1i2", "g2i1");
    await Bun.sleep(5);
    expect(harness.element("lh-compare-a").value).toBe("g1i2");
    // the run switch drops the drafts with the selection
    harness.clickRunInspect(1);
    await Bun.sleep(5);
    // run B's streams complete on their own initial GETs
    expect(await waitComplete(harness)).toBe(true);
    expect(harness.element("lh-compare-a").value).toBe("");
    expect(harness.element("lh-compare-b").value).toBe("");
    expect(applyDisabled(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c22 (C1): unapplied drafts do not survive a revision change of the same run", async () => {
    const nullState = apply(lifecycleCompareNullResultCommands());
    const probe = makeProbe({
      terminalRuns: [{ revision: nullState.revision }, { revision: REVISION }],
      recordsByRevision: [
        {
          revision: nullState.revision,
          identity: projectPipelineV2IdentityPage(nullState, { after: 0, limit: 200, revision: nullState.revision }).records as unknown[],
          bindings: projectPipelineV2ExecutionBindings(nullState, { after: 0, limit: 200 }).records as unknown[],
        },
        {
          revision: REVISION,
          identity: identityRecords,
          bindings: bindingRecords,
        },
      ],
    });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g1i2", "g2i1");
    await Bun.sleep(5);
    expect(harness.element("lh-compare-a").value).toBe("g1i2");
    // the second applied inspect moves the pin to revision 112: the
    // drafts staged at revision 107 must not survive it (the wait for
    // the new pin is explicit — the stale "Streams complete." status of
    // the old pin must never satisfy the completion wait)
    harness.click("inspect-selected");
    expect(
      await waitUntil(() => lhSectionText(harness).some((line) => line.includes("revision 112"))),
    ).toBe(true);
    expect(await waitComplete(harness)).toBe(true);
    expect(harness.element("lh-compare-a").value).toBe("");
    expect(harness.element("lh-compare-b").value).toBe("");
    expect(applyDisabled(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c23 (C1): unapplied drafts do not survive an explicit history reload", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g1i2", "g2i1");
    await Bun.sleep(5);
    expect(harness.element("lh-compare-a").value).toBe("g1i2");
    harness.element("lh-reload").click();
    expect(await waitComplete(harness)).toBe(true);
    expect(harness.element("lh-compare-a").value).toBe("");
    expect(harness.element("lh-compare-b").value).toBe("");
    expect(applyDisabled(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c24 (C1): an applied comparison plus later drafts are fully dropped by the production reset path and never restored", async () => {
    const probe = makeProbe({ runs: [RUN, RUN_B] });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    // draft selection AFTER the applied comparison (the exact C1
    // scenario 4 shape)
    selectPair(harness, "g1i2", "g2i1");
    await Bun.sleep(5);
    // the production reset path: the run switch fires the viewer's
    // reset() (publishing null through renderLifecycleHistory) AND the
    // run-change DOM reset — both must retire the selection AND the
    // drafts
    harness.clickRunInspect(1);
    expect(compareSides(harness)).toEqual([]);
    // explicit consumption evidence for RUN_B BEFORE any settled
    // assertion: RUN_B's inspect was actually served and both of its
    // stream responses were actually handed to a fetch caller — the
    // previous run's retained "Streams complete." status can never
    // satisfy the completion wait ahead of RUN_B's own settlement
    expect(
      await waitUntil(() => probe.servedInspects.some((entry) => entry.runId === RUN_B && entry.failed === false)),
    ).toBe(true);
    expect(
      await waitUntil(() => probe.servedIdentity.some((entry) => entry.path.includes(`/runs/${RUN_B}/identity?`))),
    ).toBe(true);
    expect(
      await waitUntil(() => probe.servedBindings.some((entry) => entry.path.includes(`/runs/${RUN_B}/execution-bindings?`))),
    ).toBe(true);
    expect(await waitComplete(harness)).toBe(true);
    expect(harness.element("lh-compare-a").value).toBe("");
    expect(harness.element("lh-compare-b").value).toBe("");
    expect(applyDisabled(harness)).toBe(true);
    // returning to the original run restores nothing either (the same
    // explicit consumption evidence for RUN's fresh inspect and its
    // fresh initial stream GETs precedes the settled assertions)
    // D2a: the first A inspect already produced three identity responses
    // across the three identity consumers (S5/S6/S7), so ABSOLUTE counts
    // cannot prove fresh consumption — the pre-switch counters are
    // captured and the fresh proof requires STRICTLY more
    const inspectsBeforeReturn = probe.servedInspects.filter((entry) => entry.runId === RUN && entry.failed === false).length;
    const identityBeforeReturn = probe.servedIdentity.filter((entry) => entry.path.includes(`/runs/${RUN}/identity?`)).length;
    const bindingsBeforeReturn = probe.servedBindings.filter((entry) => entry.path.includes(`/runs/${RUN}/execution-bindings?`)).length;
    harness.clickRunInspect(0);
    expect(
      await waitUntil(
        () => probe.servedInspects.filter((entry) => entry.runId === RUN && entry.failed === false).length > inspectsBeforeReturn,
      ),
    ).toBe(true);
    expect(
      await waitUntil(() => probe.servedIdentity.filter((entry) => entry.path.includes(`/runs/${RUN}/identity?`)).length > identityBeforeReturn),
    ).toBe(true);
    expect(
      await waitUntil(
        () => probe.servedBindings.filter((entry) => entry.path.includes(`/runs/${RUN}/execution-bindings?`)).length > bindingsBeforeReturn,
      ),
    ).toBe(true);
    // the settled S5 lifecycle stream: the completion wait only runs
    // after the fresh consumption evidence, so the retained status of
    // the previous pin can never satisfy it
    expect(await waitComplete(harness)).toBe(true);
    // the exact three pair options, asserted BEFORE the settled
    // retirement assertions — the fresh derivation rebuilt the compare
    // surface from the returning run's own complete streams
    expect(optionValues(harness)).toEqual(["g1i1", "g1i2", "g2i1"]);
    expect(optionValuesOf(harness, "lh-compare-b")).toEqual(["g1i1", "g1i2", "g2i1"]);
    expect(harness.element("lh-compare-a").value).toBe("");
    expect(harness.element("lh-compare-b").value).toBe("");
    expect(applyDisabled(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c25 (C2 guard): an incomplete snapshot never renders comparison content and the completion restores the full flow", async () => {
    // green-before GUARD pin: the C2 presentation gate must keep the
    // mid-pagination window free of any comparison content (no sides,
    // no execution lines, no decision outcomes) while the stored
    // selection is never retired by an incomplete render — the
    // completion at the same pin restores the options and the full flow
    // without any invalidation trigger. (The direct refusal of an
    // incomplete basis is pinned at the model level, C2-1/C2-2.)
    const probe = makeProbe({ incompleteFrom: REVISION });
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    // the mid-pagination window: identity page 1 merged, bindings
    // complete — an honestly incomplete snapshot at the live pin
    expect(lhStatus(harness)).toBe("Waiting for more stream pages.");
    expect(compareSides(harness)).toEqual([]);
    expect(lhSectionText(harness).some((line) => /^execution \d+/.test(line) && line.includes("decision "))).toBe(false);
    expect(applyDisabled(harness)).toBe(true);
    // the explicit continuation completes both streams at the same pin
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    expect(optionValues(harness)).toEqual(["g1i1", "g1i2", "g2i1"]);
    // the full flow is restored: a valid pair applies and renders both
    // sides without any second inspect or reload
    selectPair(harness, "g1i1", "g2i1");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    expect(compareSides(harness).length).toBe(2);
  });

  test("c26 (C1 §1.3): a complete but unusable derivation retires the stored comparison — recovery never resurrects it", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    // a duplicated execution record makes the completed derivation
    // unusable (typed integrity error on complete streams)
    probe.identityTransform = (doc: Record<string, unknown>): Record<string, unknown> => {
      const records = doc.records as Record<string, unknown>[];
      const execution = records.find((record) => record.record === "execution_agent" && record.index === 2)!;
      records.push(JSON.parse(JSON.stringify(execution)));
      return doc;
    };
    harness.element("lh-reload").click();
    expect(
      await waitUntil(() => lhSectionText(harness).some((line) => line.includes("contract: duplicate_execution"))),
    ).toBe(true);
    expect(compareSides(harness)).toEqual([]);
    // the honest recovery: a clean reload must NOT resurrect the
    // destroyed selection — the unusable derivation retired it
    probe.identityTransform = null;
    harness.element("lh-reload").click();
    expect(await waitComplete(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
    expect(harness.element("lh-compare-a").value).toBe("");
    expect(applyDisabled(harness)).toBe(true);
  });

  test("c27 (C4): a one-sided draft is never advertised as ready", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    // only side A is selected; side B stays empty
    harness.element("lh-compare-a").value = "g1i1";
    harness.element("lh-compare-a").dispatch("change");
    await Bun.sleep(5);
    expect(feedbackLine(harness, "Ready to compare. Press Apply.")).toBe(false);
    expect(applyDisabled(harness)).toBe(true);
    expect(compareSides(harness)).toEqual([]);
  });

  test("c28 (C4): the same-pair refusal is presented above the PRESERVED applied sides", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    // change the drafts to the same iteration on both sides
    selectPair(harness, "g1i1", "g1i1");
    await Bun.sleep(5);
    expect(feedbackLine(harness, "Select two different iterations.")).toBe(true);
    expect(applyDisabled(harness)).toBe(true);
    // the last valid applied sides are preserved while editing drafts
    expect(compareSides(harness).length).toBe(2);
    // and the invalid draft never replaces the applied comparison
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    expect(compareSides(harness).length).toBe(2);
  });

  test("c29 (C4): the cross-template refusal is presented above the PRESERVED applied sides", async () => {
    // the mixed-template document makes generation 2 carry another
    // template, so a valid same-template pair exists (g1i1 vs g1i2)
    // while the later draft pair g1i1 vs g2i1 is genuinely cross-template
    const mixedTemplate = (doc: Record<string, unknown>): Record<string, unknown> => {
      const records = doc.records as Record<string, unknown>[];
      const generation = records.find((record) => record.record === "generation" && record.index === 2) as { template_id: string };
      generation.template_id = "staging";
      return doc;
    };
    const probe = makeProbe({});
    probe.identityTransform = mixedTemplate;
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g1i1", "g1i2");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    expect(compareSides(harness).length).toBe(2);
    // change the drafts to the cross-template pair
    selectPair(harness, "g1i1", "g2i1");
    await Bun.sleep(5);
    expect(feedbackLine(harness, "different templates")).toBe(true);
    expect(applyDisabled(harness)).toBe(true);
    expect(compareSides(harness).length).toBe(2);
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    expect(compareSides(harness).length).toBe(2);
  });

  test("c30 (C3-B): the rendered execution order is the ascending model projection, asserted WITHOUT sorting", async () => {
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g1i1", "g2i1");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 2", "iteration 1");
    expect(executionIndexesInOrder(sideA)).toEqual([2, 3, 4, 5]);
    expect(executionIndexesInOrder(sideB)).toEqual([11, 12, 13]);
    // the second pair's sides as well
    selectPair(harness, "g1i1", "g1i2");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    const sideA2 = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB2 = sideFor(harness, "Side B", "Generation 1", "iteration 2");
    expect(executionIndexesInOrder(sideA2)).toEqual([2, 3, 4, 5]);
    expect(executionIndexesInOrder(sideB2)).toEqual([6, 7, 8, 9]);
  });

  test("c31 (C3): the rendered sides agree with the model projection exactly (single ownership)", async () => {
    interface ProjectionEntry {
      readonly executionIndex: number;
      readonly task: { readonly taskId: string; readonly taskRevision: number } | null;
      readonly decision: { readonly outcome: string | null } | null;
      readonly childIds: readonly string[];
    }
    let merged = createLifecycleHistoryState(RUN, REVISION);
    merged = applyBindingsPage(
      merged,
      parseExecutionBindingsDocument(
        { schema_version: 1, kind: "execution_bindings", run_id: RUN, revision: REVISION, after: 0, records: JSON.parse(JSON.stringify(bindingRecords)), next_after: null } as never,
        RUN,
      ),
      0,
    );
    merged = applyIdentityPage(
      merged,
      parseIdentityDocument(
        { schema_version: 1, kind: "identity", run_id: RUN, revision: REVISION, after: 0, records: JSON.parse(JSON.stringify(identityRecords)), next_after: null } as never,
        RUN,
      ),
      0,
    );
    const derived = deriveLifecycleHistory(merged as never, true) as never;
    const comparison = deriveIterationComparison(derived, {
      runId: RUN,
      revision: REVISION,
      a: { generation: 1, iteration: 1 },
      b: { generation: 2, iteration: 1 },
    }) as { a: { executions: readonly ProjectionEntry[] }; b: { executions: readonly ProjectionEntry[] } };
    const probe = makeProbe({});
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, "g1i1", "g2i1");
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 2", "iteration 1");
    expect(sideA).not.toBeNull();
    expect(sideB).not.toBeNull();
    // the DOM order equals the model projection order, and every model
    // entry's task/decision/child fragments appear on exactly its line
    const agreement = (side: CompareSide | null, entries: readonly ProjectionEntry[]): void => {
      expect(executionIndexesInOrder(side)).toEqual(entries.map((entry) => entry.executionIndex));
      for (const entry of entries) {
        const line = side?.lines.find((candidate) => candidate.startsWith(`execution ${entry.executionIndex} `));
        expect(line).toBeDefined();
        if (entry.task !== null) {
          expect(line?.includes(`task ${entry.task.taskId} r${entry.task.taskRevision}`)).toBe(true);
        } else {
          expect(line?.includes("task ")).toBe(false);
        }
        if (entry.decision !== null && entry.decision.outcome !== null) {
          expect(line?.includes(`decision ${entry.decision.outcome}`)).toBe(true);
        }
        for (const childId of entry.childIds) {
          expect(line?.includes(childId)).toBe(true);
        }
      }
    };
    agreement(sideA, comparison.a.executions);
    agreement(sideB, comparison.b.executions);
  });
});

/**
 * The corrective-round-2 wiring battery (reviewer D1): the exported
 * viewer factory must be free of global retirement side effects. The
 * scenario is the reviewer's independent reproduction through the
 * PUBLIC factory surface — the independent viewer is built from the
 * SAME module instance as the booted application (`harness.module`),
 * with its own transports and a no-op `onState`, and must have zero
 * influence on the booted comparison state.
 */
describe("ui compare wiring: corrective round 2 (D1 instance isolation)", () => {
  test("c32 (D1): an independent viewer instance cannot destroy the booted application's comparison and drafts", async () => {
    const probe = makeProbe({ runs: [RUN, RUN_B] });
    const harness = await harnessOf(probe);
    // 1+2: boot the real application, inspect RUN at revision 112 and
    // apply a valid comparison
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    await renderComparison(probe, harness);
    expect(compareSides(harness).length).toBe(2);
    // 3: stage another valid draft pair (no second Apply)
    selectPair(harness, "g1i2", "g2i1");
    await Bun.sleep(5);
    expect(harness.element("lh-compare-a").value).toBe("g1i2");
    expect(harness.element("lh-compare-b").value).toBe("g2i1");

    // 4: an INDEPENDENT viewer from the exported factory of the SAME
    // module instance, with independent transports (its own fetch, its
    // own RUN_B documents at revisions 1 and 2) and a no-op onState —
    // no render path of the booted application is reachable from it
    const mod = harness.module as Record<string, unknown>;
    const createIdentityTransportM = mod["createIdentityTransport"] as (io: unknown) => unknown;
    const createBindingsTransportM = mod["createExecutionBindingsTransport"] as (io: unknown) => unknown;
    const createViewerM = mod["createLifecycleHistoryViewer"] as (io: unknown) => {
      inspectApplied(model: Record<string, unknown>): void;
    };
    let bRevision = 0;
    const independentDoc = (kind: "identity" | "execution_bindings"): Record<string, unknown> => ({
      schema_version: 1,
      kind,
      run_id: RUN_B,
      revision: bRevision,
      after: 0,
      records: [],
      next_after: null,
    });
    const independentFetch = async (
      path: string,
    ): Promise<{ ok: boolean; model?: unknown }> => {
      if (/^\/v1\/runs\/[^/?]+\/identity\?/.test(path)) {
        return { ok: true, model: parseIdentityDocument(independentDoc("identity") as never, RUN_B) };
      }
      if (/^\/v1\/runs\/[^/?]+\/execution-bindings\?/.test(path)) {
        return { ok: true, model: parseExecutionBindingsDocument(independentDoc("execution_bindings") as never, RUN_B) };
      }
      throw new Error(`unexpected independent request ${path}`);
    };
    const noop = (): void => {};
    const independentViewer = createViewerM({
      identityTransport: createIdentityTransportM({
        fetchIdentity: (path: string, _runId: string, _signal: AbortSignal) => independentFetch(path),
        onStarted: noop,
        onSettled: noop,
      }),
      bindingsTransport: createBindingsTransportM({
        fetchBindings: (path: string, _runId: string, _signal: AbortSignal) => independentFetch(path),
        onStarted: noop,
        onSettled: noop,
      }),
      onState: noop,
    });

    // 5: apply RUN_B revision 1, then RUN_B revision 2 to the
    // independent viewer — the second applied inspect is a pin change
    independentViewer.inspectApplied({ kind: "run", runId: RUN_B, revision: 1 });
    await Bun.sleep(5);
    bRevision = 2;
    independentViewer.inspectApplied({ kind: "run", runId: RUN_B, revision: 2 });
    await Bun.sleep(5);

    // 6: re-inspect RUN_A at its UNCHANGED revision 112 — the booted
    // comparison (both applied sides) and the staged drafts must both
    // survive an independent viewer's lifecycle
    harness.click("inspect-selected");
    expect(
      await waitUntil(() => harness.status().includes(`Run ${RUN} inspected.`)),
    ).toBe(true);
    await Bun.sleep(5);
    expect(compareSides(harness).length).toBe(2);
    expect(harness.element("lh-compare-a").value).toBe("g1i2");
    expect(harness.element("lh-compare-b").value).toBe("g2i1");
  });
});

describe("ui compare wiring: corrective round 2 (D2 render-path consumption)", () => {
  /** The renderLifecycleHistory source slice: the consumption pin reads
   * the shipped module, never a copy. */
  const renderSource = (): string => {
    const source = readFileSync(join(import.meta.dir, "..", "ui", "app.js"), "utf8");
    const start = source.indexOf("function renderLifecycleHistory(");
    const next = source.indexOf("\nfunction ", start + 10);
    return source.slice(start, next);
  };

  test("c33 (D2): the render path consumes the retirement owner for BOTH publication branches — no unconditional retirement remains", () => {
    const slice = renderSource();
    // the null/reset-disposal publication consumes the owner ...
    expect(slice).toContain("if (compareRenderRetirement(state, null).retire) {");
    expect(slice).toContain("retireCompareSelection();");
    // ... and the derivation-error branch consumes the owner — the
    // complete-but-unusable decision, never a bare unconditional call
    expect(slice).toContain("if (compareRenderRetirement(state, derived).retire) {");
    // exactly the two owner consumption sites inside renderLifecycleHistory
    expect(slice.split("compareRenderRetirement(").length - 1).toBe(2);
    // each consumption site guards exactly one retirement call: the line
    // after every owner-guard if is the retirement call itself, and both
    // owner-guarded retirements are the ONLY retirements inside the two
    // publication branches (the accepted unconditional drift-gate and
    // stream-failure retirements live outside them)
    const lines = slice.split("\n");
    for (const guard of ["if (compareRenderRetirement(state, null).retire) {", "if (compareRenderRetirement(state, derived).retire) {"]) {
      const index = lines.findIndex((line) => line.includes(guard));
      expect(index).toBeGreaterThanOrEqual(0);
      expect(lines[index + 1]?.trim()).toBe("retireCompareSelection();");
      expect(lines[index + 2]?.trim()).toBe("}");
    }
    // the unconditional stream-failure retirement (I3) stays exactly as
    // accepted — it is outside the two owner-guarded publication branches
    expect(slice).toContain("retireCompareSelection();\n    renderComparePlaceholder();");
  });
});

describe("ui compare wiring: S5 task-digest corrective (r2 §3.2)", () => {
  const SHORT = (digest: string): string => digest.slice(0, 16);
  const digestLinesOf = (side: CompareSide | null): string[] =>
    side === null ? [] : side.lines.filter((line) => line.startsWith("task manifest ") || line.startsWith("task body "));
  const indexOfLine = (side: CompareSide | null, prefix: string): number =>
    side === null ? -1 : side.lines.findIndex((line) => line.startsWith(prefix));

  const renderPair = async (probe: Probe, pairA: string, pairB: string) => {
    const harness = await harnessOf(probe);
    harness.clickRunInspect(0);
    await Bun.sleep(5);
    harness.element("lh-identity-load-more").click();
    expect(await waitComplete(harness)).toBe(true);
    selectPair(harness, pairA, pairB);
    harness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    return harness;
  };

  test("W1 (red-first): each task-bearing execution renders the two 16-hex digest lines immediately after its execution line", async () => {
    const probe = makeProbe({});
    const harness = await renderPair(probe, "g1i1", "g2i1");
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 2", "iteration 1");
    expect(sideA).not.toBeNull();
    expect(sideB).not.toBeNull();
    for (const [side, executionPrefix, manifest, body] of [
      [sideA, "execution 2", TASK1_R1_SHA, TASK1_R1_BODY],
      [sideB, "execution 11", TASK1_R2_SHA, TASK1_R2_BODY],
    ] as const) {
      const at = indexOfLine(side, executionPrefix);
      expect(at).toBeGreaterThanOrEqual(0);
      expect(side!.lines[at + 1]).toBe(`task manifest ${SHORT(manifest)}`);
      expect(side!.lines[at + 2]).toBe(`task body ${SHORT(body)}`);
    }
  });

  test("W2: two consumers within one iteration render one digest pair per consuming execution in execution order", async () => {
    const twoConsumerState = apply(lifecycleCompareCommands({ reviewCarriesTask: true }));
    const probe = makeProbe({
      inspect: { revision: twoConsumerState.revision },
      records: {
        identity: projectPipelineV2IdentityPage(twoConsumerState, { after: 0, limit: 200, revision: twoConsumerState.revision }).records as unknown[],
        bindings: projectPipelineV2ExecutionBindings(twoConsumerState, { after: 0, limit: 200 }).records as unknown[],
        revision: twoConsumerState.revision,
      },
    });
    const harness = await renderPair(probe, "g1i1", "g1i2");
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 1", "iteration 2");
    expect(sideA).not.toBeNull();
    expect(sideB).not.toBeNull();
    // side A: executions 2 (implement) and 3 (review) both consume task-1 r1
    expect(executionIndexesOf(sideA)).toEqual([2, 3, 4, 5]);
    expect(executionIndexesOf(sideB)).toEqual([6, 7, 8, 9]);
    expect(digestLinesOf(sideA)).toEqual([
      `task manifest ${SHORT(TASK1_R1_SHA)}`,
      `task body ${SHORT(TASK1_R1_BODY)}`,
      `task manifest ${SHORT(TASK1_R1_SHA)}`,
      `task body ${SHORT(TASK1_R1_BODY)}`,
    ]);
    expect(digestLinesOf(sideB)).toEqual([
      `task manifest ${SHORT(TASK1_R1_SHA)}`,
      `task body ${SHORT(TASK1_R1_BODY)}`,
      `task manifest ${SHORT(TASK1_R1_SHA)}`,
      `task body ${SHORT(TASK1_R1_BODY)}`,
    ]);
    // each pair immediately follows its own consuming execution line
    for (const side of [sideA, sideB] as const) {
      const prefixes = side === sideA ? ["execution 2", "execution 3"] : ["execution 6", "execution 7"];
      for (const prefix of prefixes) {
        const at = indexOfLine(side, prefix);
        expect(at).toBeGreaterThanOrEqual(0);
        expect(side!.lines[at + 1]).toMatch(/^task manifest /);
        expect(side!.lines[at + 2]).toMatch(/^task body /);
      }
    }
  });

  test("W3: opposite-side digest exclusions are scoped to genuinely distinct digests", async () => {
    // S-B: distinct task digests across generations — each side carries only its own
    const crossHarness = await renderPair(makeProbe({}), "g1i1", "g2i1");
    const crossA = sideFor(crossHarness, "Side A", "Generation 1", "iteration 1");
    const crossB = sideFor(crossHarness, "Side B", "Generation 2", "iteration 1");
    expect(sideHas(crossA, "task manifest", SHORT(TASK1_R1_SHA))).toBe(true);
    expect(sideHas(crossA, "task body", SHORT(TASK1_R1_BODY))).toBe(true);
    expect(sideLacks(crossA, SHORT(TASK1_R2_SHA))).toBe(true);
    expect(sideLacks(crossA, SHORT(TASK1_R2_BODY))).toBe(true);
    expect(sideHas(crossB, "task manifest", SHORT(TASK1_R2_SHA))).toBe(true);
    expect(sideHas(crossB, "task body", SHORT(TASK1_R2_BODY))).toBe(true);
    expect(sideLacks(crossB, SHORT(TASK1_R1_SHA))).toBe(true);
    expect(sideLacks(crossB, SHORT(TASK1_R1_BODY))).toBe(true);
    // S-A: two iterations of one generation legitimately share task-1 r1 —
    // reuse the SAME harness and explicitly Apply again (a second overlapping
    // harness would be disposed in FIFO order after this one and leak its
    // shims into the test globals)
    selectPair(crossHarness, "g1i1", "g1i2");
    crossHarness.element("lh-compare-apply").click();
    await Bun.sleep(5);
    const sameA = sideFor(crossHarness, "Side A", "Generation 1", "iteration 1");
    const sameB = sideFor(crossHarness, "Side B", "Generation 1", "iteration 2");
    expect(sideHas(sameA, "task manifest", SHORT(TASK1_R1_SHA))).toBe(true);
    expect(sideHas(sameB, "task manifest", SHORT(TASK1_R1_SHA))).toBe(true);
    expect(sideHas(sameA, "task body", SHORT(TASK1_R1_BODY))).toBe(true);
    expect(sideHas(sameB, "task body", SHORT(TASK1_R1_BODY))).toBe(true);
  });

  test("W4: non-task executions render no digest lines", async () => {
    const harness = await renderPair(makeProbe({}), "g1i1", "g2i1");
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 2", "iteration 1");
    // side A has exactly one task-bearing execution (execution 2); the
    // decision (4) and the unbound-shaped relay (5) render no digest lines
    expect(digestLinesOf(sideA)).toHaveLength(2);
    expect(digestLinesOf(sideB)).toHaveLength(2);
    for (const [side, prefix] of [
      [sideA, "execution 4"],
      [sideA, "execution 5"],
      [sideA, "execution 3"],
      [sideB, "execution 13"],
      [sideB, "execution 12"],
    ] as const) {
      const at = indexOfLine(side, prefix);
      expect(at).toBeGreaterThanOrEqual(0);
      expect(String(side!.lines[at + 1]).startsWith("task manifest ")).toBe(false);
      expect(String(side!.lines[at + 1]).startsWith("task body ")).toBe(false);
    }
  });

  test("W5: distinct manifest, body and plan shorthands are visible and mutually distinct in the applied DOM", async () => {
    const harness = await renderPair(makeProbe({}), "g1i1", "g2i1");
    const sideA = sideFor(harness, "Side A", "Generation 1", "iteration 1");
    const sideB = sideFor(harness, "Side B", "Generation 2", "iteration 1");
    expect(sideHas(sideA, "generation plan", SHORT(PLAN_R1_SHA))).toBe(true);
    expect(sideHas(sideB, "generation plan", SHORT(PLAN_R2_SHA))).toBe(true);
    expect(sideHas(sideA, "task manifest", SHORT(TASK1_R1_SHA))).toBe(true);
    expect(sideHas(sideA, "task body", SHORT(TASK1_R1_BODY))).toBe(true);
    expect(sideHas(sideB, "task manifest", SHORT(TASK1_R2_SHA))).toBe(true);
    expect(sideHas(sideB, "task body", SHORT(TASK1_R2_BODY))).toBe(true);
    const shorthands = [PLAN_R1_SHA, TASK1_R1_SHA, TASK1_R1_BODY, PLAN_R2_SHA, TASK1_R2_SHA, TASK1_R2_BODY].map(SHORT);
    expect(new Set(shorthands).size).toBe(6);
  });
});
