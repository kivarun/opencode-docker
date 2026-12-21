import { describe, expect, test } from "bun:test";
import {
  applyBindingsPage,
  applyIdentityPage,
  compareRenderRetirement,
  createCompareSelectionOwner,
  createLifecycleHistoryState,
  deriveIterationComparison,
  deriveLifecycleHistory,
  parseExecutionBindingsDocument,
  parseIdentityDocument,
  type UiContractError,
} from "../ui/app.js";
import type { PipelineV2RunState } from "../src/pipeline_v2_state.ts";
import { validatePipelineV2RunState } from "../src/pipeline_v2_state.ts";
import { projectPipelineV2IdentityPage } from "../src/pipeline_v2_identity.ts";
import { projectPipelineV2ExecutionBindings } from "../src/pipeline_v2_execution_bindings.ts";
import { apply } from "./pipeline_v2_commit_history_fixture.ts";
import {
  COMPARE_RUN_ID,
  PLAN_R1_SHA,
  PLAN_R2_SHA,
  TASK1_R1_BODY,
  TASK1_R1_SHA,
  TASK1_R2_BODY,
  TASK1_R2_SHA,
  lifecycleCompareCommands,
  lifecycleCompareNullResultCommands,
} from "./pipeline_v2_commit_history_compare_fixture.ts";

/**
 * The model battery of the S5 corrective overlay: the production
 * comparison derivation owner declared by r2.1 §6.2 —
 * `createCompareSelectionOwner()` and `deriveIterationComparison(derived,
 * selection)` with the §2 semantics (explicit runId/revision pin,
 * draft/applied distinction, agreement gate) and the §4 integrity
 * relationship. One owner, three entry layers, no parallel
 * implementation.
 *
 * RED-FIRST NOTE: this file imports exports that do not exist yet — the
 * whole file is an import-only red until the production owner lands. It
 * pins the exact contract the production must satisfy.
 */

const state: PipelineV2RunState = apply(lifecycleCompareCommands());
const REVISION = state.revision;

function identityPageDocument(target: PipelineV2RunState = state): Record<string, unknown> {
  const page = projectPipelineV2IdentityPage(target, { after: 0, limit: 200, revision: target.revision });
  return JSON.parse(
    JSON.stringify({
      schema_version: 1,
      kind: "identity",
      run_id: COMPARE_RUN_ID,
      revision: page.revision,
      after: page.after,
      records: page.records,
      next_after: page.nextAfter,
    }),
  ) as Record<string, unknown>;
}

function bindingsPageDocument(target: PipelineV2RunState = state): Record<string, unknown> {
  const page = projectPipelineV2ExecutionBindings(target, { after: 0, limit: 200 });
  return JSON.parse(
    JSON.stringify({
      schema_version: 1,
      kind: "execution_bindings",
      run_id: COMPARE_RUN_ID,
      revision: page.revision,
      after: page.after,
      records: page.records,
      next_after: page.nextAfter,
    }),
  ) as Record<string, unknown>;
}

function derivedViewOf(target: PipelineV2RunState): Record<string, unknown> {
  let merged = createLifecycleHistoryState(COMPARE_RUN_ID, target.revision);
  merged = applyBindingsPage(merged, parseExecutionBindingsDocument(bindingsPageDocument(target) as never, COMPARE_RUN_ID), 0);
  merged = applyIdentityPage(merged, parseIdentityDocument(identityPageDocument(target) as never, COMPARE_RUN_ID), 0);
  return deriveLifecycleHistory(merged, true) as never;
}

function derivedView(): Record<string, unknown> {
  return derivedViewOf(state);
}

const contractReason = (run: () => unknown): string => {
  try {
    run();
  } catch (error) {
    return (error as UiContractError).reason;
  }
  return "no-error";
};

describe("S5 comparison derivation owner (r2.1 §2/§4/§6.2)", () => {
  test("o1. the selection owner exists with the draft/applied distinction", () => {
    const owner = createCompareSelectionOwner();
    expect(owner.selection()).toBeNull();
    expect(owner.selectedRunId()).toBeNull();
  });

  test("o2. Apply records the structured selection with the applied inspect pin", () => {
    const owner = createCompareSelectionOwner();
    owner.apply({
      runId: COMPARE_RUN_ID,
      revision: REVISION,
      a: { generation: 1, iteration: 1 },
      b: { generation: 2, iteration: 1 },
    });
    const selection = owner.selection() as {
      runId: string;
      revision: number;
      a: { generation: number; iteration: number } | null;
      b: { generation: number; iteration: number } | null;
    };
    expect(selection.runId).toBe(COMPARE_RUN_ID);
    expect(selection.revision).toBe(REVISION);
    expect(selection.a).toEqual({ generation: 1, iteration: 1 });
    expect(selection.b).toEqual({ generation: 2, iteration: 1 });
  });

  test("o3. retire clears the selection (the P1–P8 invalidation core)", () => {
    const owner = createCompareSelectionOwner();
    owner.apply({ runId: COMPARE_RUN_ID, revision: REVISION, a: { generation: 1, iteration: 1 }, b: { generation: 2, iteration: 1 } });
    owner.retire();
    expect(owner.selection()).toBeNull();
    expect(owner.selectedRunId()).toBeNull();
  });

  test("o4. draft validation: resolvable, same-template, distinct", () => {
    const owner = createCompareSelectionOwner();
    const choiceMap = {
      g1i1: { generation: 1, iteration: 1, templateId: "development" },
      g1i2: { generation: 1, iteration: 2, templateId: "development" },
      g2i1: { generation: 2, iteration: 1, templateId: "development" },
    };
    expect(owner.validateDraft({ a: "g1i1", b: "g2i1" }, choiceMap)).toEqual({ ok: true });
    expect(contractReason(() => owner.validateDraft({ a: "g1i1", b: "g9i9" }, choiceMap))).toBe("unknown_pair");
    expect(contractReason(() => owner.validateDraft({ a: "g1i1", b: "g1i1" }, choiceMap))).toBe("same_pair");
    const mixedMap = { ...choiceMap, g3i1: { generation: 3, iteration: 1, templateId: "staging" } };
    expect(contractReason(() => owner.validateDraft({ a: "g1i1", b: "g3i1" }, mixedMap))).toBe("template_mismatch");
  });

  test("o5. the agreement gate refuses a selection whose run differs from the current viewer run", () => {
    const owner = createCompareSelectionOwner();
    owner.apply({ runId: COMPARE_RUN_ID, revision: REVISION, a: { generation: 1, iteration: 1 }, b: { generation: 2, iteration: 1 } });
    expect(owner.agrees(COMPARE_RUN_ID)).toBe(true);
    expect(owner.agrees("other-run")).toBe(false);
  });

  test("d1. the comparison resolves both selected iterations with their exact scope", () => {
    const derived = derivedView() as never;
    const comparison = deriveIterationComparison(derived, {
      runId: COMPARE_RUN_ID,
      revision: REVISION,
      a: { generation: 1, iteration: 1 },
      b: { generation: 2, iteration: 1 },
    }) as {
      a: { generationIndex: number; iterationIndex: number; tasks: readonly { taskId: string; taskRevision: number }[]; decisionOutcomes: readonly (string | null)[]; grants: readonly { additionalIterations: number }[] };
      b: { generationIndex: number; iterationIndex: number; tasks: readonly { taskId: string; taskRevision: number }[]; decisionOutcomes: readonly (string | null)[]; grants: readonly { additionalIterations: number }[] };
      samePlanRevision: boolean;
    };
    expect(comparison.a.generationIndex).toBe(1);
    expect(comparison.a.iterationIndex).toBe(1);
    expect(comparison.a.tasks).toEqual([{ taskId: "task-1", taskRevision: 1 }]);
    expect(comparison.a.decisionOutcomes).toEqual(["changes_requested"]);
    // the authoritative replay: iteration 1 was closed by the +1 grant,
    // so the grant belongs to side A (grant attribution is intrinsic to
    // the selected iteration, never to the opposite side)
    expect(comparison.a.grants).toEqual([{ additionalIterations: 1 }]);
    expect(comparison.b.generationIndex).toBe(2);
    expect(comparison.b.iterationIndex).toBe(1);
    expect(comparison.b.tasks).toEqual([{ taskId: "task-1", taskRevision: 2 }]);
    expect(comparison.b.decisionOutcomes).toEqual(["accepted"]);
    expect(comparison.b.grants).toEqual([]);
    expect(comparison.samePlanRevision).toBe(false);
  });

  test("d2. a selection whose revision pin disagrees with the derivation basis is refused", () => {
    const derived = derivedView() as never;
    expect(
      contractReason(() =>
        deriveIterationComparison(derived, {
          runId: COMPARE_RUN_ID,
          revision: REVISION - 1,
          a: { generation: 1, iteration: 1 },
          b: { generation: 2, iteration: 1 },
        }),
      ),
    ).toBe("pin_disagreement");
  });

  test("d3. a selection whose run id disagrees with the derivation basis is refused", () => {
    const derived = derivedView() as never;
    expect(
      contractReason(() =>
        deriveIterationComparison(derived, {
          runId: "other-run",
          revision: REVISION,
          a: { generation: 1, iteration: 1 },
          b: { generation: 2, iteration: 1 },
        }),
      ),
    ).toBe("pin_disagreement");
  });

  test("d4. an unresolvable pair key is refused", () => {
    const derived = derivedView() as never;
    expect(
      contractReason(() =>
        deriveIterationComparison(derived, {
          runId: COMPARE_RUN_ID,
          revision: REVISION,
          a: { generation: 1, iteration: 7 },
          b: { generation: 2, iteration: 1 },
        }),
      ),
    ).toBe("unknown_pair");
  });

  test("d5. a cross-template pair is refused", () => {
    // craft a derivation basis whose second generation carries another
    // template: the pair must refuse before any side is built
    const derived = JSON.parse(JSON.stringify(derivedView())) as {
      generations: { generation: { index: number; templateId: string } }[];
    };
    derived.generations[1]!.generation.templateId = "staging";
    expect(
      contractReason(() =>
        deriveIterationComparison(derived as never, {
          runId: COMPARE_RUN_ID,
          revision: REVISION,
          a: { generation: 1, iteration: 1 },
          b: { generation: 2, iteration: 1 },
        }),
      ),
    ).toBe("template_mismatch");
  });

  test("d6. the same pair on both sides is refused", () => {
    const derived = derivedView() as never;
    expect(
      contractReason(() =>
        deriveIterationComparison(derived, {
          runId: COMPARE_RUN_ID,
          revision: REVISION,
          a: { generation: 1, iteration: 1 },
          b: { generation: 1, iteration: 1 },
        }),
      ),
    ).toBe("same_pair");
  });

  test("d7. the comparison is deterministic and deep-frozen", () => {
    const derived = derivedView() as never;
    const selection = { runId: COMPARE_RUN_ID, revision: REVISION, a: { generation: 1, iteration: 1 }, b: { generation: 2, iteration: 1 } };
    const first = deriveIterationComparison(derived, selection) as Record<string, unknown>;
    const second = deriveIterationComparison(derived, selection) as Record<string, unknown>;
    expect(JSON.stringify(first)).toBe(JSON.stringify(second));
    expect(Object.isFrozen(first)).toBe(true);
    expect(Object.isFrozen(first.a as object)).toBe(true);
    expect(Object.isFrozen(first.b as object)).toBe(true);
  });

  test("d8. the grant of the granted iteration is attributed to its own side only", () => {
    const derived = derivedView() as never;
    const comparison = deriveIterationComparison(derived, {
      runId: COMPARE_RUN_ID,
      revision: REVISION,
      a: { generation: 1, iteration: 1 },
      b: { generation: 1, iteration: 2 },
    }) as {
      a: { grants: readonly { additionalIterations: number }[] };
      b: { grants: readonly { additionalIterations: number }[] };
    };
    expect(comparison.a.grants).toEqual([{ additionalIterations: 1 }]);
    expect(comparison.b.grants).toEqual([]);
    // the reversed attribution: the grant stays with iteration 1
    // regardless of which side it is rendered on
    const reversed = deriveIterationComparison(derived, {
      runId: COMPARE_RUN_ID,
      revision: REVISION,
      a: { generation: 1, iteration: 2 },
      b: { generation: 1, iteration: 1 },
    }) as {
      a: { grants: readonly { additionalIterations: number }[] };
      b: { grants: readonly { additionalIterations: number }[] };
    };
    expect(reversed.a.grants).toEqual([]);
    expect(reversed.b.grants).toEqual([{ additionalIterations: 1 }]);
  });

  test("d9. a producer-coherent in-flight decision execution contributes no recorded outcome (E3)", () => {
    // the null-result basis is the REAL reducer-valid prefix whose
    // execution 13 is a genuine in-flight decision execution (durable
    // phase `evaluating`, no recorded result, no decision children) —
    // never a hand-forged null on a settled execution
    const prefixState = apply(lifecycleCompareNullResultCommands());
    expect(prefixState.status).toBe("active");
    const derived = derivedViewOf(prefixState);
    const comparison = deriveIterationComparison(derived, {
      runId: COMPARE_RUN_ID,
      revision: prefixState.revision,
      a: { generation: 1, iteration: 1 },
      b: { generation: 2, iteration: 1 },
    }) as {
      a: { decisionOutcomes: readonly (string | null)[] };
      b: { decisionOutcomes: readonly (string | null)[] };
    };
    // side B owns the in-flight decision execution 13: the absent durable
    // result contributes null — never a fabricated outcome, never an error
    expect(comparison.b.decisionOutcomes).toEqual([null]);
    // side A keeps its actual recorded outcome untouched
    expect(comparison.a.decisionOutcomes).toEqual(["changes_requested"]);
  });
});

/**
 * The corrective-round-1 model battery (reviewer C2/C3): the comparison
 * derivation refuses an incomplete basis (C2) and owns the ordered
 * per-side execution projection with the full decision-outcome mapping
 * (C3). Every basis is built from the REAL reducer-valid fixture through
 * the REAL projections and the shipped parse/merge chain — no hand-forged
 * documents.
 */
describe("S5 corrective round 1: comparison completeness and the ordered projection (C2/C3)", () => {
  /** One derivation basis whose streams are truncated to `identityCount`
   * / `bindingsCount` records, served as a real continuation page
   * (`next_after` non-null) so the merged state is honestly incomplete. */
  function partialDerivedView(
    target: PipelineV2RunState,
    shape: { identityCount?: number; bindingsCount?: number },
  ): Record<string, unknown> {
    const fullIdentity = identityPageDocument(target);
    const fullBindings = bindingsPageDocument(target);
    const identityCount = shape.identityCount ?? (fullIdentity.records as unknown[]).length;
    const bindingsCount = shape.bindingsCount ?? (fullBindings.records as unknown[]).length;
    const identity = {
      ...fullIdentity,
      records: (fullIdentity.records as unknown[]).slice(0, identityCount),
      next_after: identityCount < (fullIdentity.records as unknown[]).length ? identityCount : null,
    };
    const bindings = {
      ...fullBindings,
      records: (fullBindings.records as unknown[]).slice(0, bindingsCount),
      next_after: bindingsCount < (fullBindings.records as unknown[]).length ? bindingsCount : null,
    };
    let merged = createLifecycleHistoryState(COMPARE_RUN_ID, target.revision);
    merged = applyBindingsPage(merged, parseExecutionBindingsDocument(bindings as never, COMPARE_RUN_ID), 0);
    merged = applyIdentityPage(merged, parseIdentityDocument(identity as never, COMPARE_RUN_ID), 0);
    return deriveLifecycleHistory(merged, true) as never;
  }

  const selection = () => ({
    runId: COMPARE_RUN_ID,
    revision: REVISION,
    a: { generation: 1, iteration: 1 },
    b: { generation: 2, iteration: 1 },
  });

  test("C2-1. a partial bindings stream (the genuine missing final decision) refuses the comparison", () => {
    // the real full bindings page truncated before the LAST binding
    // record: execution 13 (the final decision) is genuinely missing and
    // the served page carries a real continuation cursor
    const full = bindingsPageDocument();
    const count = (full.records as unknown[]).length;
    const derived = partialDerivedView(state, { bindingsCount: count - 1 }) as {
      complete: boolean;
      error: { reason: string } | null;
    };
    expect(derived.complete).toBe(false);
    expect(derived.error).toBeNull();
    expect(contractReason(() => deriveIterationComparison(derived as never, selection()))).toBe("incomplete_history");
  });

  test("C2-2. a partial identity stream refuses the comparison", () => {
    const full = identityPageDocument();
    const count = (full.records as unknown[]).length;
    const derived = partialDerivedView(state, { identityCount: count - 1 }) as {
      complete: boolean;
      error: { reason: string } | null;
    };
    expect(derived.complete).toBe(false);
    expect(derived.error).toBeNull();
    expect(contractReason(() => deriveIterationComparison(derived as never, selection()))).toBe("incomplete_history");
  });

  test("C2-3. the complete positive counterpart still derives both sides", () => {
    const derived = partialDerivedView(state, {}) as { complete: boolean; error: { reason: string } | null };
    expect(derived.complete).toBe(true);
    expect(derived.error).toBeNull();
    const comparison = deriveIterationComparison(derived as never, selection()) as {
      a: { generationIndex: number };
      b: { generationIndex: number };
    };
    expect(comparison.a.generationIndex).toBe(1);
    expect(comparison.b.generationIndex).toBe(2);
  });

  test("C3-A. every durable non-selected decision outcome projects verbatim (never collapsed to null)", () => {
    // genuine reducer-valid states: the accepted revision-107 null-result
    // prefix extended by exactly one decision_evaluated of each reserved
    // variant, loader-validated, projected through both real projections
    const variants: { name: string; result: Record<string, unknown> }[] = [
      { name: "uncovered", result: { status: "uncovered", outcome: "uncovered", active_constraint_ids: [] } },
      {
        name: "inconsistent_facts",
        result: { status: "inconsistent_facts", outcome: "inconsistent_facts", violated_relation_ids: [] },
      },
      { name: "invalid_facts", result: { status: "invalid_facts", outcome: "invalid_facts", reason: "not_mapping" } },
    ];
    for (const variant of variants) {
      const variantState = apply([
        ...lifecycleCompareNullResultCommands(),
        { kind: "decision_evaluated", result: variant.result },
      ] as never) as PipelineV2RunState;
      // loader validation of the serialized document (the exact bytes the
      // endpoints serve)
      const parsed = validatePipelineV2RunState(JSON.parse(JSON.stringify(variantState)) as never);
      expect(parsed.revision).toBe(variantState.revision);
      const derived = derivedViewOf(parsed) as { complete: boolean; error: { reason: string } | null };
      expect(derived.complete).toBe(true);
      expect(derived.error).toBeNull();
      const comparison = deriveIterationComparison(derived as never, {
        runId: COMPARE_RUN_ID,
        revision: variantState.revision,
        a: { generation: 1, iteration: 1 },
        b: { generation: 2, iteration: 1 },
      }) as { b: { decisionOutcomes: readonly (string | null)[] } };
      expect(comparison.b.decisionOutcomes).toEqual([variant.name]);
    }
  });

  test("C3-B. each side carries the ordered ascending execution projection with per-execution data", () => {
    const derived = derivedView() as never;
    const comparison = deriveIterationComparison(derived, selection()) as {
      a: {
        generationIndex: number;
        iterationIndex: number;
        executions: readonly {
          readonly executionIndex: number;
          readonly executionType: string;
          readonly stateId: string;
          readonly task: { readonly taskId: string; readonly taskRevision: number; readonly taskManifestSha256: string; readonly bodySha256: string } | null;
          readonly decision: { readonly status: string | null; readonly outcome: string | null } | null;
          readonly childIds: readonly string[];
        }[];
      };
      b: { executions: readonly { readonly executionIndex: number; readonly executionType: string; readonly stateId: string; readonly task: { readonly taskId: string; readonly taskRevision: number; readonly taskManifestSha256: string; readonly bodySha256: string } | null; readonly decision: { readonly status: string | null; readonly outcome: string | null } | null; readonly childIds: readonly string[] }[] };
    };
    // ascending execution_index order, owned by the model — the DOM
    // adapter must render this projection, never re-derive membership
    expect(comparison.a.executions.map((entry) => entry.executionIndex)).toEqual([2, 3, 4, 5]);
    expect(comparison.b.executions.map((entry) => entry.executionIndex)).toEqual([11, 12, 13]);
    // the per-execution data: task identity, decision result, child ids
    const exec2 = comparison.a.executions[0]!;
    expect(exec2.executionType).toBe("agent");
    expect(exec2.stateId).toBe("implement");
    expect(exec2.task).toEqual({ taskId: "task-1", taskRevision: 1, taskManifestSha256: TASK1_R1_SHA, bodySha256: TASK1_R1_BODY });
    expect(exec2.decision).toBeNull();
    const exec4 = comparison.a.executions[2]!;
    expect(exec4.executionType).toBe("decision");
    expect(exec4.task).toBeNull();
    expect(exec4.decision).toEqual({ status: "selected", outcome: "changes_requested" });
    expect(exec4.childIds).toEqual(["HC1"]);
    const exec13 = comparison.b.executions[2]!;
    expect(exec13.decision).toEqual({ status: "selected", outcome: "accepted" });
    expect(exec13.childIds).toEqual([]);
  });

  test("C3-B. the comparison stays deep-frozen including the execution projection", () => {
    const derived = derivedView() as never;
    const comparison = deriveIterationComparison(derived, selection()) as Record<string, unknown>;
    expect(Object.isFrozen(comparison)).toBe(true);
    for (const key of ["a", "b"]) {
      const side = comparison[key] as Record<string, unknown>;
      expect(Object.isFrozen(side)).toBe(true);
      expect(Object.isFrozen(side.executions)).toBe(true);
      for (const entry of side.executions as unknown[]) {
        expect(Object.isFrozen(entry)).toBe(true);
      }
    }
  });
});

/**
 * The corrective-round-2 model battery (reviewer D2): the render-path
 * retirement owner `compareRenderRetirement(state, derived)` — the pure,
 * independently testable owner of the two render-path retirement
 * conditions. The tests distinguish the PRESENCE and the ABSENCE of the
 * specific retirement behavior: the reset/disposal publication always
 * retires; a complete-but-unusable derivation retires; a contract error
 * on still-incomplete streams never retires (the P9 retention
 * semantics); a clean complete derivation never retires.
 */
describe("ui compare model: corrective round 2 — the render-path retirement owner (D2)", () => {
  test("R2-A. the reset/disposal publication always retires", () => {
    const decision = compareRenderRetirement(null, null) as Record<string, unknown>;
    expect(decision).toEqual({ kind: "reset_publication", retire: true });
    expect(Object.isFrozen(decision)).toBe(true);
  });

  test("R2-B. a complete-but-unusable derivation retires (duplicate execution on complete streams)", () => {
    const dupDoc = identityPageDocument();
    const records = dupDoc.records as Record<string, unknown>[];
    const execution = records.find((record) => record.record === "execution_agent" && record.index === 2)!;
    records.push(JSON.parse(JSON.stringify(execution)));
    let merged = createLifecycleHistoryState(COMPARE_RUN_ID, REVISION);
    merged = applyBindingsPage(merged, parseExecutionBindingsDocument(bindingsPageDocument() as never, COMPARE_RUN_ID), 0);
    merged = applyIdentityPage(merged, parseIdentityDocument(dupDoc as never, COMPARE_RUN_ID), 0);
    const derived = deriveLifecycleHistory(merged as never, true) as {
      complete: boolean;
      error: { reason: string } | null;
    };
    expect(derived.complete).toBe(false);
    expect(derived.error?.reason).toBe("duplicate_execution");
    const decision = compareRenderRetirement(merged as never, derived as never) as Record<string, unknown>;
    expect(decision).toEqual({ kind: "unusable_derivation", retire: true });
    expect(Object.isFrozen(decision)).toBe(true);
  });

  test("R2-C. a contract error on still-incomplete streams never retires (P9 retention semantics)", () => {
    // an identity page carrying an iteration whose generation has not
    // arrived yet, served alongside a COMPLETE bindings document: both
    // streams are LOADED, only the identity stream is still incomplete
    // (its cursor sits at a non-null continuation) — the exact
    // render-path shape of the P9 retention window, where the derivation
    // carries the typed orphan_iteration contract error and the owner
    // must refuse the retirement
    const iterationRecord = (identityPageDocument().records as Record<string, unknown>[]).find(
      (record) => record.record === "iteration",
    )!;
    const orphanDoc = {
      schema_version: 1,
      kind: "identity",
      run_id: COMPARE_RUN_ID,
      revision: REVISION,
      after: 0,
      records: [JSON.parse(JSON.stringify(iterationRecord))],
      next_after: 1,
    };
    let merged = createLifecycleHistoryState(COMPARE_RUN_ID, REVISION);
    merged = applyIdentityPage(merged, parseIdentityDocument(orphanDoc as never, COMPARE_RUN_ID), 0);
    merged = applyBindingsPage(merged, parseExecutionBindingsDocument(bindingsPageDocument() as never, COMPARE_RUN_ID), 0);
    const loaded = merged as unknown as {
      identity: { loaded: boolean; nextAfter: number | null };
      bindings: { loaded: boolean; nextAfter: number | null };
    };
    expect(loaded.identity.loaded).toBe(true);
    expect(loaded.bindings.loaded).toBe(true);
    expect(loaded.identity.nextAfter).not.toBeNull();
    expect(loaded.bindings.nextAfter).toBeNull();
    const derived = deriveLifecycleHistory(merged as never, true) as {
      complete: boolean;
      error: { reason: string } | null;
    };
    expect(derived.complete).toBe(false);
    expect(derived.error?.reason).toBe("orphan_iteration");
    const decision = compareRenderRetirement(merged as never, derived as never) as Record<string, unknown>;
    expect(decision).toEqual({ kind: "unusable_derivation", retire: false });
    expect(Object.isFrozen(decision)).toBe(true);
  });

  test("R2-D. a clean complete derivation never retires", () => {
    const derived = derivedView() as { error: unknown };
    expect(derived.error).toBeNull();
    let merged = createLifecycleHistoryState(COMPARE_RUN_ID, REVISION);
    merged = applyBindingsPage(merged, parseExecutionBindingsDocument(bindingsPageDocument() as never, COMPARE_RUN_ID), 0);
    merged = applyIdentityPage(merged, parseIdentityDocument(identityPageDocument() as never, COMPARE_RUN_ID), 0);
    expect(compareRenderRetirement(merged as never, derived as never)).toEqual({ kind: "none", retire: false });
  });
});

describe("S5 task-digest corrective (r2 §3.2): the consumed task digests in the model projection", () => {
  interface TaskProjection {
    readonly taskId: string;
    readonly taskRevision: number;
    readonly taskManifestSha256: string;
    readonly bodySha256: string;
  }
  interface ExecutionProjection {
    readonly executionIndex: number;
    readonly stateId: string;
    readonly task: TaskProjection | null;
  }
  interface SideProjection {
    readonly generationIndex: number;
    readonly iterationIndex: number;
    readonly generation: { readonly planSha256: string };
    readonly tasks: readonly { readonly taskId: string; readonly taskRevision: number }[];
    readonly executions: readonly ExecutionProjection[];
  }
  interface ComparisonProjection {
    readonly a: SideProjection;
    readonly b: SideProjection;
    readonly samePlanRevision: boolean;
  }

  const compareOf = (derived: Record<string, unknown>, a: { generation: number; iteration: number }, b: { generation: number; iteration: number }): ComparisonProjection =>
    deriveIterationComparison(derived as never, { runId: COMPARE_RUN_ID, revision: REVISION, a, b }) as unknown as ComparisonProjection;

  const executionOf = (side: SideProjection, executionIndex: number): ExecutionProjection => {
    const found = side.executions.find((entry) => entry.executionIndex === executionIndex);
    expect(found).toBeDefined();
    return found as ExecutionProjection;
  };

  test("T1 (red-first): the frozen per-execution task projection preserves both stage-task digest fields", () => {
    const comparison = compareOf(derivedView(), { generation: 1, iteration: 1 }, { generation: 2, iteration: 1 });
    const exec2 = executionOf(comparison.a, 2);
    expect(exec2.task).toEqual({
      taskId: "task-1",
      taskRevision: 1,
      taskManifestSha256: TASK1_R1_SHA,
      bodySha256: TASK1_R1_BODY,
    });
    expect(Object.isFrozen(exec2.task as object)).toBe(true);
    const exec11 = executionOf(comparison.b, 11);
    expect(exec11.task).toEqual({
      taskId: "task-1",
      taskRevision: 2,
      taskManifestSha256: TASK1_R2_SHA,
      bodySha256: TASK1_R2_BODY,
    });
    expect(Object.isFrozen(exec11.task as object)).toBe(true);
    // non-consuming executions keep the exact null task projection
    expect(executionOf(comparison.a, 4).task).toBeNull();
    expect(executionOf(comparison.a, 5).task).toBeNull();
    expect(executionOf(comparison.b, 13).task).toBeNull();
  });

  test("T2: two consumers within one iteration each carry the full binding; the side-level tasks dedup list stays unchanged", () => {
    // the unmodified fixture has one consumer per iteration; this variant
    // makes the review ladder of every iteration a second consumer of the
    // same task revision (implement + review in iteration 1 and 2; implement
    // + review in generation 2 iteration 1)
    const twoConsumerState = apply(lifecycleCompareCommands({ reviewCarriesTask: true }));
    const comparison = compareOf(derivedViewOf(twoConsumerState), { generation: 1, iteration: 1 }, { generation: 2, iteration: 1 });
    const implement2 = executionOf(comparison.a, 2);
    const review3 = executionOf(comparison.a, 3);
    expect(implement2.stateId).toBe("implement");
    expect(review3.stateId).toBe("review");
    expect(implement2.task).toEqual({
      taskId: "task-1",
      taskRevision: 1,
      taskManifestSha256: TASK1_R1_SHA,
      bodySha256: TASK1_R1_BODY,
    });
    expect(review3.task).toEqual(implement2.task);
    expect(review3.task).not.toBe(implement2.task);
    // the side-level dedup list still collapses repeated consumption to one entry
    expect(comparison.a.tasks).toEqual([{ taskId: "task-1", taskRevision: 1 }]);
    const implement11 = executionOf(comparison.b, 11);
    const review12 = executionOf(comparison.b, 12);
    expect(implement11.task).toEqual({
      taskId: "task-1",
      taskRevision: 2,
      taskManifestSha256: TASK1_R2_SHA,
      bodySha256: TASK1_R2_BODY,
    });
    expect(review12.task).toEqual(implement11.task);
    expect(comparison.b.tasks).toEqual([{ taskId: "task-1", taskRevision: 2 }]);
  });

  test("T3: opposite-side digest exclusions hold for genuinely distinct digests (S-B) while S-A legitimately shares its task digests", () => {
    const crossGeneration = compareOf(derivedView(), { generation: 1, iteration: 1 }, { generation: 2, iteration: 1 });
    for (const entry of crossGeneration.a.executions) {
      if (entry.task === null) continue;
      expect(entry.task.taskManifestSha256).toBe(TASK1_R1_SHA);
      expect(entry.task.bodySha256).toBe(TASK1_R1_BODY);
      expect(entry.task.taskManifestSha256).not.toBe(TASK1_R2_SHA);
      expect(entry.task.bodySha256).not.toBe(TASK1_R2_BODY);
    }
    for (const entry of crossGeneration.b.executions) {
      if (entry.task === null) continue;
      expect(entry.task.taskManifestSha256).toBe(TASK1_R2_SHA);
      expect(entry.task.bodySha256).toBe(TASK1_R2_BODY);
      expect(entry.task.taskManifestSha256).not.toBe(TASK1_R1_SHA);
      expect(entry.task.bodySha256).not.toBe(TASK1_R1_BODY);
    }
    // S-A compares two iterations of one generation: both consume task-1 r1
    // and legitimately share both digests on both sides
    const sameGeneration = compareOf(derivedView(), { generation: 1, iteration: 1 }, { generation: 1, iteration: 2 });
    expect(executionOf(sameGeneration.a, 2).task).toEqual(executionOf(sameGeneration.b, 6).task);
    expect(executionOf(sameGeneration.a, 2).task?.bodySha256).toBe(TASK1_R1_BODY);
  });

  test("T4: manifest, body and plan digests are distinct and transferred independently", () => {
    // the fixture's three digest classes are pairwise distinct by construction
    expect(new Set([TASK1_R1_SHA, TASK1_R1_BODY, PLAN_R1_SHA, TASK1_R2_SHA, TASK1_R2_BODY, PLAN_R2_SHA]).size).toBe(6);
    const comparison = compareOf(derivedView(), { generation: 1, iteration: 1 }, { generation: 2, iteration: 1 });
    const taskA = executionOf(comparison.a, 2).task as TaskProjection;
    const taskB = executionOf(comparison.b, 11).task as TaskProjection;
    // no cross-assignment between the manifest and body fields
    expect(taskA.taskManifestSha256).toBe(TASK1_R1_SHA);
    expect(taskA.bodySha256).toBe(TASK1_R1_BODY);
    expect(taskB.taskManifestSha256).toBe(TASK1_R2_SHA);
    expect(taskB.bodySha256).toBe(TASK1_R2_BODY);
    // the plan digests come from the generation, never from the task binding
    expect(comparison.a.generation.planSha256).toBe(PLAN_R1_SHA);
    expect(comparison.b.generation.planSha256).toBe(PLAN_R2_SHA);
    expect(taskA.taskManifestSha256).not.toBe(comparison.a.generation.planSha256);
    expect(taskA.bodySha256).not.toBe(comparison.a.generation.planSha256);
    expect(taskB.taskManifestSha256).not.toBe(comparison.b.generation.planSha256);
    expect(taskB.bodySha256).not.toBe(comparison.b.generation.planSha256);
    // the plan-revision discriminator keys on the plan digest only
    const sameGeneration = compareOf(derivedView(), { generation: 1, iteration: 1 }, { generation: 1, iteration: 2 });
    expect(sameGeneration.samePlanRevision).toBe(true);
    expect(comparison.samePlanRevision).toBe(false);
  });
});
