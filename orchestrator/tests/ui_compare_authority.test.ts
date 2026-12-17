import { describe, expect, test } from "bun:test";
import type { PipelineV2RunState } from "../src/pipeline_v2_state.ts";
import { projectPipelineV2IdentityPage } from "../src/pipeline_v2_identity.ts";
import { projectPipelineV2ExecutionBindings } from "../src/pipeline_v2_execution_bindings.ts";
import {
  applyIdentityPage,
  applyBindingsPage,
  createLifecycleHistoryState,
  deriveLifecycleHistory,
  parseExecutionBindingsDocument,
  parseIdentityDocument,
  type UiContractError,
  type UiLifecycleHistoryState,
} from "../ui/app.js";
import { apply } from "./pipeline_v2_commit_history_fixture.ts";
import { COMPARE_RUN_ID, lifecycleCompareCommands } from "./pipeline_v2_commit_history_compare_fixture.ts";

/**
 * The authority pins of the S5 corrective overlay (amendment 1): every
 * stream merge must validate the page against the authoritative stream
 * state (run id AND revision pin) before discarding the envelope, and the
 * derived history must carry the authoritative run id and revision it was
 * derived from. These tests import only exports that already exist; the
 * reds here are behavioral, never import-only.
 */

const state: PipelineV2RunState = apply(lifecycleCompareCommands());

function identityPageDocument(runId: string, revisionOverride?: number): Record<string, unknown> {
  const page = projectPipelineV2IdentityPage(state, { after: 0, limit: 200, revision: state.revision });
  return JSON.parse(
    JSON.stringify({
      schema_version: 1,
      kind: "identity",
      run_id: runId,
      revision: revisionOverride ?? page.revision,
      after: page.after,
      records: page.records,
      next_after: page.nextAfter,
    }),
  ) as Record<string, unknown>;
}

function bindingsPageDocument(runId: string, revisionOverride?: number): Record<string, unknown> {
  const page = projectPipelineV2ExecutionBindings(state, { after: 0, limit: 200 });
  return JSON.parse(
    JSON.stringify({
      schema_version: 1,
      kind: "execution_bindings",
      run_id: runId,
      revision: revisionOverride ?? page.revision,
      after: page.after,
      records: page.records,
      next_after: page.nextAfter,
    }),
  ) as Record<string, unknown>;
}

const contractReason = (run: () => unknown): string => {
  try {
    run();
  } catch (error) {
    return (error as UiContractError).reason;
  }
  return "no-error";
};

describe("S5 stream-merge authority (existing exports, behavioral)", () => {
  const IDENTITY_INITIAL_COUNT = 10;
  const BINDINGS_INITIAL_COUNT = 5;

  const identityInitialDocument = (runId: string, revision: number): Record<string, unknown> => {
    const full = identityPageDocument(runId, revision) as { records: unknown[] };
    return { ...full, after: 0, records: full.records.slice(0, IDENTITY_INITIAL_COUNT), next_after: IDENTITY_INITIAL_COUNT };
  };
  const identityContinuationDocument = (runId: string, revision: number): Record<string, unknown> => {
    const full = identityPageDocument(runId, revision) as { records: unknown[] };
    return { ...full, after: IDENTITY_INITIAL_COUNT, records: full.records.slice(IDENTITY_INITIAL_COUNT), next_after: null };
  };
  const bindingsInitialDocument = (runId: string, revision: number): Record<string, unknown> => {
    const full = bindingsPageDocument(runId, revision) as { records: unknown[] };
    return { ...full, after: 0, records: full.records.slice(0, BINDINGS_INITIAL_COUNT), next_after: BINDINGS_INITIAL_COUNT };
  };
  const bindingsContinuationDocument = (runId: string, revision: number): Record<string, unknown> => {
    const full = bindingsPageDocument(runId, revision) as { records: unknown[] };
    return { ...full, after: BINDINGS_INITIAL_COUNT, records: full.records.slice(BINDINGS_INITIAL_COUNT), next_after: null };
  };

  test("a wrong-run identity INITIAL page is refused at the merge even when its revision pin matches", () => {
    // the page is parsed against the WRONG expected run id, so the parser
    // binds it to that run — the merge against the authoritative state of
    // the real run must then refuse it
    const page = parseIdentityDocument(identityInitialDocument("other-run", state.revision) as never, "other-run");
    expect(contractReason(() => applyIdentityPage(createLifecycleHistoryState(COMPARE_RUN_ID, state.revision), page, 0))).toBe("unexpected_run");
  });

  test("a wrong-run identity CONTINUATION page is refused at the merge even when its revision pin matches", () => {
    let merged = createLifecycleHistoryState(COMPARE_RUN_ID, state.revision);
    merged = applyIdentityPage(merged, parseIdentityDocument(identityInitialDocument(COMPARE_RUN_ID, state.revision) as never, COMPARE_RUN_ID), 0);
    const continuation = parseIdentityDocument(identityContinuationDocument("other-run", state.revision) as never, "other-run");
    expect(contractReason(() => applyIdentityPage(merged, continuation, IDENTITY_INITIAL_COUNT))).toBe("unexpected_run");
  });

  test("a wrong-run bindings INITIAL page is refused at the merge even when its revision pin matches", () => {
    const page = parseExecutionBindingsDocument(bindingsInitialDocument("other-run", state.revision) as never, "other-run");
    expect(contractReason(() => applyBindingsPage(createLifecycleHistoryState(COMPARE_RUN_ID, state.revision), page, 0))).toBe("unexpected_run");
  });

  test("a wrong-run bindings CONTINUATION page is refused at the merge even when its revision pin matches", () => {
    let merged = createLifecycleHistoryState(COMPARE_RUN_ID, state.revision);
    merged = applyBindingsPage(merged, parseExecutionBindingsDocument(bindingsInitialDocument(COMPARE_RUN_ID, state.revision) as never, COMPARE_RUN_ID), 0);
    const continuation = parseExecutionBindingsDocument(bindingsContinuationDocument("other-run", state.revision) as never, "other-run");
    expect(contractReason(() => applyBindingsPage(merged, continuation, BINDINGS_INITIAL_COUNT))).toBe("unexpected_run");
  });

  test("a same-run identity page with a stale revision pin keeps the existing stale_page refusal (initial and continuation)", () => {
    const initial = parseIdentityDocument(identityInitialDocument(COMPARE_RUN_ID, state.revision - 1) as never, COMPARE_RUN_ID);
    expect(contractReason(() => applyIdentityPage(createLifecycleHistoryState(COMPARE_RUN_ID, state.revision), initial, 0))).toBe("stale_page");
    let merged = createLifecycleHistoryState(COMPARE_RUN_ID, state.revision);
    merged = applyIdentityPage(merged, parseIdentityDocument(identityInitialDocument(COMPARE_RUN_ID, state.revision) as never, COMPARE_RUN_ID), 0);
    const continuation = parseIdentityDocument(identityContinuationDocument(COMPARE_RUN_ID, state.revision - 1) as never, COMPARE_RUN_ID);
    expect(contractReason(() => applyIdentityPage(merged, continuation, IDENTITY_INITIAL_COUNT))).toBe("stale_page");
  });

  test("a same-run bindings page with a stale revision pin keeps the existing stale_page refusal (initial and continuation)", () => {
    const initial = parseExecutionBindingsDocument(bindingsInitialDocument(COMPARE_RUN_ID, state.revision - 1) as never, COMPARE_RUN_ID);
    expect(contractReason(() => applyBindingsPage(createLifecycleHistoryState(COMPARE_RUN_ID, state.revision), initial, 0))).toBe("stale_page");
    let merged = createLifecycleHistoryState(COMPARE_RUN_ID, state.revision);
    merged = applyBindingsPage(merged, parseExecutionBindingsDocument(bindingsInitialDocument(COMPARE_RUN_ID, state.revision) as never, COMPARE_RUN_ID), 0);
    const continuation = parseExecutionBindingsDocument(bindingsContinuationDocument(COMPARE_RUN_ID, state.revision - 1) as never, COMPARE_RUN_ID);
    expect(contractReason(() => applyBindingsPage(merged, continuation, BINDINGS_INITIAL_COUNT))).toBe("stale_page");
  });

  test("the derived history carries the authoritative run id and revision (success branch)", () => {
    let merged: UiLifecycleHistoryState | null = createLifecycleHistoryState(COMPARE_RUN_ID, state.revision);
    merged = applyBindingsPage(merged!, parseExecutionBindingsDocument(bindingsPageDocument(COMPARE_RUN_ID) as never, COMPARE_RUN_ID), 0);
    merged = applyIdentityPage(merged!, parseIdentityDocument(identityPageDocument(COMPARE_RUN_ID) as never, COMPARE_RUN_ID), 0);
    const view = deriveLifecycleHistory(merged as UiLifecycleHistoryState, true) as { runId?: string; revision?: number };
    expect(view.runId).toBe(COMPARE_RUN_ID);
    expect(view.revision).toBe(state.revision);
  });

  test("the derived history carries the authoritative run id and revision (error branch)", () => {
    const bindings = JSON.parse(JSON.stringify(bindingsPageDocument(COMPARE_RUN_ID))) as Record<string, unknown>;
    // point execution 5 at a generation that does not exist: the derived
    // history must take its typed error branch — and still carry the
    // authoritative run id and revision it was derived from
    const records = bindings.records as { execution_index: number; generation_index: number }[];
    const target = records.find((record) => record.execution_index === 5)!;
    target.generation_index = 3;
    let merged: UiLifecycleHistoryState | null = createLifecycleHistoryState(COMPARE_RUN_ID, state.revision);
    merged = applyBindingsPage(merged!, parseExecutionBindingsDocument(bindings as never, COMPARE_RUN_ID), 0);
    merged = applyIdentityPage(merged!, parseIdentityDocument(identityPageDocument(COMPARE_RUN_ID) as never, COMPARE_RUN_ID), 0);
    const view = deriveLifecycleHistory(merged as UiLifecycleHistoryState, true) as { runId?: string; revision?: number; error?: { reason: string } | null };
    expect(view.error).not.toBeNull();
    expect(view.runId).toBe(COMPARE_RUN_ID);
    expect(view.revision).toBe(state.revision);
  });
});

/**
 * The completed-stream relationship contract (r2.1 §4): the integrity
 * matrix R1–R8 and the choice-map duplicate audit (§4.3), each pinned
 * through the one existing derivation owner `deriveLifecycleHistory` on
 * complete streams. R4 (`unresolved_generation`) and R7
 * (`missing_binding`) already exist and stay green; every other row is a
 * behavioral red today (the corruption is silently absorbed).
 */
describe("S5 completed-stream integrity matrix (existing exports, behavioral)", () => {
  const build = (
    mutateIdentity?: (records: Record<string, unknown>[]) => void,
    mutateBindings?: (records: Record<string, unknown>[]) => void,
  ): { error: { reason: string } | null; complete: boolean; generations: unknown[]; unplacedExecutions: unknown[] } => {
    const identity = JSON.parse(JSON.stringify(identityPageDocument(COMPARE_RUN_ID))) as { records: Record<string, unknown>[] };
    const bindings = JSON.parse(JSON.stringify(bindingsPageDocument(COMPARE_RUN_ID))) as { records: Record<string, unknown>[] };
    mutateIdentity?.(identity.records);
    mutateBindings?.(bindings.records);
    let merged: UiLifecycleHistoryState | null = createLifecycleHistoryState(COMPARE_RUN_ID, state.revision);
    merged = applyBindingsPage(merged!, parseExecutionBindingsDocument(bindings as never, COMPARE_RUN_ID), 0);
    merged = applyIdentityPage(merged!, parseIdentityDocument(identity as never, COMPARE_RUN_ID), 0);
    return deriveLifecycleHistory(merged as UiLifecycleHistoryState, true) as never;
  };

  test("R1: a duplicate execution index is a typed error, never a silent double placement", () => {
    const view = build((records) => {
      records.push(JSON.parse(JSON.stringify(records.find((record) => record.record === "execution_agent" && record.index === 2))));
    });
    expect(view.error?.reason).toBe("duplicate_execution");
  });

  test("R2: a duplicate binding index is a typed error", () => {
    const view = build(undefined, (records) => {
      records.push(JSON.parse(JSON.stringify(records.find((record) => record.execution_index === 2))));
    });
    expect(view.error?.reason).toBe("duplicate_binding");
  });

  test("R3: a binding naming an execution absent from the identity stream is a typed error", () => {
    const view = build(undefined, (records) => {
      records.push({ record: "execution_binding", execution_index: 99, generation_index: 1, iteration_index: 1 });
    });
    expect(view.error?.reason).toBe("orphan_binding_record");
  });

  test("R4: a binding naming a nonexistent generation keeps the preserved unresolved_generation refusal", () => {
    const view = build(undefined, (records) => {
      const record = records.find((entry) => entry.execution_index === 5) as { generation_index: number };
      record.generation_index = 9;
    });
    expect(view.error?.reason).toBe("unresolved_generation");
  });

  test("R5: a binding naming a nonexistent (generation, iteration) pair is a typed error", () => {
    const view = build(undefined, (records) => {
      const record = records.find((entry) => entry.execution_index === 5) as { iteration_index: number };
      record.iteration_index = 7;
    });
    expect(view.error?.reason).toBe("unknown_pair");
  });

  test("R6a: differing non-null iteration indexes (identity vs binding) are a typed error", () => {
    const view = build(
      (records) => {
        const record = records.find((entry) => entry.record === "execution_decision" && entry.index === 4) as { iteration_index: number };
        record.iteration_index = 2;
      },
      (records) => {
        const record = records.find((entry) => entry.execution_index === 5) as { iteration_index: number };
        record.iteration_index = 2;
      },
    );
    expect(view.error?.reason).toBe("role_index_disagreement");
  });

  test("R6b: a null identity iteration against a non-null binding iteration is a typed error", () => {
    const view = build(
      (records) => {
        const record = records.find((entry) => entry.record === "execution_decision" && entry.index === 4) as { iteration_index: number | null };
        record.iteration_index = null;
      },
      undefined,
    );
    expect(view.error?.reason).toBe("role_index_disagreement");
  });

  test("R6b (reversed): a non-null identity iteration against a null binding iteration is a typed error", () => {
    const view = build(
      undefined,
      (records) => {
        const record = records.find((entry) => entry.execution_index === 5) as { iteration_index: number | null };
        record.iteration_index = null;
      },
    );
    expect(view.error?.reason).toBe("role_index_disagreement");
  });

  test("R6c: a stage-role execution with a null binding iteration is a typed error", () => {
    const view = build(undefined, (records) => {
      const record = records.find((entry) => entry.execution_index === 5) as { iteration_index: number | null };
      record.iteration_index = null;
    });
    expect(view.error?.reason).toBe("role_index_disagreement");
  });

  test("R6d: a stage execution with BOTH iteration fields null is a typed error (independent form, not a repeat of R6b)", () => {
    const view = build(
      (records) => {
        const record = records.find((entry) => entry.record === "execution_agent" && entry.index === 5) as { iteration_index: number | null };
        record.iteration_index = null;
      },
      (records) => {
        const record = records.find((entry) => entry.execution_index === 5) as { iteration_index: number | null };
        record.iteration_index = null;
      },
    );
    expect(view.error?.reason).toBe("role_index_disagreement");
  });

  test("R6e: a planning execution with a non-null identity iteration is a typed error", () => {
    // fixture preconditions (asserted before corruption): execution 10
    // is the real replanning execution — planning role, null identity
    // iteration, generation-bound with a null binding iteration
    const identityRecords = JSON.parse(JSON.stringify(projectPipelineV2IdentityPage(state, { after: 0, limit: 200, revision: state.revision }).records)) as Record<string, unknown>[];
    const planExec = identityRecords.find((entry) => entry.record === "execution_agent" && entry.index === 10) as { execution_role: string; iteration_index: number | null };
    expect(planExec.execution_role).toBe("planning");
    expect(planExec.iteration_index).toBeNull();
    const binding = (JSON.parse(JSON.stringify(projectPipelineV2ExecutionBindings(state, { after: 0, limit: 200 }).records)) as Record<string, unknown>[]).find(
      (entry) => entry.execution_index === 10,
    ) as { generation_index: number | null; iteration_index: number | null };
    expect(binding.generation_index).toBe(1);
    expect(binding.iteration_index).toBeNull();
    const view = build((records) => {
      const record = records.find((entry) => entry.record === "execution_agent" && entry.index === 10) as { iteration_index: number | null };
      record.iteration_index = 1;
    }, undefined);
    expect(view.error?.reason).toBe("role_index_disagreement");
  });

  test("R6f: a binding with a non-null iteration and a null generation is a typed error", () => {
    const view = build(undefined, (records) => {
      const record = records.find((entry) => entry.execution_index === 5) as { generation_index: number | null; iteration_index: number | null };
      record.generation_index = null;
    });
    expect(view.error?.reason).toBe("role_index_disagreement");
  });

  test("R7: a missing binding for an execution keeps the preserved missing_binding refusal", () => {
    const view = build(undefined, (records) => {
      const index = records.findIndex((entry) => entry.execution_index === 3);
      records.splice(index, 1);
    });
    expect(view.error?.reason).toBe("missing_binding");
  });

  test("the choice-map audit: a duplicate generation index is a typed error, never a third card", () => {
    const view = build((records) => {
      records.push(JSON.parse(JSON.stringify(records.find((record) => record.record === "generation" && record.index === 2))));
    });
    expect(view.error?.reason).toBe("duplicate_generation");
  });

  test("the choice-map audit: a duplicate (generation, iteration) pair is a typed error", () => {
    const view = build((records) => {
      records.push(JSON.parse(JSON.stringify(records.find((record) => record.record === "iteration" && record.generation_index === 2))));
    });
    expect(view.error?.reason).toBe("duplicate_iteration_pair");
  });

  test("R8: the ratified planning/control placements stay non-errors (green preservation)", () => {
    const view = build();
    expect(view.error).toBeNull();
    expect(view.complete).toBe(true);
    // execution 1 (planning, (null, null)) sits in the unplaced group;
    // execution 10 (replanning, (1, null)) sits inside generation 1
    // outside every iteration
    expect(view.unplacedExecutions).toHaveLength(1);
    expect(view.generations).toHaveLength(2);
    expect((view.generations as { executions: unknown[] }[]).map((card) => card.executions.length).sort((a, b) => a - b)).toEqual([3, 9]);
  });

  test("R9: an iteration closed by grant whose matching grant record is missing is grant_unresolved", () => {
    // r2 §3 / r2.1 §4.4 accepted typed reason: a grant-closure with no
    // matching grant record does not resolve
    const view = build((records) => {
      const at = records.findIndex((record) => record.record === "grant");
      records.splice(at, 1);
    });
    expect(view.error?.reason).toBe("grant_unresolved");
  });

  test("R10: a duplicate matching grant record is grant_ambiguous", () => {
    // r2 §3 / r2.1 §4.4 accepted typed reason: more than one grant record
    // matches the same closure, so the attribution is ambiguous
    const view = build((records) => {
      records.push(JSON.parse(JSON.stringify(records.find((record) => record.record === "grant"))));
    });
    expect(view.error?.reason).toBe("grant_ambiguous");
  });

  test("R11: a grant naming a nonexistent generation never matches and resolves as grant_unresolved", () => {
    // r2 §4.4 C5: "a grant whose generation_index differs is foreign and
    // never matches" — a foreign-generation grant is not a matching grant,
    // so the grant-closure has a missing matching grant → grant_unresolved
    // (the spec defines only grant_unresolved / grant_ambiguous; there is no
    // separate foreign_grant reason). Independent forgery dimension from
    // R12 (which changes the wait_index, not the generation).
    const view = build((records) => {
      const grant = records.find((record) => record.record === "grant") as { generation_index: number };
      grant.generation_index = 9;
    });
    expect(view.error?.reason).toBe("grant_unresolved");
  });

  test("R12: a same-generation grant with a changed wait_index no longer attributes (E2)", () => {
    // independent same-generation wrong-wait negative: ONLY the
    // wait_index changes (1 -> 2, a wait that belongs to the replanned
    // closure of iteration 2). The grant now matches no grant-closure,
    // so the iteration-1 attribution is prevented — the closure resolves
    // as grant_unresolved, never as a successful attribution.
    const view = build((records) => {
      const grant = records.find((record) => record.record === "grant") as { generation_index: number; wait_index: number };
      // precondition: the accepted grant is (generation 1, wait 1)
      expect(grant.generation_index).toBe(1);
      expect(grant.wait_index).toBe(1);
      grant.wait_index = 2;
    });
    expect(view.error?.reason).toBe("grant_unresolved");
  });
});
