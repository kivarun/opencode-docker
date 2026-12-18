import { describe, expect, test } from "bun:test";
import { validatePipelineV2RunState, type PipelineV2RunState } from "../src/pipeline_v2_state.ts";
import { buildPipelineV2IdentityRecords, type PipelineV2IdentityAgentExecutionRecord } from "../src/pipeline_v2_identity.ts";
import { buildPipelineV2ExecutionBindingRecords } from "../src/pipeline_v2_execution_bindings.ts";
import { apply } from "./pipeline_v2_commit_history_fixture.ts";
import {
  COMPARE_RUN_ID,
  DECISION_INPUT_GEN2,
  DECISION_INPUT_IT1,
  DECISION_INPUT_IT2,
  INTENT1_SHA,
  INTENT2_SHA,
  PLAN_R1_SHA,
  PLAN_R2_SHA,
  RESPONSE1_SHA,
  RESPONSE2_SHA,
  TASK1_R1_BODY,
  TASK1_R1_SHA,
  TASK1_R2_BODY,
  TASK1_R2_SHA,
  WAIT1_REQUEST,
  WAIT2_REQUEST,
  lifecycleCompareCommands,
  lifecycleCompareNullResultCommands,
} from "./pipeline_v2_commit_history_compare_fixture.ts";

describe("S5 compare fixture (reducer-valid three-pair lifecycle)", () => {
  const state: PipelineV2RunState = apply(lifecycleCompareCommands());

  test("the full command list reduces to terminal success and stays loader-valid", () => {
    expect(state.revision).toBe(112);
    expect(state.status).toBe("success");
    expect(state.run_id).toBe(COMPARE_RUN_ID);
    // serialize -> parse round-trip: the exact documents the endpoints serve
    const parsed = validatePipelineV2RunState(JSON.parse(JSON.stringify(state)) as never);
    expect(parsed.revision).toBe(state.revision);
    expect(parsed.status).toBe("success");
  });

  test("the identity stream places the three pairs with stage-role decision executions", () => {
    const records = buildPipelineV2IdentityRecords(state);
    const decisions = records.filter((record) => record.record === "execution_decision");
    expect(decisions.map((record) => record.index)).toEqual([4, 8, 13]);
    expect(decisions.map((record) => record.state_id)).toEqual(["review_gate", "review_gate", "review_gate"]);
    expect(decisions.map((record) => record.iteration_index)).toEqual([1, 2, 1]);
    expect(decisions.map((record) => record.execution_role)).toEqual(["stage", "stage", "stage"]);
    // every decision is selected with its exact rule
    expect(
      decisions.map((record) =>
        record.result === null || record.result.status !== "selected" ? "no-result" : record.result.rule_id,
      ),
    ).toEqual(["request_changes", "request_changes", "accept"]);
    expect(
      decisions.map((record) =>
        record.result === null || record.result.status !== "selected" ? "no-result" : record.result.outcome,
      ),
    ).toEqual(["changes_requested", "changes_requested", "accepted"]);
    expect(decisions.map((record) => record.input_digest)).toEqual([DECISION_INPUT_IT1, DECISION_INPUT_IT2, DECISION_INPUT_GEN2]);
    // the D4 child-id cover: decision #4 carries one active-constraint child id
    const childIds = records.filter((record) => record.record === "decision_active_constraint" || record.record === "decision_violated_relation");
    expect(childIds).toEqual([{ record: "decision_active_constraint", execution_index: 4, position: 0, id: "HC1" }]);

    const agents = records.filter((record) => record.record === "execution_agent");
    expect(agents.map((record) => record.index)).toEqual([1, 2, 3, 5, 6, 7, 9, 10, 11, 12]);
    const stageAgents = agents.filter((record) => record.execution_role === "stage");
    expect(stageAgents.map((record) => record.index)).toEqual([2, 3, 5, 6, 7, 9, 11, 12]);
    const planning = agents.filter((record) => record.execution_role === "planning");
    expect(planning.map((record) => record.index)).toEqual([1, 10]);
    // generation 2 / iteration 1 stays open at the terminal (F6)
    const generations = records.filter((record) => record.record === "generation");
    expect(generations.map((record) => record.index)).toEqual([1, 2]);
    expect(generations.map((record) => record.template_id)).toEqual(["development", "development"]);
    expect(generations.map((record) => record.plan_sha256)).toEqual([PLAN_R1_SHA, PLAN_R2_SHA]);
    expect(generations.map((record) => record.closed === null)).toEqual([false, true]);
    const iterations = records.filter((record) => record.record === "iteration");
    expect(iterations.map((record) => `${record.generation_index}.${record.index}`)).toEqual(["1.1", "1.2", "2.1"]);
    expect(iterations.map((record) => record.closed === null)).toEqual([false, false, true]);
    expect(iterations.map((record) => (record.closed === null ? null : record.closed.by))).toEqual(["grant", "replanned", null]);
    // the task identity is accepted twice before the revision and once after
    const taskRecords = records.filter((record) => record.record === "task_revision");
    expect(taskRecords.map((record) => record.sha256)).toEqual([TASK1_R1_SHA, TASK1_R2_SHA]);
    // the grant is recorded on generation 1
    const grants = records.filter((record) => record.record === "grant");
    expect(grants.map((record) => record.generation_index)).toEqual([1]);
    expect(grants.map((record) => record.additional_iterations)).toEqual([1]);
  });

  test("the binding stream carries the exact (generation, iteration) pairs", () => {
    const bindings = buildPipelineV2ExecutionBindingRecords(state);
    const byIndex = new Map(bindings.map((record) => [record.execution_index, record]));
    expect(byIndex.size).toBe(13);
    // executions 2..5 -> generation 1 iteration 1
    expect([2, 3, 4, 5].map((index) => [byIndex.get(index)!.generation_index, byIndex.get(index)!.iteration_index])).toEqual([
      [1, 1],
      [1, 1],
      [1, 1],
      [1, 1],
    ]);
    // executions 6..9 -> generation 1 iteration 2
    expect([6, 7, 8, 9].map((index) => [byIndex.get(index)!.generation_index, byIndex.get(index)!.iteration_index])).toEqual([
      [1, 2],
      [1, 2],
      [1, 2],
      [1, 2],
    ]);
    // executions 11..13 -> generation 2 iteration 1
    expect([11, 12, 13].map((index) => [byIndex.get(index)!.generation_index, byIndex.get(index)!.iteration_index])).toEqual([
      [2, 1],
      [2, 1],
      [2, 1],
    ]);
    // the initial planning execution is unbound
    expect(byIndex.get(1)!.generation_index).toBeNull();
    expect(byIndex.get(1)!.iteration_index).toBeNull();
    // the replanning execution sits inside the still-open generation 1
    expect(byIndex.get(10)!.generation_index).toBe(1);
    expect(byIndex.get(10)!.iteration_index).toBeNull();
  });

  test("stage-task bindings follow the repeated task identity (F2/F7)", () => {
    const records = buildPipelineV2IdentityRecords(state);
    const stageTaskByExecution = new Map(
      records
        .filter((record): record is PipelineV2IdentityAgentExecutionRecord => record.record === "execution_agent" && record.stage_task !== null)
        .map((record) => [record.index, record.stage_task]),
    );
    expect([...stageTaskByExecution.keys()].sort((a, b) => a - b)).toEqual([2, 6, 11]);
    const first = stageTaskByExecution.get(2)!;
    expect(first.task_id).toBe("task-1");
    expect(first.task_revision).toBe(1);
    expect(first.task_manifest_sha256).toBe(TASK1_R1_SHA);
    expect(first.body_sha256).toBe(TASK1_R1_BODY);
    const second = stageTaskByExecution.get(6)!;
    expect(second.task_revision).toBe(1);
    expect(second.task_manifest_sha256).toBe(TASK1_R1_SHA);
    expect(second.body_sha256).toBe(TASK1_R1_BODY);
    const third = stageTaskByExecution.get(11)!;
    expect(third.task_revision).toBe(2);
    expect(third.task_manifest_sha256).toBe(TASK1_R2_SHA);
    expect(third.body_sha256).toBe(TASK1_R2_BODY);
  });

  test("the intervention journals carry the two answered waits with their digests", () => {
    const records = buildPipelineV2IdentityRecords(state);
    const waits = records.filter((record) => record.record === "wait");
    expect(waits.length).toBe(2);
    expect(waits.map((record) => record.index)).toEqual([1, 2]);
    expect(waits.map((record) => record.response === null)).toEqual([false, false]);
    expect(waits.map((record) => (record.response === null ? null : record.response.action_id))).toEqual([
      "continue_stage",
      "revise_task",
    ]);
    expect(waits.map((record) => record.request_sha256)).toEqual([WAIT1_REQUEST, WAIT2_REQUEST]);
    expect(waits.map((record) => record.intent_sha256)).toEqual([INTENT1_SHA, INTENT2_SHA]);
    expect(waits.map((record) => (record.response === null ? null : record.response.response_sha256))).toEqual([
      RESPONSE1_SHA,
      RESPONSE2_SHA,
    ]);
  });

  test("the null-result prefix is a real reducer-valid prefix with a producer-coherent in-flight decision (E3)", () => {
    const prefixState: PipelineV2RunState = apply(lifecycleCompareNullResultCommands());
    // the prefix is loader-valid and the run is still active
    expect(prefixState.status).toBe("active");
    expect(prefixState.phase).toBe("running");
    const parsed = validatePipelineV2RunState(JSON.parse(JSON.stringify(prefixState)) as never);
    expect(parsed.revision).toBe(prefixState.revision);
    expect(parsed.status).toBe("active");
    // execution 13 is the in-flight decision execution: durable phase
    // `evaluating`, no recorded result
    const decision = prefixState.executions.find((execution) => execution.index === 13);
    expect(decision).toBeDefined();
    expect(decision!.type).toBe("decision");
    expect((decision as { phase: string }).phase).toBe("evaluating");
    expect((decision as { result?: unknown }).result).toBeUndefined();
    // the identity projection carries the producer-coherent null result
    // and NO decision children for it
    const records = buildPipelineV2IdentityRecords(prefixState);
    const projected = records.find(
      (record) => record.record === "execution_decision" && record.index === 13,
    );
    expect(projected).toBeDefined();
    expect((projected as { result: unknown }).result).toBeNull();
    expect((projected as { phase: string }).phase).toBe("evaluating");
    const children = records.filter(
      (record) =>
        (record.record === "decision_active_constraint" || record.record === "decision_violated_relation") &&
        (record as { execution_index: number }).execution_index === 13,
    );
    expect(children).toEqual([]);
    // it is durably bound to the still-open generation 2 / iteration 1
    const bindings = buildPipelineV2ExecutionBindingRecords(prefixState);
    const binding = bindings.find((record) => record.execution_index === 13);
    expect(binding).toBeDefined();
    expect(binding!.generation_index).toBe(2);
    expect(binding!.iteration_index).toBe(1);
    const openIteration = records.find(
      (record) => record.record === "iteration" && (record as { generation_index: number }).generation_index === 2,
    );
    expect(openIteration).toBeDefined();
    expect((openIteration as { closed: unknown }).closed).toBeNull();
    // the accepted full lifecycle is untouched by the truncation helper
    expect(lifecycleCompareNullResultCommands().length).toBeLessThan(lifecycleCompareCommands().length);
    expect(state.revision).toBe(112);
  });

  test("C3-A producer side: every reserved decision variant projects its non-null outcome verbatim", () => {
    // genuine reducer-valid states: the accepted null-result prefix
    // extended by exactly one decision_evaluated of each reserved
    // variant; the durable producer carries a NON-NULL outcome for each
    // variant, and the identity projection transfers it verbatim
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
      const parsed = validatePipelineV2RunState(JSON.parse(JSON.stringify(variantState)) as never);
      expect(parsed.status).toBe("active");
      const records = buildPipelineV2IdentityRecords(parsed);
      const projected = records.find(
        (record) => record.record === "execution_decision" && (record as { index: number }).index === 13,
      ) as { result: { status: string; outcome: string } | null };
      expect(projected).toBeDefined();
      expect(projected.result).not.toBeNull();
      expect(projected.result!.status).toBe(variant.name);
      expect(projected.result!.outcome).toBe(variant.name);
    }
  });
});
