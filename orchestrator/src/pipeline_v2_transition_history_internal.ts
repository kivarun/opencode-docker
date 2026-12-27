/**
 * Shared read-only compiled transition-history verification over one
 * loader-validated durable state. Used by runtime restoration and by the
 * finalized inspect projection; the joint wait/transition replay and the
 * single compiled transition resolver are owned here only.
 */
import { compiledTransitionFor, PipelineExecutionError } from "./pipeline_engine.ts";
import type { ResolvedPipelineV2 } from "./pipeline_v2.ts";
import type { PipelineV2RunState } from "./pipeline_v2_state.ts";

export function compiledTransitionHistoryMismatch(
  pipeline: ResolvedPipelineV2,
  state: PipelineV2RunState,
): string | null {
  const mismatch = (what: string): string =>
    `the durable transition history is incompatible with the compiled pipeline: ${what}`;
  const declaredStateIds = new Set(pipeline.states.map((declared) => declared.id));
  let cursor = pipeline.entry_state;
  for (let ordinal = 0; ordinal <= state.transitions.length; ordinal++) {
    // The joint replay: the boundary's waits move the compiled replay
    // cursor before the boundary's graph transition is resolved, in the
    // journal order the loader proves positionally.
    for (const wait of state.waits) {
      if (wait.transition_count !== ordinal) {
        continue;
      }
      if (wait.state_id !== cursor) {
        return mismatch(
          `wait ${wait.index} anchors at ${JSON.stringify(wait.state_id)}, but the compiled replay cursor is ${JSON.stringify(cursor)}`,
        );
      }
      const response = wait.response;
      if (response === undefined) {
        continue;
      }
      const selected = wait.actions.find((action) => action.id === response.action_id);
      if (selected === undefined) {
        return mismatch(
          `wait ${wait.index} carries a response for action ${JSON.stringify(response.action_id)}, which the wait does not declare`,
        );
      }
      if (!declaredStateIds.has(selected.to)) {
        return mismatch(
          `wait ${wait.index} routes the selected action ${JSON.stringify(selected.id)} to ${JSON.stringify(selected.to)}, which the compiled pipeline does not declare`,
        );
      }
      cursor = selected.to;
    }
    if (ordinal === state.transitions.length) {
      break;
    }
    const transition = state.transitions[ordinal]!;
    let expected;
    try {
      expected = compiledTransitionFor(pipeline, cursor, transition.outcome);
    } catch (cause) {
      if (cause instanceof PipelineExecutionError) {
        return mismatch(
          `transition ${ordinal + 1} from ${JSON.stringify(cursor)} carries outcome ${JSON.stringify(transition.outcome)}, which the compiled pipeline does not resolve`,
        );
      }
      throw cause;
    }
    if (
      transition.from !== expected.from ||
      transition.outcome !== expected.outcome ||
      transition.to !== expected.to ||
      transition.index !== expected.transition_index
    ) {
      return mismatch(
        `transition ${ordinal + 1} from ${JSON.stringify(transition.from)} with outcome ${JSON.stringify(transition.outcome)} does not match the compiled transition to ${JSON.stringify(expected.to)}`,
      );
    }
    cursor = expected.to;
  }
  if (cursor !== state.cursor.current_state) {
    return mismatch(
      `the replayed cursor ${JSON.stringify(cursor)} does not match the durable cursor ${JSON.stringify(state.cursor.current_state)}`,
    );
  }
  if (state.cursor.transition_count !== state.transitions.length) {
    return mismatch(
      `the durable transition count ${state.cursor.transition_count} does not match ${state.transitions.length} recorded transitions`,
    );
  }
  return null;
}
