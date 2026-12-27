/**
 * Shared read-only check of the durable terminal record against the trusted
 * compiled pipeline. Used by runtime context restoration and by the final
 * inspect projection; a mismatch is a compiled-pipeline mismatch.
 */
import type { ResolvedPipelineV2 } from "./pipeline_v2.ts";
import type { PipelineV2RunState } from "./pipeline_v2_state.ts";

export function compiledTerminalResultMismatch(
  pipeline: ResolvedPipelineV2,
  state: PipelineV2RunState,
): string | null {
  const terminal = state.terminal;
  if (terminal === undefined) {
    return null;
  }
  const declared = pipeline.states.find((entry) => entry.id === terminal.state_id);
  if (declared === undefined || declared.type !== "terminal") {
    return `the durable terminal state ${JSON.stringify(terminal.state_id)} is not a terminal state declared by the compiled pipeline`;
  }
  if (declared.result !== terminal.result) {
    return `the durable terminal result ${JSON.stringify(terminal.result)} does not match the compiled terminal result ${JSON.stringify(declared.result)} for state ${JSON.stringify(terminal.state_id)}`;
  }
  return null;
}
