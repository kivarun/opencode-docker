/**
 * The single pure policy owner of the transport-owned SELinux xattr
 * policy. The docker-helper projection transport stamps a
 * `security.selinux` extended attribute on every object it creates
 * under its mediated roots on this enforcing host (measured in the
 * Increment 6 Browser UAT preflight, r11 §2). Both Apply metadata
 * gates — the path-based preparation probe and the fd-based writer
 * verification — accept exactly these measured raw values and refuse
 * everything else.
 *
 * The allowlist is defined by MEASUREMENT, not by parsing: each entry
 * is the exact raw `lgetxattr` byte form INCLUDING its trailing NUL
 * byte, and the predicate is a byte-exact full-value comparison — no
 * normalization, no stripping, no length tolerance, no parsing of the
 * `user:type:level` grammar. Any category-carrying form, any other
 * user or type, and any mutation of a measured form is refused.
 *
 * The authoritative bytes are stored as fully frozen plain number
 * arrays (frozen array of frozen primitive elements — engine-level
 * immutable), so no consumer can mutate an exported entry and change
 * a predicate decision. This module owns no filesystem access and
 * performs no writes; the consumers stay read-only on the
 * extended-attribute plane.
 */

const hex = (value: string): readonly number[] => {
  const out: number[] = [];
  for (let index = 0; index < value.length; index += 2) {
    out.push(parseInt(value.slice(index, index + 2), 16));
  }
  return Object.freeze(out);
};

// Measured raw forms (preflight r11 §2), each with its trailing NUL:
//   1. system_u:object_r:docker_helper_workspace_t:s0      (47 bytes)
//   2. unconfined_u:object_r:docker_helper_workspace_t:s0  (51 bytes)
//   3. system_u:object_r:docker_helper_ro_projection_t:s0  (51 bytes)
const SYSTEM_U_WORKSPACE = hex(
  "73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f776f726b73706163655f743a733000",
);
const UNCONFINED_U_WORKSPACE = hex(
  "756e636f6e66696e65645f753a6f626a6563745f723a646f636b65725f68656c7065725f776f726b73706163655f743a733000",
);
const SYSTEM_U_RO_PROJECTION = hex(
  "73797374656d5f753a6f626a6563745f723a646f636b65725f68656c7065725f726f5f70726f6a656374696f6e5f743a733000",
);

/**
 * The exact raw `security.selinux` values the docker-helper transport
 * stamps on this enforcing host, including each trailing NUL byte, as
 * fully frozen immutable number-array representations.
 */
export const TRANSPORT_OWNED_SELINUX_VALUES: readonly (readonly number[])[] = Object.freeze([
  SYSTEM_U_WORKSPACE,
  UNCONFINED_U_WORKSPACE,
  SYSTEM_U_RO_PROJECTION,
]);

/** Byte-exact full-value comparison against the immutable allowlist. */
export function isTransportOwnedSelinuxValue(raw: Uint8Array): boolean {
  if (raw.length !== SYSTEM_U_WORKSPACE.length && raw.length !== SYSTEM_U_RO_PROJECTION.length) {
    return false;
  }
  entry: for (const entry of TRANSPORT_OWNED_SELINUX_VALUES) {
    if (raw.length !== entry.length) {
      continue;
    }
    for (let index = 0; index < raw.length; index += 1) {
      if (raw[index] !== entry[index]) {
        continue entry;
      }
    }
    return true;
  }
  return false;
}
