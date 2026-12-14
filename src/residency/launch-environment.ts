import { childProcessEnvironment } from "../core/atomic-write.js";

/**
 * Session identity of whichever process spawns a residency launcher.
 *
 * A launcher can start from any session's Pi: its own Main, or another principal's Pi whose
 * delivery wakes this residency. The launcher and the resident host it starts serve only their
 * configured root (`config.rootId`, `config.sessionId`, and the `PI_FABRIC_RESIDENT_*` values the
 * launcher sets on its child). They must never present the spawning session as their own:
 * restart gates read `/proc/<pid>/environ` (for example `PI_SESSION_ID` and
 * `PI_FABRIC_ROLE_SESSION`) to decide that a principal's session is still live, and Fabric itself
 * reads these names as "this process's session" (role binding, Pi session, agent launch name,
 * actor/task identity and owner identity).
 *
 * Ordinary configuration (PATH, HOME, PI_CODING_AGENT_DIR, PI_FABRIC_MESH_ROOT, SMARTY_ROLE, ...)
 * still flows to the residency unchanged.
 */
export const SPAWNING_SESSION_IDENTITY_VARIABLES: readonly string[] = Object.freeze([
  // Session launcher identity of the spawning terminal session.
  "SESSION",
  "SESSION_FILE",
  // Pi's native session.
  "PI_SESSION_ID",
  "PI_SESSION_FILE",
  // Fabric's session override and the role binding fixed at the spawning session's start.
  "PI_FABRIC_SESSION_ID",
  "PI_FABRIC_ROLE_SESSION",
  "PI_FABRIC_ROLE_PROJECT",
  // The interactive Main's launch name.
  "SMARTY_AGENT",
  // Main lineage, actor and task identity of the spawning process.
  "PI_FABRIC_MAIN_AGENT_ID",
  "PI_FABRIC_ACTOR_ID",
  "PI_FABRIC_ACTOR_NAME",
  "PI_FABRIC_ACTOR_SELF",
  "PI_FABRIC_ACTOR_SESSION_FILE",
  "PI_FABRIC_PARENT_RUN",
  "PI_FABRIC_AGENT_NAME",
  "PI_FABRIC_AGENT_RUN_DIR",
  "PI_FABRIC_LINEAGE",
  "PI_FABRIC_DEPTH",
  "PI_FABRIC_TASK_PROCESS_CHILD",
  "PI_FABRIC_SPAWNER_ID",
  "PI_FABRIC_SPAWNER_KIND",
  "PI_FABRIC_SPAWNER_RUN",
  "PI_FABRIC_SPAWNER_NAME",
  "PI_FABRIC_SPAWNER_SESSION_ID",
  "PI_FABRIC_SPAWNER_CHAIN",
  // Owner identity a worker receives from the host that launched it.
  "PI_FABRIC_IDENTITY_ID",
  "PI_FABRIC_OWNER_IDENTITY_ID",
  "PI_FABRIC_OWNER_HOST_ID",
]);

/** Every variable with one of these prefixes belongs to the spawning session's terminal pane. */
export const SPAWNING_SESSION_IDENTITY_PREFIXES: readonly string[] = Object.freeze(["HERDR_"]);

const identityNames = new Set(SPAWNING_SESSION_IDENTITY_VARIABLES);

export const isSpawningSessionIdentityVariable = (key: string): boolean => {
  const name = process.platform === "win32" ? key.toUpperCase() : key;
  return identityNames.has(name) || SPAWNING_SESSION_IDENTITY_PREFIXES.some(prefix => name.startsWith(prefix));
};

/** The inherited environment for a residency launcher or resident host, minus the spawning session's identity. */
export const residencyLaunchEnvironment = (environment: NodeJS.ProcessEnv = process.env): NodeJS.ProcessEnv =>
  childProcessEnvironment(Object.fromEntries(Object.entries(environment)
    .filter(([key]) => !isSpawningSessionIdentityVariable(key))));
