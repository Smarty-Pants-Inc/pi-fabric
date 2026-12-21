// Stable source API; profile-scoped implementation shares the existing eager core entry.
export {
  DIAGNOSTICS_MAX_BYTES,
  isPrincipalDiagnostics,
  setDiagnosticsTerminalOwned,
  deferDiagnosticsUntilTerminalOwned,
  setPrewalkStatus,
  fabricDiagnosticsFile,
  appendDiagnosticSync,
  configureFabricDiagnostics,
  logDiagnostic,
  flushFabricDiagnostics,
  diagnostics,
  diagnosticsReachStderr,
  notifyDiagnostic,
  notifyPrincipalDiagnosticOnce,
  resetPrincipalDiagnosticTurn,
} from "./agent-dir.js";
