// Public errors: the codes, the class tree, and the mapping from a worker's channel error (by code, never by message).

export const ERROR_CODES = ["CORRUPTION", "SCHEMA_MISMATCH", "UPGRADE_REQUIRED", "LEADERSHIP_LOST", "STARTUP_TIMEOUT", "BUSY", "CONFLICT",
  "SCHEMA_CHANGED", "TRANSACTION_COMPLETE", "WRITE_INTERRUPTED", "CLOSED", "REMOVED", "QUOTA", "UNSUPPORTED_ENVIRONMENT", "INVALID_NAME",
  "INVALID_SCHEMA", "INVALID_DOCUMENT", "INVALID_QUERY", "INVALID_CURSOR", "INDEX_NOT_FOUND", "INDEX_EXISTS", "LIMIT_EXCEEDED", "INTERNAL"] as const;
export type SedimentErrorCode = (typeof ERROR_CODES)[number];
interface Options { operation?: string; cause?: unknown }

export class SedimentError extends Error {
  code: SedimentErrorCode;
  operation?: string;
  constructor(code: SedimentErrorCode, message: string, options: Options = {}) {
    super(message, { cause: options.cause }); this.name = "SedimentError"; this.code = code; this.operation = options.operation;
  }
}
export class DatabaseUnreadableError extends SedimentError { constructor(m: string, o?: Options) { super("CORRUPTION", m, o); this.name = "DatabaseUnreadableError"; } }
export class SchemaError extends SedimentError { constructor(m: string, o?: Options) { super("SCHEMA_MISMATCH", m, o); this.name = "SchemaError"; } }
export class RetryError extends SedimentError {
  reason: "leader-changed" | "startup-timeout" | "busy";
  constructor(m: string, o: Options & { reason: RetryError["reason"] }) {
    super(({ "leader-changed": "LEADERSHIP_LOST", "startup-timeout": "STARTUP_TIMEOUT", busy: "BUSY" } as const)[o.reason], m, o);
    this.name = "RetryError"; this.reason = o.reason;
  }
}
export class ConflictError extends SedimentError {
  reason: "data" | "schema";
  constructor(m: string, o: Options & { reason: "data" | "schema" }) { super(o.reason === "data" ? "CONFLICT" : "SCHEMA_CHANGED", m, o); this.name = "ConflictError"; this.reason = o.reason; }
}
export class WriteInterruptedError extends SedimentError { constructor(m: string, o?: Options) { super("WRITE_INTERRUPTED", m, o); this.name = "WriteInterruptedError"; } }
export class DatabaseClosedError extends SedimentError {
  reason: "closed" | "removed" | "upgrade";
  constructor(m: string, o: Options & { reason: "closed" | "removed" | "upgrade" }) {
    super(({ closed: "CLOSED", removed: "REMOVED", upgrade: "UPGRADE_REQUIRED" } as const)[o.reason], m, o); this.name = "DatabaseClosedError"; this.reason = o.reason;
  }
}
export class UpgradeRequiredError extends DatabaseClosedError { constructor(m: string, o?: Options) { super(m, { ...o, reason: "upgrade" }); this.name = "UpgradeRequiredError"; } }
export class StorageFullError extends SedimentError { constructor(m: string, o?: Options) { super("QUOTA", m, o); this.name = "StorageFullError"; } }
export class UnsupportedEnvironmentError extends SedimentError { constructor(m: string, o?: Options) { super("UNSUPPORTED_ENVIRONMENT", m, o); this.name = "UnsupportedEnvironmentError"; } }

export const fail = (code: SedimentErrorCode, message: string, operation?: string): never => { throw new SedimentError(code, message, { operation }); };

/** A worker / channel error → a public error. REJECTED becomes the INVALID_* code of the operation. */
export function mapError(e: unknown, operation: string): Error {
  if (e instanceof SedimentError) return e;
  if (!(e instanceof Error)) return new SedimentError("INTERNAL", String(e), { operation, cause: e });
  const o = { operation, cause: e };
  for (let c: unknown = e, i = 0; c instanceof Error && i <= 8; c = c.cause, i++) if (c.name === "QuotaExceededError") return new StorageFullError(e.message, o);
  const code = (e as { code?: string }).code;
  const m = e.message;
  switch (code) {
    case "CORRUPTION": return new DatabaseUnreadableError(m, o);
    case "UPGRADE_REQUIRED": return new UpgradeRequiredError(m, o);
    case "LEADERSHIP_LOST": return new RetryError(m, { ...o, reason: "leader-changed" });
    case "STARTUP_TIMEOUT": return new RetryError(m, { ...o, reason: "startup-timeout" });
    case "CAPACITY": return new RetryError(m, { ...o, reason: "busy" });
    case "CONFLICT": return new ConflictError(m, { ...o, reason: "data" });
    case "SCHEMA_CHANGED": return new ConflictError(m, { ...o, reason: "schema" });
    case "SCHEMA_MISMATCH": return new SchemaError(m, o);
    case "TRANSACTION_COMPLETE": case "LIMIT_EXCEEDED": case "INDEX_NOT_FOUND": case "INDEX_EXISTS": return new SedimentError(code, m, o);
    case "UNKNOWN_WRITE_OUTCOME": return new WriteInterruptedError(m, o);
    case "CLOSED": return new DatabaseClosedError(m, { ...o, reason: "closed" });
    case "REMOVED": return new DatabaseClosedError(m, { ...o, reason: "removed" });
    case "QUOTA": return new StorageFullError(m, o);
    case "UNSUPPORTED_ENVIRONMENT": return new UnsupportedEnvironmentError(m, o);
    case "REJECTED": {
      const by: SedimentErrorCode = operation === "write" || operation === "writeSources" ? "INVALID_DOCUMENT"
        : operation === "unsafeCreateIndex" || operation === "unsafeDeleteIndex" || operation === "open" ? "INVALID_SCHEMA" : "INVALID_QUERY";
      return new SedimentError(by, m, o);
    }
  }
  return new SedimentError("INTERNAL", m, o);
}
