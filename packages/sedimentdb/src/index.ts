// sedimentdb: a document database for the browser, on OPFS, with its engine in a worker.
export { open, schema, databases, removeDatabase, removeDatabases, version, storageVersion, Database, Transaction } from "./database.ts";
export type { OpenOptions } from "./database.ts";
export type { Schema, IndexSchema, Field, WriteOp } from "./schema.ts";
export type { Hit } from "./query.ts";
export { count, sum, avg, min, max, unnest, dateTrunc, asc, desc, QueryBuilder } from "./query.ts";
export { ERROR_CODES, SedimentError, DatabaseUnreadableError, SchemaError, RetryError, ConflictError, WriteInterruptedError, DatabaseClosedError, UpgradeRequiredError, StorageFullError, UnsupportedEnvironmentError, type SedimentErrorCode } from "./errors.ts";
export { configure, type Assets, type WorkerLike } from "./connection.ts";
