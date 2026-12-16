// PGlite's worker: Postgres (wasm) persisted to OPFS. The file system is chosen by the page (?pgfs=…, default below).
import { PGlite } from "@electric-sql/pglite";
import { worker } from "@electric-sql/pglite/worker";

const fs = new URL(location.href).searchParams.get("pgfs") ?? "opfs-ahp";
worker({ init: () => PGlite.create({ dataDir: `${fs}://bench` }) });
