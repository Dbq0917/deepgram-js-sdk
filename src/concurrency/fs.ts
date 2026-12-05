/**
 * Node filesystem access without a static `node:fs` import.
 *
 * The SDK is bundled for browsers as well, and a static Node builtin import
 * would make that bundle fail even when cross-process coordination is not in
 * use. The module is loaded lazily, only after a caller opts in to the gate.
 */

export interface ConcurrencyFileSystem {
    mkdir(path: string, options?: { recursive?: boolean; mode?: number }): Promise<unknown>;
    readdir(path: string): Promise<string[]>;
    readFile(path: string, encoding: "utf8"): Promise<string>;
    writeFile(
        path: string,
        data: string,
        options?: { encoding?: "utf8"; flag?: string; mode?: number },
    ): Promise<unknown>;
    unlink(path: string): Promise<unknown>;
    stat(path: string): Promise<{ mtimeMs: number }>;
}

let cached: ConcurrencyFileSystem | undefined;
let cachedSync: (ConcurrencyFileSystem & { unlinkSync?: (path: string) => void }) | undefined;
let loading: Promise<ConcurrencyFileSystem> | undefined;

type DynamicImport = (specifier: string) => Promise<{ default?: unknown } | unknown>;

function nodeProcess(): NodeJS.Process | undefined {
    const candidate = (globalThis as { process?: NodeJS.Process }).process;
    return candidate != null && candidate.versions?.node != null ? candidate : undefined;
}

function builtinModule(name: string): unknown {
    const proc = nodeProcess() as
        | (NodeJS.Process & {
              getBuiltinModule?: (name: string) => unknown;
          })
        | undefined;
    return proc?.getBuiltinModule?.(name);
}

function asFileSystem(value: unknown): ConcurrencyFileSystem | undefined {
    if (value == null || typeof value !== "object") {
        return undefined;
    }
    const candidate = value as Partial<ConcurrencyFileSystem>;
    if (
        typeof candidate.mkdir === "function" &&
        typeof candidate.readdir === "function" &&
        typeof candidate.readFile === "function" &&
        typeof candidate.writeFile === "function" &&
        typeof candidate.unlink === "function" &&
        typeof candidate.stat === "function"
    ) {
        return candidate as ConcurrencyFileSystem;
    }
    return undefined;
}

/**
 * Return the Node filesystem implementation, or `undefined` outside Node.
 * The first call is asynchronous on Node versions without
 * `process.getBuiltinModule` (Node < 20.16).
 */
export async function getConcurrencyFileSystem(): Promise<ConcurrencyFileSystem | undefined> {
    if (cached !== undefined) {
        return cached;
    }
    const direct = asFileSystem(builtinModule("fs/promises"));
    if (direct !== undefined) {
        cached = direct;
        return cached;
    }
    if (nodeProcess() === undefined) {
        return undefined;
    }
    if (loading === undefined) {
        const dynamicImport = new Function("specifier", "return import(specifier)") as DynamicImport;
        loading = dynamicImport("node:fs/promises").then((module) => {
            const imported = asFileSystem((module as { default?: unknown }).default ?? module);
            if (imported === undefined) {
                throw new Error("The Node.js fs module did not expose the expected API");
            }
            cached = imported;
            return imported;
        });
    }
    return loading;
}

/** Synchronous access for the process-exit cleanup path, when it is already available. */
export function getConcurrencyFileSystemSync(): ConcurrencyFileSystem | undefined {
    if (cachedSync !== undefined) {
        return cachedSync;
    }
    if (cached !== undefined) {
        const fs = builtinModule("fs");
        if (fs != null && typeof fs === "object") {
            cachedSync = fs as ConcurrencyFileSystem & { unlinkSync?: (path: string) => void };
        }
        return cachedSync ?? cached;
    }
    const fs = builtinModule("fs");
    if (fs != null && typeof fs === "object") {
        cachedSync = fs as ConcurrencyFileSystem & { unlinkSync?: (path: string) => void };
    }
    return cachedSync;
}

export function isNodeRuntime(): boolean {
    return nodeProcess() !== undefined;
}
