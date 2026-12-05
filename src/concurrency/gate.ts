import {
    DEFAULT_BACKOFF_BASE_DELAY_MS,
    DEFAULT_BACKOFF_JITTER_FACTOR,
    DEFAULT_BACKOFF_MAX_DELAY_MS,
    DEFAULT_BACKOFF_SPREAD_MS,
    rateLimitDelayMs,
    sleepAbortable,
} from "./backoff.js";
import { type ConcurrencyFileSystem, getConcurrencyFileSystem, getConcurrencyFileSystemSync } from "./fs.js";
import type {
    AcquireOptions,
    ConcurrencyLease,
    ConcurrencyLogger,
    ConcurrencySnapshot,
    RateLimitInput,
    ResolvedTranscriptionConcurrencyOptions,
    TranscriptionConcurrencyOptions,
} from "./types.js";

export const DEFAULT_MAX_CONCURRENT_TRANSCRIPTIONS: number = 4;
export const DEFAULT_LEASE_TTL_MS: number = 30 * 60_000;
export const DEFAULT_POLL_INTERVAL_MS: number = 25;
export const DEFAULT_STALE_LOCK_MS: number = 5_000;
export const DEFAULT_QUEUE_TIMEOUT_MS: number = 0;
export const CONCURRENCY_STATE_FORMAT: string = "deepgram-transcription-concurrency";
export const CONCURRENCY_STATE_VERSION: number = 1;

const CONSOLE_CONCURRENCY_LOGGER: ConcurrencyLogger = {
    warn(message: string, details?: unknown): void {
        if (details === undefined) {
            console.warn(`[deepgram-concurrency] ${message}`);
        } else {
            console.warn(`[deepgram-concurrency] ${message}`, details);
        }
    },
};

export class ConcurrencyQueueTimeoutError extends Error {
    public readonly code = "CONCURRENCY_QUEUE_TIMEOUT";

    public constructor(timeoutMs: number) {
        super(`Timed out after ${timeoutMs} ms waiting for a transcription slot`);
        this.name = "ConcurrencyQueueTimeoutError";
    }
}

export class ConcurrencyUnsupportedError extends Error {
    public readonly code = "CONCURRENCY_UNSUPPORTED";

    public constructor() {
        super("Cross-process transcription coordination requires Node.js filesystem access");
        this.name = "ConcurrencyUnsupportedError";
    }
}

interface SlotOwner {
    format: string;
    version: number;
    slot: number;
    token: string;
    pid: number;
    hostname: string;
    namespace: string;
    acquiredAt: number;
    expiresAt: number;
}

interface CooldownRecord {
    format: string;
    version: number;
    token: string;
    namespace: string;
    until: number;
    recordedAt: number;
    delayMs: number;
}

interface InternalLease extends ConcurrencyLease {
    readonly path: string;
    readonly owner: SlotOwner;
    heartbeat: ReturnType<typeof setInterval> | undefined;
}

function envNumber(names: string[], fallback: number): number {
    for (const name of names) {
        const raw = typeof process !== "undefined" ? process.env?.[name] : undefined;
        if (raw != null && raw.length > 0) {
            const value = Number(raw);
            if (Number.isFinite(value)) {
                return value;
            }
        }
    }
    return fallback;
}

function envString(names: string[]): string | undefined {
    for (const name of names) {
        const raw = typeof process !== "undefined" ? process.env?.[name] : undefined;
        if (raw != null && raw.length > 0) {
            return raw;
        }
    }
    return undefined;
}

function positiveInteger(value: number, name: string): number {
    if (!Number.isInteger(value) || value <= 0) {
        throw new Error(`${name} must be a positive integer, got ${String(value)}`);
    }
    return value;
}

function nonNegativeNumber(value: number, name: string): number {
    if (!Number.isFinite(value) || value < 0) {
        throw new Error(`${name} must be a non-negative number, got ${String(value)}`);
    }
    return value;
}

function firstPositive(...values: Array<number | undefined>): number | undefined {
    for (const value of values) {
        if (value !== undefined && Number.isFinite(value) && value > 0) {
            return value;
        }
    }
    return undefined;
}

function firstNonEmpty(...values: Array<string | undefined>): string | undefined {
    for (const value of values) {
        if (value !== undefined && value.length > 0) {
            return value;
        }
    }
    return undefined;
}

/** Stable non-cryptographic hash used only to give each account its own state directory. */
export function stableHash(value: string): string {
    let hash = 0x811c9dc5;
    for (let i = 0; i < value.length; i += 1) {
        hash ^= value.charCodeAt(i);
        hash = Math.imul(hash, 0x01000193);
    }
    const unsigned = hash >>> 0;
    return unsigned.toString(16).padStart(8, "0");
}

function temporaryRoot(): string {
    if (typeof process !== "undefined") {
        const configured = process.env?.TMPDIR ?? process.env?.TMP ?? process.env?.TEMP;
        if (configured != null && configured.length > 0) {
            return configured;
        }
    }
    return "/tmp";
}

export function defaultStateDirectory(namespace: string): string {
    const root = temporaryRoot().replace(/[\\/]+$/, "");
    return `${root}/deepgram-sdk-transcription-concurrency-v${CONCURRENCY_STATE_VERSION}/${stableHash(namespace)}`;
}

export function defaultConcurrencyNamespace(apiKey?: string, baseUrl?: string): string {
    if (apiKey != null && apiKey.length > 0) {
        return apiKey;
    }
    return `anonymous|${baseUrl ?? "default"}`;
}

function joinPath(...parts: string[]): string {
    return parts
        .filter((part) => part.length > 0)
        .join("/")
        .replace(/\/{2,}/g, "/");
}

export function resolveTranscriptionConcurrencyOptions(
    input: boolean | number | TranscriptionConcurrencyOptions | undefined,
    defaultNamespace: string,
): ResolvedTranscriptionConcurrencyOptions | undefined {
    if (input === undefined || input === false || input === null) {
        return undefined;
    }

    const raw: TranscriptionConcurrencyOptions =
        typeof input === "number" ? { maxConcurrent: input } : input === true ? {} : input;
    const namespace =
        firstNonEmpty(
            raw.namespace,
            raw.accountId,
            raw.key,
            envString(["DEEPGRAM_CONCURRENCY_NAMESPACE", "DEEPGRAM_TRANSCRIPTION_CONCURRENCY_NAMESPACE"]),
        ) ?? defaultNamespace;
    const maxConcurrent = positiveInteger(
        firstPositive(
            raw.maxConcurrent,
            raw.maxConcurrentTranscriptions,
            raw.maxConcurrentRequests,
            raw.maxConcurrentCalls,
            raw.maxConcurrency,
            raw.concurrencyLimit,
            raw.capacity,
            raw.maxInFlight,
            raw.permits,
            raw.limit,
            raw.max,
            envNumber(
                [
                    "DEEPGRAM_MAX_CONCURRENT_TRANSCRIPTIONS",
                    "DEEPGRAM_TRANSCRIPTION_CONCURRENCY",
                    "DEEPGRAM_MAX_CONCURRENT_REQUESTS",
                    "DEEPGRAM_MAX_CONCURRENT_CALLS",
                    "DEEPGRAM_MAX_CONCURRENCY",
                    "DEEPGRAM_CONCURRENCY_LIMIT",
                    "DEEPGRAM_CONCURRENCY",
                ],
                DEFAULT_MAX_CONCURRENT_TRANSCRIPTIONS,
            ),
        ) ?? DEFAULT_MAX_CONCURRENT_TRANSCRIPTIONS,
        "maxConcurrent",
    );
    const stateDir =
        firstNonEmpty(
            raw.stateDir,
            raw.stateDirectory,
            raw.directory,
            raw.dir,
            raw.stateFile,
            raw.lockDir,
            raw.lockFile,
            raw.statePath,
            raw.path,
            envString([
                "DEEPGRAM_CONCURRENCY_DIR",
                "DEEPGRAM_CONCURRENCY_STATE_DIR",
                "DEEPGRAM_CONCURRENCY_STATE_PATH",
                "DEEPGRAM_CONCURRENCY_STATE_FILE",
                "DEEPGRAM_CONCURRENCY_LOCK_DIR",
                "DEEPGRAM_TRANSCRIPTION_CONCURRENCY_DIR",
            ]),
        ) ?? defaultStateDirectory(namespace);
    const queueTimeoutMs = nonNegativeNumber(
        raw.queueTimeoutMs ??
            raw.waitTimeoutMs ??
            envNumber(["DEEPGRAM_CONCURRENCY_QUEUE_TIMEOUT_MS"], DEFAULT_QUEUE_TIMEOUT_MS),
        "queueTimeoutMs",
    );
    const pollIntervalMs = positiveInteger(
        raw.pollIntervalMs ?? raw.pollMs ?? envNumber(["DEEPGRAM_CONCURRENCY_POLL_MS"], DEFAULT_POLL_INTERVAL_MS),
        "pollIntervalMs",
    );
    const leaseTtlMs = positiveInteger(
        raw.leaseTtlMs ?? raw.ttlMs ?? envNumber(["DEEPGRAM_CONCURRENCY_LEASE_MS"], DEFAULT_LEASE_TTL_MS),
        "leaseTtlMs",
    );
    const staleLockMs = positiveInteger(
        raw.staleLockMs ?? envNumber(["DEEPGRAM_CONCURRENCY_STALE_LOCK_MS"], DEFAULT_STALE_LOCK_MS),
        "staleLockMs",
    );
    const baseDelayMs = nonNegativeNumber(
        raw.baseDelayMs ??
            raw.backoffBaseDelayMs ??
            envNumber(["DEEPGRAM_CONCURRENCY_BACKOFF_MS"], DEFAULT_BACKOFF_BASE_DELAY_MS),
        "baseDelayMs",
    );
    const maxDelayMs = nonNegativeNumber(
        raw.maxDelayMs ??
            raw.backoffMaxDelayMs ??
            envNumber(["DEEPGRAM_CONCURRENCY_BACKOFF_MAX_MS"], DEFAULT_BACKOFF_MAX_DELAY_MS),
        "maxDelayMs",
    );
    const jitterFactor = Math.max(
        0,
        Math.min(
            1,
            raw.jitterFactor ??
                raw.backoffJitter ??
                envNumber(["DEEPGRAM_CONCURRENCY_JITTER"], DEFAULT_BACKOFF_JITTER_FACTOR),
        ),
    );
    const spreadMs = nonNegativeNumber(
        raw.spreadMs ?? raw.backoffSpreadMs ?? envNumber(["DEEPGRAM_CONCURRENCY_SPREAD_MS"], DEFAULT_BACKOFF_SPREAD_MS),
        "spreadMs",
    );

    return {
        maxConcurrent,
        stateDir,
        namespace,
        scope: raw.scope === "all" ? "all" : "transcription",
        queueTimeoutMs,
        pollIntervalMs,
        leaseTtlMs,
        staleLockMs,
        baseDelayMs,
        maxDelayMs,
        jitterFactor,
        spreadMs,
        now: raw.now ?? ((): number => Date.now()),
        random: raw.random ?? ((): number => Math.random()),
        logger: raw.logger ?? CONSOLE_CONCURRENCY_LOGGER,
    };
}

interface SharedState {
    subscribed: boolean;
    gates: Set<TranscriptionConcurrency>;
}

const sharedState: SharedState = {
    subscribed: false,
    gates: new Set<TranscriptionConcurrency>(),
};

function subscribeToProcessExit(gate: TranscriptionConcurrency): void {
    sharedState.gates.add(gate);
    if (sharedState.subscribed || typeof process === "undefined" || typeof process.once !== "function") {
        return;
    }
    sharedState.subscribed = true;
    process.once("exit", () => {
        for (const candidate of sharedState.gates) {
            candidate.releaseSynchronously();
        }
    });
}

function isProcessAlive(pid: number): boolean {
    if (!Number.isInteger(pid) || pid <= 0) {
        return false;
    }
    try {
        process.kill(pid, 0);
        return true;
    } catch (error) {
        const code = (error as NodeJS.ErrnoException).code;
        return code === "EPERM";
    }
}

function processHostname(): string {
    if (typeof process === "undefined") {
        return "";
    }
    try {
        const os = (
            process as NodeJS.Process & {
                getBuiltinModule?: (name: string) => { hostname?: () => string };
            }
        ).getBuiltinModule?.("os");
        const hostname = os?.hostname?.();
        if (hostname != null && hostname.length > 0) {
            return hostname;
        }
    } catch {
        // Fall back to the environment below.
    }
    return process.env?.HOSTNAME ?? process.env?.COMPUTERNAME ?? "";
}

function parseJson<T>(raw: string): T | undefined {
    try {
        return JSON.parse(raw) as T;
    } catch {
        return undefined;
    }
}

function isSlotOwner(value: unknown): value is SlotOwner {
    if (value == null || typeof value !== "object") {
        return false;
    }
    const candidate = value as Partial<SlotOwner>;
    return (
        candidate.format === CONCURRENCY_STATE_FORMAT &&
        candidate.version === CONCURRENCY_STATE_VERSION &&
        typeof candidate.slot === "number" &&
        typeof candidate.token === "string" &&
        typeof candidate.pid === "number" &&
        typeof candidate.hostname === "string" &&
        typeof candidate.namespace === "string" &&
        typeof candidate.acquiredAt === "number" &&
        typeof candidate.expiresAt === "number"
    );
}

function isCooldownRecord(value: unknown): value is CooldownRecord {
    if (value == null || typeof value !== "object") {
        return false;
    }
    const candidate = value as Partial<CooldownRecord>;
    return (
        candidate.format === CONCURRENCY_STATE_FORMAT &&
        candidate.version === CONCURRENCY_STATE_VERSION &&
        typeof candidate.token === "string" &&
        typeof candidate.namespace === "string" &&
        typeof candidate.until === "number"
    );
}

/**
 * File-backed gate shared by every worker process that points at the same
 * state directory. A slot is a small JSON lease with the owner pid; a dead
 * pid or an expired lease is reclaimed on the next acquisition.
 */
export class TranscriptionConcurrency {
    private readonly config: ResolvedTranscriptionConcurrencyOptions;
    private readonly hostname: string;
    private readonly activeLeases: Set<InternalLease> = new Set<InternalLease>();
    private disposed = false;

    public constructor(options: TranscriptionConcurrencyOptions | number | boolean = {}) {
        const defaultNamespace = defaultConcurrencyNamespace();
        const resolved = resolveTranscriptionConcurrencyOptions(options, defaultNamespace);
        if (resolved === undefined) {
            throw new Error("TranscriptionConcurrency requires a maximum concurrency value");
        }
        this.config = resolved;
        this.hostname = processHostname();
        subscribeToProcessExit(this);
    }

    public get maxConcurrent(): number {
        return this.config.maxConcurrent;
    }

    public get stateDir(): string {
        return this.config.stateDir;
    }

    public get namespace(): string {
        return this.config.namespace;
    }

    public get options(): Readonly<ResolvedTranscriptionConcurrencyOptions> {
        return this.config;
    }

    /** Acquire a shared slot, waiting while all slots are leased by live workers. */
    public async acquire(options: AcquireOptions = {}): Promise<ConcurrencyLease> {
        if (this.disposed) {
            throw new Error("TranscriptionConcurrency has been disposed");
        }
        if (options.signal?.aborted) {
            throw options.signal.reason ?? new Error("The operation was aborted");
        }

        const fs = await this.requireFs();
        await this.ensureDirectory(fs);
        const timeoutMs = options.timeoutMs ?? this.config.queueTimeoutMs;
        const startedAt = this.config.now();

        for (;;) {
            if (this.disposed) {
                throw new Error("TranscriptionConcurrency has been disposed");
            }
            if (options.signal?.aborted) {
                throw options.signal.reason ?? new Error("The operation was aborted");
            }

            await this.waitForCooldown(options.signal);
            await this.reapStaleLeases(fs);
            const lease = await this.tryAcquireSlot(fs);
            if (lease !== undefined) {
                this.activeLeases.add(lease);
                this.startHeartbeat(fs, lease);
                return lease;
            }

            if (timeoutMs > 0 && this.config.now() - startedAt >= timeoutMs) {
                throw new ConcurrencyQueueTimeoutError(timeoutMs);
            }
            await sleepAbortable(
                this.config.pollIntervalMs + Math.floor(this.config.random() * this.config.pollIntervalMs),
                options.signal,
            );
        }
    }

    /** Run a task while holding one slot; the slot is returned on success, failure, or abort. */
    public async run<T>(task: (lease: ConcurrencyLease) => Promise<T> | T, options: AcquireOptions = {}): Promise<T> {
        const lease = await this.acquire(options);
        try {
            return await task(lease);
        } finally {
            await lease.release();
        }
    }

    /** Alias for `run`, useful when the gate is passed to a worker pool. */
    public async runWithSlot<T>(
        task: (lease: ConcurrencyLease) => Promise<T> | T,
        options: AcquireOptions = {},
    ): Promise<T> {
        return this.run(task, options);
    }

    /**
     * Record a rate-limit response in shared state. Every worker sees the
     * cooldown and waits it out before sending its next request.
     */
    public async noteRateLimit(input: RateLimitInput = {}): Promise<number> {
        const now = this.config.now();
        const delayMs = rateLimitDelayMs(
            input,
            {
                attempt: input.attempt,
                baseDelayMs: this.config.baseDelayMs,
                maxDelayMs: this.config.maxDelayMs,
                jitterFactor: this.config.jitterFactor,
                random: this.config.random,
            },
            now,
        );
        const fs = await this.requireFs();
        await this.ensureDirectory(fs);
        const token = `${process.pid}-${now}-${this.config.random().toString(36).slice(2)}`;
        const record: CooldownRecord = {
            format: CONCURRENCY_STATE_FORMAT,
            version: CONCURRENCY_STATE_VERSION,
            token,
            namespace: this.config.namespace,
            until: now + delayMs,
            recordedAt: now,
            delayMs,
        };
        try {
            await fs.writeFile(this.cooldownPath(token), JSON.stringify(record), {
                encoding: "utf8",
                flag: "wx",
                mode: 0o600,
            });
        } catch (error) {
            this.config.logger.warn("Could not record the shared transcription cooldown", error);
        }
        await this.removeExpiredCooldowns(fs, now);
        return delayMs;
    }

    /** Alias for `noteRateLimit`. */
    public async recordRateLimit(input: RateLimitInput = {}): Promise<number> {
        return this.noteRateLimit(input);
    }

    /** Block until no shared cooldown is active. Aborts without sending a request. */
    public async waitForCooldown(signal?: AbortSignal): Promise<void> {
        for (;;) {
            if (signal?.aborted) {
                throw signal.reason ?? new Error("The operation was aborted");
            }
            const fs = await this.requireFs();
            await this.ensureDirectory(fs);
            const now = this.config.now();
            const cooldownUntil = await this.readCooldownUntil(fs, now);
            if (cooldownUntil <= now) {
                return;
            }
            const spreadMs = Math.floor(this.config.random() * this.config.spreadMs);
            await sleepAbortable(cooldownUntil - now + spreadMs, signal);
        }
    }

    /** Alias for `waitForCooldown`. */
    public async waitForBackoff(signal?: AbortSignal): Promise<void> {
        return this.waitForCooldown(signal);
    }

    /**
     * Sleep for a process-local jitter slice. Retrying workers call this after
     * a 429 so they do not wake on the same tick even when they share a
     * cooldown deadline.
     */
    public async staggerAfterRateLimit(signal?: AbortSignal): Promise<number> {
        const delayMs = Math.floor(this.config.random() * this.config.spreadMs);
        if (delayMs > 0) {
            await sleepAbortable(delayMs, signal);
        }
        return delayMs;
    }

    public async snapshot(): Promise<ConcurrencySnapshot> {
        const fs = await this.requireFs();
        await this.ensureDirectory(fs);
        const now = this.config.now();
        const owners = await this.readLiveOwners(fs, now);
        const cooldownUntil = await this.readCooldownUntil(fs, now);
        return {
            namespace: this.config.namespace,
            stateDir: this.config.stateDir,
            maxConcurrent: this.config.maxConcurrent,
            active: owners.length,
            available: Math.max(0, this.config.maxConcurrent - owners.length),
            cooldownUntil,
            cooldownRemainingMs: Math.max(0, cooldownUntil - now),
            owners: owners.map((owner) => ({
                slot: owner.slot,
                pid: owner.pid,
                hostname: owner.hostname,
                acquiredAt: owner.acquiredAt,
                expiresAt: owner.expiresAt,
            })),
        };
    }

    /** Release every slot still held by this process. */
    public async dispose(): Promise<void> {
        this.disposed = true;
        sharedState.gates.delete(this);
        const leases = [...this.activeLeases];
        this.activeLeases.clear();
        await Promise.all(leases.map((lease) => lease.release()));
    }

    /** Best-effort synchronous cleanup used by the process exit hook. */
    public releaseSynchronously(): void {
        const fs = getConcurrencyFileSystemSync();
        const unlinkSync = (fs as (ConcurrencyFileSystem & { unlinkSync?: (path: string) => void }) | undefined)
            ?.unlinkSync;
        for (const lease of this.activeLeases) {
            if (lease.heartbeat !== undefined) {
                clearInterval(lease.heartbeat);
            }
            try {
                unlinkSync?.(lease.path);
            } catch {
                // The next worker will reclaim the slot from the dead pid/lease expiry.
            }
        }
        this.activeLeases.clear();
    }

    private async requireFs(): Promise<ConcurrencyFileSystem> {
        const fs = await getConcurrencyFileSystem();
        if (fs === undefined) {
            throw new ConcurrencyUnsupportedError();
        }
        return fs;
    }

    private async ensureDirectory(fs: ConcurrencyFileSystem): Promise<void> {
        await fs.mkdir(this.config.stateDir, { recursive: true, mode: 0o700 });
    }

    private slotPath(slot: number): string {
        return joinPath(this.config.stateDir, `slot-${slot}.json`);
    }

    private cooldownPath(token: string): string {
        return joinPath(this.config.stateDir, `cooldown-${token}.json`);
    }

    private async tryAcquireSlot(fs: ConcurrencyFileSystem): Promise<InternalLease | undefined> {
        const now = this.config.now();
        for (let slot = 0; slot < this.config.maxConcurrent; slot += 1) {
            const path = this.slotPath(slot);
            const token = `${process.pid}-${now}-${slot}-${this.config.random().toString(36).slice(2)}`;
            const owner: SlotOwner = {
                format: CONCURRENCY_STATE_FORMAT,
                version: CONCURRENCY_STATE_VERSION,
                slot,
                token,
                pid: process.pid,
                hostname: this.hostname,
                namespace: this.config.namespace,
                acquiredAt: now,
                expiresAt: now + this.config.leaseTtlMs,
            };
            try {
                await fs.writeFile(path, JSON.stringify(owner), {
                    encoding: "utf8",
                    flag: "wx",
                    mode: 0o600,
                });
                return this.makeLease(fs, path, owner);
            } catch (error) {
                if ((error as NodeJS.ErrnoException).code !== "EEXIST") {
                    throw error;
                }
            }
        }
        return undefined;
    }

    private makeLease(fs: ConcurrencyFileSystem, path: string, owner: SlotOwner): InternalLease {
        let released = false;
        const lease: InternalLease = {
            slot: owner.slot,
            token: owner.token,
            acquiredAt: owner.acquiredAt,
            expiresAt: owner.expiresAt,
            path,
            owner,
            heartbeat: undefined,
            get released(): boolean {
                return released;
            },
            release: async (): Promise<void> => {
                if (released) {
                    return;
                }
                released = true;
                this.activeLeases.delete(lease);
                if (lease.heartbeat !== undefined) {
                    clearInterval(lease.heartbeat);
                    lease.heartbeat = undefined;
                }
                try {
                    const current = await fs.readFile(path, "utf8");
                    const parsed = parseJson<SlotOwner>(current);
                    if (isSlotOwner(parsed) && parsed.token === owner.token) {
                        await fs.unlink(path);
                    }
                } catch (error) {
                    if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
                        this.config.logger.warn("Could not release the transcription slot", error);
                    }
                }
            },
        };
        return lease;
    }

    private startHeartbeat(fs: ConcurrencyFileSystem, lease: InternalLease): void {
        const intervalMs = Math.max(10, Math.floor(this.config.leaseTtlMs / 3));
        const timer = setInterval(() => {
            void this.touchLease(fs, lease);
        }, intervalMs);
        timer.unref?.();
        lease.heartbeat = timer;
    }

    private async touchLease(fs: ConcurrencyFileSystem, lease: InternalLease): Promise<void> {
        if (lease.released) {
            return;
        }
        try {
            const current = await fs.readFile(lease.path, "utf8");
            const parsed = parseJson<SlotOwner>(current);
            if (!isSlotOwner(parsed) || parsed.token !== lease.owner.token) {
                return;
            }
            const refreshed: SlotOwner = {
                ...parsed,
                expiresAt: this.config.now() + this.config.leaseTtlMs,
            };
            await fs.writeFile(lease.path, JSON.stringify(refreshed), {
                encoding: "utf8",
                flag: "w",
                mode: 0o600,
            });
        } catch (error) {
            if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
                this.config.logger.warn("Could not refresh the transcription slot lease", error);
            }
        }
    }

    private async reapStaleLeases(fs: ConcurrencyFileSystem): Promise<void> {
        const now = this.config.now();
        let files: string[];
        try {
            files = await fs.readdir(this.config.stateDir);
        } catch (error) {
            if ((error as NodeJS.ErrnoException).code === "ENOENT") {
                return;
            }
            throw error;
        }

        for (const name of files) {
            if (!name.startsWith("slot-") || !name.endsWith(".json")) {
                continue;
            }
            const path = joinPath(this.config.stateDir, name);
            try {
                const raw = await fs.readFile(path, "utf8");
                const owner = parseJson<SlotOwner>(raw);
                if (isSlotOwner(owner)) {
                    const sameHost =
                        owner.hostname.length === 0 || this.hostname.length === 0 || owner.hostname === this.hostname;
                    const dead = sameHost && !isProcessAlive(owner.pid);
                    if (dead || owner.expiresAt <= now) {
                        await this.unlinkIfPresent(fs, path);
                    }
                    continue;
                }

                // A partial write from a live creator must be allowed to finish.
                const stat = await fs.stat(path);
                if (now - stat.mtimeMs > this.config.staleLockMs) {
                    await this.unlinkIfPresent(fs, path);
                }
            } catch (error) {
                if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
                    this.config.logger.warn("Could not inspect a transcription slot lease", error);
                }
            }
        }
    }

    private async readLiveOwners(fs: ConcurrencyFileSystem, now: number): Promise<SlotOwner[]> {
        let files: string[];
        try {
            files = await fs.readdir(this.config.stateDir);
        } catch (error) {
            if ((error as NodeJS.ErrnoException).code === "ENOENT") {
                return [];
            }
            throw error;
        }
        const owners: SlotOwner[] = [];
        for (const name of files) {
            if (!name.startsWith("slot-") || !name.endsWith(".json")) {
                continue;
            }
            try {
                const raw = await fs.readFile(joinPath(this.config.stateDir, name), "utf8");
                const owner = parseJson<SlotOwner>(raw);
                const sameHost =
                    owner !== undefined &&
                    (owner.hostname.length === 0 || this.hostname.length === 0 || owner.hostname === this.hostname);
                if (
                    isSlotOwner(owner) &&
                    owner.namespace === this.config.namespace &&
                    owner.expiresAt > now &&
                    (!sameHost || isProcessAlive(owner.pid))
                ) {
                    owners.push(owner);
                }
            } catch {
                // Racing with release/reap; the next snapshot will see the settled state.
            }
        }
        return owners.sort((left, right) => left.slot - right.slot);
    }

    private async readCooldownUntil(fs: ConcurrencyFileSystem, now: number): Promise<number> {
        let files: string[];
        try {
            files = await fs.readdir(this.config.stateDir);
        } catch (error) {
            if ((error as NodeJS.ErrnoException).code === "ENOENT") {
                return now;
            }
            throw error;
        }
        let until = now;
        for (const name of files) {
            if (!name.startsWith("cooldown-") || !name.endsWith(".json")) {
                continue;
            }
            const path = joinPath(this.config.stateDir, name);
            try {
                const raw = await fs.readFile(path, "utf8");
                const record = parseJson<CooldownRecord>(raw);
                if (isCooldownRecord(record) && record.namespace === this.config.namespace) {
                    until = Math.max(until, record.until);
                    if (record.until <= now) {
                        await this.unlinkIfPresent(fs, path);
                    }
                } else if (isCooldownRecord(record) && record.until <= now) {
                    await this.unlinkIfPresent(fs, path);
                }
            } catch {
                // Another process may be creating or deleting the record.
            }
        }
        return until;
    }

    private async removeExpiredCooldowns(fs: ConcurrencyFileSystem, now: number): Promise<void> {
        let files: string[];
        try {
            files = await fs.readdir(this.config.stateDir);
        } catch {
            return;
        }
        for (const name of files) {
            if (!name.startsWith("cooldown-") || !name.endsWith(".json")) {
                continue;
            }
            const path = joinPath(this.config.stateDir, name);
            try {
                const record = parseJson<CooldownRecord>(await fs.readFile(path, "utf8"));
                if (isCooldownRecord(record) && record.until <= now) {
                    await this.unlinkIfPresent(fs, path);
                }
            } catch {
                // Racing with another worker; safe to leave for the next pass.
            }
        }
    }

    private async unlinkIfPresent(fs: ConcurrencyFileSystem, path: string): Promise<void> {
        try {
            await fs.unlink(path);
        } catch (error) {
            if ((error as NodeJS.ErrnoException).code !== "ENOENT") {
                throw error;
            }
        }
    }
}

/** Short aliases for callers that model this as a process-wide request gate. */
export {
    TranscriptionConcurrency as ConcurrencyGate,
    TranscriptionConcurrency as ConcurrencyCoordinator,
    TranscriptionConcurrency as FileConcurrencyGate,
    TranscriptionConcurrency as ProcessGate,
    TranscriptionConcurrency as RequestGate,
    TranscriptionConcurrency as TranscriptionGate,
    TranscriptionConcurrency as TranscriptionCoordinator,
};
