/**
 * Options for the cross-process transcription concurrency gate.
 *
 * The gate is intentionally opt-in. Enable it on the client with
 * `concurrency: { maxConcurrent: 2 }` (or one of the aliases documented in
 * the README) when several worker processes share one Deepgram account.
 */
export interface TranscriptionConcurrencyOptions {
    /** Maximum number of in-flight transcription requests. */
    maxConcurrent?: number;
    /** Alias for `maxConcurrent`. */
    maxConcurrentTranscriptions?: number;
    /** Alias for `maxConcurrent`. */
    maxConcurrentRequests?: number;
    /** Alias for `maxConcurrent`. */
    maxConcurrentCalls?: number;
    /** Alias for `maxConcurrent`. */
    maxConcurrency?: number;
    /** Alias for `maxConcurrent`. */
    concurrencyLimit?: number;
    /** Alias for `maxConcurrent`. */
    capacity?: number;
    /** Alias for `maxConcurrent`. */
    maxInFlight?: number;
    /** Alias for `maxConcurrent`. */
    permits?: number;
    /** Alias for `maxConcurrent`. */
    limit?: number;
    /** Alias for `maxConcurrent`. */
    max?: number;
    /** Directory holding the shared slot/cooldown files. Defaults to a per-account directory under the OS temp dir. */
    stateDir?: string;
    /** Alias for `stateDir`. */
    stateDirectory?: string;
    /** Alias for `stateDir`. */
    directory?: string;
    /** Alias for `stateDir`. */
    dir?: string;
    /** Alias for `stateDir`; the path is used as the shared slot directory. */
    stateFile?: string;
    /** Alias for `stateDir`. */
    lockDir?: string;
    /** Alias for `stateDir`. */
    lockFile?: string;
    /** Alias for `stateDir`. */
    statePath?: string;
    /** Alias for `stateDir`. */
    path?: string;
    /**
     * Identity shared by the worker processes. Workers using the same account
     * and host get the same namespace by default; set this explicitly when
     * clients use custom auth providers or several projects share a temp dir.
     */
    namespace?: string;
    /** Alias for `namespace`. */
    accountId?: string;
    /** Alias for `namespace`. */
    key?: string;
    /** Which requests the gate covers. Defaults to REST transcription endpoints. */
    scope?: "transcription" | "all";
    /** Maximum time to wait for a free slot, in milliseconds. 0 waits until a slot is free. */
    queueTimeoutMs?: number;
    /** Alias for `queueTimeoutMs`. */
    waitTimeoutMs?: number;
    /** Poll interval while waiting for a free slot, in milliseconds. Defaults to 25. */
    pollIntervalMs?: number;
    /** Alias for `pollIntervalMs`. */
    pollMs?: number;
    /** Lease lifetime without a heartbeat, in milliseconds. Defaults to 30 minutes. */
    leaseTtlMs?: number;
    /** Alias for `leaseTtlMs`. */
    ttlMs?: number;
    /** Age after which an unreadable slot file may be treated as abandoned, in milliseconds. Defaults to 5 seconds. */
    staleLockMs?: number;
    /** Base delay after a rate-limit response, in milliseconds. Defaults to 1 second. */
    baseDelayMs?: number;
    /** Alias for `baseDelayMs`. */
    backoffBaseDelayMs?: number;
    /** Maximum rate-limit backoff, in milliseconds. Defaults to 60 seconds. */
    maxDelayMs?: number;
    /** Alias for `maxDelayMs`. */
    backoffMaxDelayMs?: number;
    /** Fraction of symmetric jitter applied to a backoff. Defaults to 0.25. */
    jitterFactor?: number;
    /** Alias for `jitterFactor`. */
    backoffJitter?: number;
    /**
     * Extra per-process wait spread after a shared cooldown, in milliseconds.
     * Defaults to 250. This keeps workers from retrying on the same tick.
     */
    spreadMs?: number;
    /** Alias for `spreadMs`. */
    backoffSpreadMs?: number;
    /** Clock seam, defaults to `Date.now`. */
    now?: () => number;
    /** Random source returning a value in `[0, 1)`, defaults to `Math.random`. */
    random?: () => number;
    /** Logger for recoverable coordination failures. */
    logger?: ConcurrencyLogger;
}

export interface ConcurrencyLogger {
    warn(message: string, details?: unknown): void;
}

export interface ResolvedTranscriptionConcurrencyOptions {
    maxConcurrent: number;
    stateDir: string;
    namespace: string;
    scope: "transcription" | "all";
    queueTimeoutMs: number;
    pollIntervalMs: number;
    leaseTtlMs: number;
    staleLockMs: number;
    baseDelayMs: number;
    maxDelayMs: number;
    jitterFactor: number;
    spreadMs: number;
    now: () => number;
    random: () => number;
    logger: ConcurrencyLogger;
}

export interface AcquireOptions {
    /** Cancels the wait without sending the request. */
    signal?: AbortSignal;
    /** Per-acquire override of `queueTimeoutMs`. */
    timeoutMs?: number;
}

export interface ConcurrencyLease {
    readonly slot: number;
    readonly token: string;
    readonly acquiredAt: number;
    readonly expiresAt: number;
    readonly released: boolean;
    /** Return the slot. Idempotent; safe to call after a failure or abort. */
    release(): Promise<void>;
}

export interface RateLimitInput {
    statusCode?: number;
    headers?: Headers | Record<string, string | null | undefined>;
    /** 0-based retry attempt. Defaults to 0. */
    attempt?: number;
    /** Explicit delay, used by tests or custom transports. */
    retryAfterMs?: number;
}

export interface ConcurrencySnapshot {
    namespace: string;
    stateDir: string;
    maxConcurrent: number;
    active: number;
    available: number;
    cooldownUntil: number;
    cooldownRemainingMs: number;
    owners: Array<{
        slot: number;
        pid: number;
        hostname: string;
        acquiredAt: number;
        expiresAt: number;
    }>;
}

export interface BackoffOptions {
    attempt?: number;
    baseDelayMs?: number;
    maxDelayMs?: number;
    jitterFactor?: number;
    random?: () => number;
    retryAfterMs?: number;
}
