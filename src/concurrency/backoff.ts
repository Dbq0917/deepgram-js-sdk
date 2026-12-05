import type { BackoffOptions, RateLimitInput } from "./types.js";

export const DEFAULT_BACKOFF_BASE_DELAY_MS: number = 1_000;
export const DEFAULT_BACKOFF_MAX_DELAY_MS: number = 60_000;
export const DEFAULT_BACKOFF_JITTER_FACTOR: number = 0.25;
export const DEFAULT_BACKOFF_SPREAD_MS: number = 250;

function headerValue(
    headers: Headers | Record<string, string | null | undefined> | undefined,
    name: string,
): string | null {
    if (headers == null) {
        return null;
    }
    if (typeof (headers as Headers).get === "function") {
        return (headers as Headers).get(name);
    }
    const record = headers as Record<string, string | null | undefined>;
    const key = Object.keys(record).find((candidate) => candidate.toLowerCase() === name.toLowerCase());
    return key == null ? null : (record[key] ?? null);
}

/** Parse a numeric `Retry-After`, an HTTP-date, or `X-RateLimit-Reset` seconds. */
export function retryAfterMsFromHeaders(
    headers: Headers | Record<string, string | null | undefined> | undefined,
    now: number = Date.now(),
): number | undefined {
    const retryAfter = headerValue(headers, "Retry-After");
    if (retryAfter != null && retryAfter.length > 0) {
        const seconds = Number(retryAfter);
        if (Number.isFinite(seconds) && seconds > 0) {
            return seconds * 1000;
        }
        const date = new Date(retryAfter);
        if (!Number.isNaN(date.getTime())) {
            const delay = date.getTime() - now;
            if (delay > 0) {
                return delay;
            }
        }
    }

    const reset = headerValue(headers, "X-RateLimit-Reset");
    if (reset != null && reset.length > 0) {
        const seconds = Number(reset);
        if (Number.isFinite(seconds)) {
            // Some servers send epoch seconds, others send a relative number.
            const absolute = seconds > 1_000_000_000 ? seconds * 1000 - now : seconds * 1000;
            if (absolute > 0) {
                return absolute;
            }
        }
    }
    return undefined;
}

/**
 * Exponential backoff with symmetric jitter. `attempt` is 0-based, so the
 * first retry uses `baseDelayMs`.
 */
export function backoffDelayMs(options: BackoffOptions = {}): number {
    const attempt = Math.max(0, Math.floor(options.attempt ?? 0));
    const baseDelayMs = Math.max(0, options.baseDelayMs ?? DEFAULT_BACKOFF_BASE_DELAY_MS);
    const maxDelayMs = Math.max(0, options.maxDelayMs ?? DEFAULT_BACKOFF_MAX_DELAY_MS);
    const jitterFactor = Math.max(0, Math.min(1, options.jitterFactor ?? DEFAULT_BACKOFF_JITTER_FACTOR));
    const random = options.random ?? Math.random;

    if (options.retryAfterMs !== undefined && options.retryAfterMs > 0) {
        return Math.min(options.retryAfterMs, maxDelayMs);
    }

    const exponential = Math.min(baseDelayMs * 2 ** attempt, maxDelayMs);
    if (jitterFactor === 0) {
        return exponential;
    }
    const jitter = exponential * jitterFactor * (random() * 2 - 1);
    return Math.max(0, Math.min(maxDelayMs, Math.round(exponential + jitter)));
}

export function rateLimitDelayMs(input: RateLimitInput, options: BackoffOptions, now: number): number {
    const headerDelay = retryAfterMsFromHeaders(input.headers, now);
    return backoffDelayMs({
        ...options,
        attempt: input.attempt,
        retryAfterMs: input.retryAfterMs ?? headerDelay,
    });
}

/** Abort-aware sleep. The timer and listener are always cleaned up. */
export function sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
    if (ms <= 0) {
        if (signal?.aborted) {
            return Promise.reject(signal.reason ?? new Error("The operation was aborted"));
        }
        return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
        if (signal?.aborted) {
            reject(signal.reason ?? new Error("The operation was aborted"));
            return;
        }

        const onAbort = (): void => {
            clearTimeout(timer);
            signal?.removeEventListener("abort", onAbort);
            reject(signal?.reason ?? new Error("The operation was aborted"));
        };
        const timer = setTimeout(() => {
            signal?.removeEventListener("abort", onAbort);
            resolve();
        }, ms);
        signal?.addEventListener("abort", onAbort, { once: true });
    });
}
