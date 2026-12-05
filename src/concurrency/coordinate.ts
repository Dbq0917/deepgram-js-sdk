import type { BaseClientOptions } from "../BaseClient.js";
import { getFetchFn } from "../core/fetcher/getFetchFn.js";
import type { APIResponse, Fetcher, FetchFunction } from "../core/index.js";
import {
    defaultConcurrencyNamespace,
    resolveTranscriptionConcurrencyOptions,
    TranscriptionConcurrency,
} from "./gate.js";
import type { ResolvedTranscriptionConcurrencyOptions } from "./types.js";

const COORDINATED_FETCHER = Symbol.for("@deepgram/sdk/coordinated-fetcher");
const CONCURRENCY_GATE = Symbol.for("@deepgram/sdk/transcription-concurrency");

type MarkedFetchFunction = FetchFunction & {
    [COORDINATED_FETCHER]?: true;
    [CONCURRENCY_GATE]?: TranscriptionConcurrency;
};

function hasEnvConcurrencyConfig(): boolean {
    if (typeof process === "undefined") {
        return false;
    }
    return [
        "DEEPGRAM_MAX_CONCURRENT_TRANSCRIPTIONS",
        "DEEPGRAM_TRANSCRIPTION_CONCURRENCY",
        "DEEPGRAM_MAX_CONCURRENT_REQUESTS",
        "DEEPGRAM_MAX_CONCURRENT_CALLS",
        "DEEPGRAM_MAX_CONCURRENCY",
        "DEEPGRAM_CONCURRENCY",
    ].some((name) => process.env?.[name] != null && process.env[name] !== "");
}

function supplierString(value: unknown): string | undefined {
    return typeof value === "string" && value.length > 0 ? value : undefined;
}

function baseUrlString(options: BaseClientOptions): string | undefined {
    const direct = supplierString(options.baseUrl);
    if (direct !== undefined) {
        return direct;
    }
    const environment = options.environment;
    if (environment != null && typeof environment === "object" && !(environment instanceof Promise)) {
        return supplierString((environment as { base?: unknown }).base);
    }
    return undefined;
}

function accountNamespace(options: BaseClientOptions): string {
    const authOptions =
        options.auth != null && typeof options.auth === "object" ? (options.auth as { apiKey?: unknown }) : undefined;
    const apiKey =
        supplierString((options as { apiKey?: unknown }).apiKey) ??
        supplierString(authOptions?.apiKey) ??
        (typeof process !== "undefined" ? process.env?.DEEPGRAM_API_KEY : undefined) ??
        (typeof process !== "undefined" ? process.env?.DEEPGRAM_ACCESS_TOKEN : undefined);
    return defaultConcurrencyNamespace(apiKey, baseUrlString(options));
}

/**
 * Resolve the client-level concurrency option. `concurrency: false` is an
 * explicit opt-out even when a DEEPGRAM_* environment variable is present.
 */
export function resolveClientTranscriptionConcurrency(
    options: BaseClientOptions,
): ResolvedTranscriptionConcurrencyOptions | undefined {
    const raw = options as BaseClientOptions & {
        concurrency?: boolean | number | import("./types.js").TranscriptionConcurrencyOptions;
        transcriptionConcurrency?: boolean | number | import("./types.js").TranscriptionConcurrencyOptions;
        requestConcurrency?: boolean | number | import("./types.js").TranscriptionConcurrencyOptions;
        maxConcurrentTranscriptions?: number;
        maxConcurrentRequests?: number;
        maxConcurrentCalls?: number;
        maxConcurrency?: number;
        concurrencyLimit?: number;
        maxInFlight?: number;
    };

    if (raw.concurrency === false || raw.transcriptionConcurrency === false || raw.requestConcurrency === false) {
        return undefined;
    }

    let input: boolean | number | import("./types.js").TranscriptionConcurrencyOptions | undefined =
        raw.concurrency ?? raw.transcriptionConcurrency ?? raw.requestConcurrency;
    const max =
        raw.maxConcurrentTranscriptions ??
        raw.maxConcurrentRequests ??
        raw.maxConcurrentCalls ??
        raw.maxConcurrency ??
        raw.concurrencyLimit ??
        raw.maxInFlight;
    if (input === undefined) {
        if (max !== undefined) {
            input = { maxConcurrent: max };
        } else if (hasEnvConcurrencyConfig()) {
            input = {};
        }
    } else if (
        max !== undefined &&
        typeof input === "object" &&
        input.maxConcurrent === undefined &&
        input.maxConcurrentTranscriptions === undefined &&
        input.maxConcurrentRequests === undefined &&
        input.maxConcurrentCalls === undefined &&
        input.maxConcurrency === undefined &&
        input.concurrencyLimit === undefined &&
        input.capacity === undefined &&
        input.maxInFlight === undefined &&
        input.permits === undefined &&
        input.limit === undefined &&
        input.max === undefined
    ) {
        input = { ...input, maxConcurrent: max };
    }
    return resolveTranscriptionConcurrencyOptions(input, accountNamespace(options));
}

function pathnameOf(url: string): string {
    const query = url.indexOf("?");
    const hash = url.indexOf("#");
    let end = url.length;
    if (query >= 0) {
        end = Math.min(end, query);
    }
    if (hash >= 0) {
        end = Math.min(end, hash);
    }
    return url.slice(0, end);
}

/** REST recording transcription endpoints (`POST /v1/listen` and `/v2/listen`). */
export function isTranscriptionRequestUrl(url: string): boolean {
    return /\/v[12]\/listen(?:[/])?$/i.test(pathnameOf(url));
}

function responseCooldownInput(response: Response): {
    statusCode: number;
    headers: Headers;
} | null {
    return response.status === 429 ? { statusCode: response.status, headers: response.headers } : null;
}

/**
 * Wrap an SDK fetcher so matching requests take a shared slot before any
 * network call. The slot is released in `finally`, and a 429 writes a shared
 * cooldown that all workers observe before their next attempt.
 */
export function createCoordinatedFetcher(
    inner: FetchFunction,
    gate: TranscriptionConcurrency,
    scope: "transcription" | "all",
): FetchFunction {
    const coordinated = (async <R>(args: Fetcher.Args): Promise<APIResponse<R, Fetcher.Error>> => {
        if (scope !== "all" && !isTranscriptionRequestUrl(args.url)) {
            return inner<R>(args);
        }

        const signal = args.abortSignal;
        if (signal?.aborted) {
            throw signal.reason ?? new Error("The operation was aborted");
        }

        const lease = await gate.acquire({ signal });
        let attempt = 0;
        let recordedFromFetch = false;
        try {
            if (signal?.aborted) {
                throw signal.reason ?? new Error("The operation was aborted");
            }
            const baseFetch = args.fetchFn ?? (await getFetchFn());
            const coordinatedFetch: typeof fetch = async (input, init) => {
                const requestSignal = init?.signal ?? signal;
                await gate.waitForCooldown(requestSignal);
                const attemptIndex = attempt;
                attempt += 1;
                const response = await baseFetch(input, init);
                const cooldown = responseCooldownInput(response);
                if (cooldown !== null) {
                    recordedFromFetch = true;
                    await gate.noteRateLimit({ ...cooldown, attempt: attemptIndex });
                    if ((args.maxRetries ?? 2) > 0) {
                        await gate.staggerAfterRateLimit(requestSignal);
                    }
                }
                return response;
            };

            const result = await inner<R>({ ...args, fetchFn: coordinatedFetch });
            if (
                !recordedFromFetch &&
                !result.ok &&
                result.error.reason === "status-code" &&
                result.error.statusCode === 429
            ) {
                await gate.noteRateLimit({
                    statusCode: result.error.statusCode,
                    headers: result.rawResponse.headers as unknown as Headers,
                    attempt: Math.max(0, attempt - 1),
                });
                if ((args.maxRetries ?? 2) > 0) {
                    await gate.staggerAfterRateLimit(signal);
                }
            }
            return result;
        } finally {
            await lease.release();
        }
    }) as MarkedFetchFunction;

    coordinated[COORDINATED_FETCHER] = true;
    coordinated[CONCURRENCY_GATE] = gate;
    return coordinated;
}

export function isCoordinatedFetcher(fetcher: FetchFunction | undefined): boolean {
    return fetcher != null && (fetcher as MarkedFetchFunction)[COORDINATED_FETCHER] === true;
}

export function getTranscriptionConcurrency(fetcher: FetchFunction | undefined): TranscriptionConcurrency | undefined {
    return fetcher == null ? undefined : (fetcher as MarkedFetchFunction)[CONCURRENCY_GATE];
}

/**
 * Mutate normalized client options so all nested generated clients reuse one
 * coordinated fetcher. Nested clients call the normalizer again, so the
 * marker makes the operation idempotent.
 */
export function applyClientTranscriptionCoordination<T extends BaseClientOptions>(
    options: T,
    fallbackFetcher: FetchFunction,
): void {
    const current = options.fetcher;
    if (isCoordinatedFetcher(current)) {
        return;
    }
    const config = resolveClientTranscriptionConcurrency(options);
    if (config === undefined) {
        return;
    }
    const gate = new TranscriptionConcurrency(config);
    (options as T & { fetcher?: FetchFunction }).fetcher = createCoordinatedFetcher(
        current ?? fallbackFetcher,
        gate,
        config.scope,
    );
}
