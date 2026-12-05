/**
 * Example: Durable, Idempotent Live Captions
 *
 * A live-caption feed is only useful if the caption list itself is
 * trustworthy. Naive pipelines break in five characteristic ways:
 *
 *   1. The connection drops and reconnects, and the last sentence — or the
 *      whole transcript — is appended a second time.
 *   2. Interim and final results for the same sentence arrive interleaved,
 *      so the sentence appears to rewrite itself over and over.
 *   3. The window is closed, but late-arriving results keep landing in the
 *      list.
 *   4. The process restarts and every prior caption is gone.
 *   5. The process dies mid-save, the file is truncated, and on restart the
 *      whole archive fails to load.
 *
 * This example fixes all five with a small caption store in front of the
 * Deepgram stream:
 *
 *   - Idempotent finals. Every final result is keyed by its position on the
 *     stream timeline plus its normalized text. A duplicate delivery — from
 *     a reconnect, a replay, or a retry — is a no-op, never a second entry.
 *     Compose this with the reconnection strategy from
 *     examples/41-transcription-live-reconnect.ts and replays stay harmless.
 *   - Interims update in place. An interim result only replaces the pending
 *     line for its own channel; it never appends. The matching final commits
 *     exactly once and clears the pending line.
 *   - Closed means closed. Once the store is closed (window closed, stream
 *     ended), late results are dropped instead of appended.
 *   - Durable across restarts. Finals are appended to a JSONL journal the
 *     moment they commit. On startup the journal is reloaded, so prior
 *     captions — and their dedup keys — survive a process restart.
 *   - Crash-safe tail. The journal is append-only, one JSON record per line.
 *     A crash mid-write can only tear the last line; the loader skips
 *     unparsable lines and keeps every intact record.
 *
 * Docs:
 * - https://developers.deepgram.com/docs/live-streaming-audio
 * - https://developers.deepgram.com/docs/understanding-end-of-speech-detection-while-live-streaming-audio
 */

const { DeepgramClient } = require("../dist/cjs/index.js");
const { appendFileSync, createReadStream, existsSync, mkdirSync, readFileSync } = require("fs");
const { dirname, join } = require("path");

// ---------------------------------------------------------------------------
// Caption identity
// ---------------------------------------------------------------------------

/** A committed (final) caption. This is the shape persisted to the journal. */
export interface CaptionRecord {
    /** Stable dedup key: timeline bucket + normalized text. */
    key: string;
    /** Start of the caption, in seconds, on the stream-wide timeline. */
    start: number;
    /** End of the caption, in seconds, on the stream-wide timeline. */
    end: number;
    /** Final transcript text. */
    text: string;
}

/** Collapse whitespace and case so retried deliveries of one sentence match. */
function normalizeTranscript(text: string): string {
    return text.trim().replace(/\s+/g, " ").toLowerCase();
}

/**
 * Build the idempotency key for a final result.
 *
 * The same audio re-transcribed after a reconnect lands in the same 100ms
 * timeline bucket with the same normalized text, so the replayed final
 * produces the same key and is dropped. Two genuinely different sentences
 * differ in bucket, text, or both, so real captions are never collapsed.
 */
export function captionKey(startSec: number, text: string): string {
    const bucket = (Math.round(startSec * 10) / 10).toFixed(1);
    return `${bucket}|${normalizeTranscript(text)}`;
}

// ---------------------------------------------------------------------------
// Journal: append-only JSONL persistence
// ---------------------------------------------------------------------------

function isCaptionRecord(value: unknown): value is CaptionRecord {
    if (typeof value !== "object" || value === null) {
        return false;
    }
    const record = value as Record<string, unknown>;
    return (
        typeof record.key === "string" &&
        typeof record.start === "number" &&
        typeof record.end === "number" &&
        typeof record.text === "string"
    );
}

/**
 * Append-only JSONL journal for committed captions.
 *
 * Appends are single-line writes, so a crash can only tear the final line.
 * Loading skips unparsable lines instead of failing the whole file: a
 * truncated tail costs exactly one record, never the archive.
 */
export class CaptionJournal {
    constructor(readonly path: string) {
        mkdirSync(dirname(path), { recursive: true });
    }

    append(record: CaptionRecord): void {
        appendFileSync(this.path, `${JSON.stringify(record)}\n`);
    }

    load(): CaptionRecord[] {
        if (!existsSync(this.path)) {
            return [];
        }
        const records: CaptionRecord[] = [];
        for (const line of readFileSync(this.path, "utf8").split("\n")) {
            if (line.trim() === "") {
                continue;
            }
            let parsed: unknown;
            try {
                parsed = JSON.parse(line);
            } catch {
                // Torn write from a crash mid-append. Drop the bad line and
                // keep going — the intact records are still good.
                continue;
            }
            if (isCaptionRecord(parsed)) {
                records.push(parsed);
            }
        }
        return records;
    }
}

// ---------------------------------------------------------------------------
// Caption store
// ---------------------------------------------------------------------------

export type CaptionServerMessage = {
    type: string;
    channel?: { alternatives?: Array<{ transcript?: string }> };
    channel_index?: number[];
    duration?: number;
    is_final?: boolean;
    start?: number;
};

export type IngestOutcome =
    | { kind: "interim"; channel: number; text: string }
    | { kind: "final"; record: CaptionRecord }
    | { kind: "duplicate"; key: string }
    | { kind: "ignored" };

/**
 * The caption list itself. Owns the committed captions, the per-channel
 * pending (interim) line, the dedup set, and the closed flag.
 */
export class CaptionStore {
    private committedRecords: CaptionRecord[] = [];
    private seenKeys = new Set<string>();
    private pendingByChannel = new Map<number, { start: number; text: string }>();
    private closedFlag = false;

    private constructor(
        private readonly journal: CaptionJournal,
        private readonly onCommit?: (record: CaptionRecord) => void,
    ) {}

    /** Open a store on a journal file, restoring any previously committed captions. */
    static load(journalPath: string, onCommit?: (record: CaptionRecord) => void): CaptionStore {
        const journal = new CaptionJournal(journalPath);
        const store = new CaptionStore(journal, onCommit);
        for (const record of journal.load()) {
            // The journal itself may hold duplicates written by an older,
            // non-idempotent writer; collapse them on load.
            if (store.seenKeys.has(record.key)) {
                continue;
            }
            store.seenKeys.add(record.key);
            store.committedRecords.push(record);
        }
        return store;
    }

    get closed(): boolean {
        return this.closedFlag;
    }

    get committed(): readonly CaptionRecord[] {
        return this.committedRecords;
    }

    /**
     * Fold one server message into the caption list.
     *
     * `timestampOffsetSec` is the stream-wide offset of the current
     * connection (see examples/41-transcription-live-reconnect.ts): each
     * reconnect restarts result timestamps at 0, and the offset realigns
     * them so a replayed final produces the key it produced the first time.
     */
    ingest(data: CaptionServerMessage, timestampOffsetSec = 0): IngestOutcome {
        if (this.closedFlag || data.type !== "Results") {
            return { kind: "ignored" };
        }
        const transcript = data.channel?.alternatives?.[0]?.transcript?.trim();
        if (!transcript) {
            // Empty results (VAD silence, keep-alive finals) carry no caption.
            return { kind: "ignored" };
        }
        const channel = data.channel_index?.[0] ?? 0;
        const start = timestampOffsetSec + (data.start ?? 0);

        if (!data.is_final) {
            // Interim: replace this channel's pending line, append nothing.
            this.pendingByChannel.set(channel, { start, text: transcript });
            return { kind: "interim", channel, text: transcript };
        }

        const key = captionKey(start, transcript);
        this.pendingByChannel.delete(channel);
        if (this.seenKeys.has(key)) {
            // Duplicate delivery (reconnect replay, retry): idempotent no-op.
            return { kind: "duplicate", key };
        }
        const record: CaptionRecord = { key, start, end: start + (data.duration ?? 0), text: transcript };
        // Persist before exposing: a crash after this point loses nothing
        // already committed, and a crash during it only tears the tail line.
        this.journal.append(record);
        this.seenKeys.add(key);
        this.committedRecords.push(record);
        this.onCommit?.(record);
        return { kind: "final", record };
    }

    /** Stop accepting results. Late arrivals after close are dropped. */
    close(): void {
        this.closedFlag = true;
        this.pendingByChannel.clear();
    }

    /** The current interim line, if any — the one line a renderer may rewrite. */
    pendingLine(): string {
        const pending = [...this.pendingByChannel.values()].sort((a, b) => a.start - b.start);
        return pending.map((entry) => entry.text).join(" ");
    }

    /** The full caption list: committed finals plus the pending interim line. */
    render(): string {
        const lines = this.committedRecords.map(
            (record) => `[${record.start.toFixed(2)}s - ${record.end.toFixed(2)}s] ${record.text}`,
        );
        const pending = this.pendingLine();
        if (pending) {
            lines.push(`[interim] ${pending}`);
        }
        return lines.join("\n");
    }
}

// ---------------------------------------------------------------------------
// Live wiring
// ---------------------------------------------------------------------------

export interface CaptionConnection {
    on(event: "open", listener: () => void): void;
    on(event: "message", listener: (data: CaptionServerMessage) => void): void;
    on(event: "error", listener: (error: Error) => void): void;
    on(event: "close", listener: () => void): void;
    connect(): void;
    waitForOpen(): Promise<void>;
    sendMedia(chunk: Uint8Array): void;
    sendFinalize(message: { type: "Finalize" }): void;
    close(): void;
}

export interface CaptionExampleOptions {
    connectionFactory?: () => Promise<CaptionConnection>;
    journalPath?: string;
}

function log(message: string) {
    console.log(`[${new Date().toISOString()}] ${message}`);
}

export async function main({ connectionFactory, journalPath }: CaptionExampleOptions = {}) {
    const journalFile = journalPath ?? process.env.CAPTIONS_JOURNAL ?? join(process.cwd(), "captions.jsonl");

    // Restore prior captions first: a restarted process continues the same
    // caption list instead of starting from empty, and the restored dedup
    // keys make re-delivered finals no-ops.
    const store = CaptionStore.load(journalFile, (record) => {
        log(`Final [${record.start.toFixed(2)}s - ${record.end.toFixed(2)}s]: ${record.text}`);
    });
    if (store.committed.length > 0) {
        log(`Restored ${store.committed.length} caption(s) from ${journalFile}`);
    }

    const deepgramClient = new DeepgramClient({
        apiKey: process.env.DEEPGRAM_API_KEY,
    });
    const factory =
        connectionFactory ??
        (async () => {
            return (await deepgramClient.listen.v1.createConnection({
                model: "nova-3",
                language: "en",
                smart_format: "true",
                interim_results: "true",
            })) as unknown as CaptionConnection;
        });

    const connection = await factory();

    connection.on("open", () => {
        log("Connection opened");
    });

    connection.on("message", (data) => {
        // The store drops everything once closed, so results that arrive
        // after shutdown never reach the caption list.
        const outcome = store.ingest(data);
        if (outcome.kind === "interim") {
            // Rewrite one line in place instead of appending per interim.
            process.stdout.write(`\rInterim: ${store.pendingLine()}   `);
        } else if (outcome.kind === "final") {
            process.stdout.write("\r");
        } else if (outcome.kind === "duplicate") {
            log("Duplicate final ignored (idempotent replay)");
        }
    });

    connection.on("error", (error) => {
        log(`Connection error: ${error.message || error}`);
    });

    connection.on("close", () => {
        // Closed means closed: late results from a lingering socket are dropped.
        store.close();
        log(`Connection closed — ${store.committed.length} caption(s) persisted to ${journalFile}`);
    });

    process.on("SIGINT", () => {
        log("SIGINT — closing connection");
        connection.close();
    });

    connection.connect();
    await connection.waitForOpen();

    const audioStream = createReadStream(join(__dirname, "spacewalk.wav"));
    audioStream.on("data", (chunk: Uint8Array) => {
        connection.sendMedia(chunk);
    });
    audioStream.on("end", () => {
        connection.sendFinalize({ type: "Finalize" });
    });

    // Safety net so the example cannot run forever (e.g. in CI).
    setTimeout(() => {
        connection.close();
    }, 60000);
}

if (require.main === module) {
    main().catch((error) => {
        console.error("Fatal error:", error);
        process.exitCode = 1;
    });
}
