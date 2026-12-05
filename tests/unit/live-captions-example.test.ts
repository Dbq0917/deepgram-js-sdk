import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";

import {
    CaptionJournal,
    type CaptionRecord,
    CaptionStore,
    captionKey,
} from "../../examples/45-transcription-live-captions";

function resultsMessage({
    transcript,
    isFinal,
    start = 0,
    duration = 1,
    channel = 0,
}: {
    transcript: string;
    isFinal: boolean;
    start?: number;
    duration?: number;
    channel?: number;
}) {
    return {
        type: "Results",
        channel: { alternatives: [{ transcript }] },
        channel_index: [channel],
        is_final: isFinal,
        start,
        duration,
    };
}

describe("live captions example", () => {
    let workDir: string;
    let journalPath: string;

    beforeEach(() => {
        workDir = mkdtempSync(join(tmpdir(), "captions-"));
        journalPath = join(workDir, "captions.jsonl");
    });

    afterEach(() => {
        rmSync(workDir, { recursive: true, force: true });
    });

    function journalLines(): string[] {
        return readFileSync(journalPath, "utf8")
            .split("\n")
            .filter((line) => line.trim() !== "");
    }

    describe("interim vs final handling", () => {
        it("rewrites the pending line per interim instead of appending", () => {
            const store = CaptionStore.load(journalPath);

            store.ingest(resultsMessage({ transcript: "the", isFinal: false, start: 1 }));
            store.ingest(resultsMessage({ transcript: "the quick", isFinal: false, start: 1 }));
            const outcome = store.ingest(resultsMessage({ transcript: "the quick brown", isFinal: false, start: 1 }));

            expect(outcome).toEqual({ kind: "interim", channel: 0, text: "the quick brown" });
            expect(store.pendingLine()).toBe("the quick brown");
            expect(store.committed).toHaveLength(0);
        });

        it("commits the matching final exactly once and clears the pending line", () => {
            const store = CaptionStore.load(journalPath);

            store.ingest(resultsMessage({ transcript: "hello", isFinal: false, start: 1 }));
            store.ingest(resultsMessage({ transcript: "hello world", isFinal: false, start: 1 }));
            const outcome = store.ingest(
                resultsMessage({ transcript: "hello world", isFinal: true, start: 1, duration: 2 }),
            );

            expect(outcome.kind).toBe("final");
            expect(store.committed).toHaveLength(1);
            expect(store.committed[0]?.text).toBe("hello world");
            expect(store.committed[0]?.end).toBe(3);
            expect(store.pendingLine()).toBe("");
            expect(journalLines()).toHaveLength(1);
        });

        it("keeps pending lines per channel independent", () => {
            const store = CaptionStore.load(journalPath);

            store.ingest(resultsMessage({ transcript: "left", isFinal: false, start: 1, channel: 0 }));
            store.ingest(resultsMessage({ transcript: "right", isFinal: false, start: 2, channel: 1 }));
            store.ingest(resultsMessage({ transcript: "left final", isFinal: true, start: 1, channel: 0 }));

            expect(store.committed.map((record) => record.text)).toEqual(["left final"]);
            expect(store.pendingLine()).toBe("right");
        });

        it("ignores empty transcripts and non-Results messages", () => {
            const store = CaptionStore.load(journalPath);

            expect(store.ingest(resultsMessage({ transcript: "  ", isFinal: true })).kind).toBe("ignored");
            expect(store.ingest({ type: "Metadata" }).kind).toBe("ignored");
            expect(store.committed).toHaveLength(0);
        });
    });

    describe("idempotency", () => {
        it("drops a duplicate final instead of appending it again", () => {
            const store = CaptionStore.load(journalPath);
            const message = resultsMessage({ transcript: "same sentence", isFinal: true, start: 4 });

            expect(store.ingest(message).kind).toBe("final");
            const duplicate = store.ingest(message);

            expect(duplicate.kind).toBe("duplicate");
            expect(store.committed).toHaveLength(1);
            expect(journalLines()).toHaveLength(1);
        });

        it("treats a post-reconnect replay of the same audio as the same caption", () => {
            const store = CaptionStore.load(journalPath);

            // First connection commits the sentence at t=8s on the stream timeline.
            store.ingest(resultsMessage({ transcript: "resumed sentence", isFinal: true, start: 2 }), 6);
            // After a reconnect the connection clock restarts at 0; the replayed
            // final for the same audio realigns to the same timeline position.
            const replay = store.ingest(
                resultsMessage({ transcript: "resumed  sentence", isFinal: true, start: 2 }),
                6,
            );

            expect(replay.kind).toBe("duplicate");
            expect(store.committed).toHaveLength(1);
        });

        it("keeps genuinely different captions that share a start or a text", () => {
            const store = CaptionStore.load(journalPath);

            store.ingest(resultsMessage({ transcript: "yes", isFinal: true, start: 1 }));
            store.ingest(resultsMessage({ transcript: "yes", isFinal: true, start: 5 }));
            store.ingest(resultsMessage({ transcript: "no", isFinal: true, start: 1 }));

            expect(store.committed.map((record) => `${record.start}:${record.text}`)).toEqual([
                "1:yes",
                "5:yes",
                "1:no",
            ]);
        });
    });

    describe("closed store", () => {
        it("drops late results that arrive after close", () => {
            const store = CaptionStore.load(journalPath);
            store.ingest(resultsMessage({ transcript: "before close", isFinal: true, start: 1 }));
            store.close();

            expect(store.ingest(resultsMessage({ transcript: "late final", isFinal: true, start: 2 })).kind).toBe(
                "ignored",
            );
            expect(store.ingest(resultsMessage({ transcript: "late interim", isFinal: false, start: 2 })).kind).toBe(
                "ignored",
            );
            expect(store.committed.map((record) => record.text)).toEqual(["before close"]);
            expect(journalLines()).toHaveLength(1);
        });
    });

    describe("restart durability", () => {
        it("restores committed captions from the journal after a restart", () => {
            const first = CaptionStore.load(journalPath);
            first.ingest(resultsMessage({ transcript: "first", isFinal: true, start: 1 }));
            first.ingest(resultsMessage({ transcript: "second", isFinal: true, start: 3 }));

            const restarted = CaptionStore.load(journalPath);

            expect(restarted.committed.map((record) => record.text)).toEqual(["first", "second"]);
        });

        it("does not re-append captions re-delivered after a restart", () => {
            const first = CaptionStore.load(journalPath);
            first.ingest(resultsMessage({ transcript: "persisted", isFinal: true, start: 1 }));

            const restarted = CaptionStore.load(journalPath);
            const outcome = restarted.ingest(resultsMessage({ transcript: "persisted", isFinal: true, start: 1 }));

            expect(outcome.kind).toBe("duplicate");
            expect(restarted.committed).toHaveLength(1);
            expect(journalLines()).toHaveLength(1);
        });

        it("collapses duplicate records already present in the journal", () => {
            const record: CaptionRecord = { key: captionKey(1, "dup"), start: 1, end: 2, text: "dup" };
            writeFileSync(journalPath, `${JSON.stringify(record)}\n${JSON.stringify(record)}\n`);

            const store = CaptionStore.load(journalPath);

            expect(store.committed).toHaveLength(1);
        });
    });

    describe("crash-safe journal", () => {
        it("loses only the torn tail line when the file is truncated mid-write", () => {
            const store = CaptionStore.load(journalPath);
            store.ingest(resultsMessage({ transcript: "intact one", isFinal: true, start: 1 }));
            store.ingest(resultsMessage({ transcript: "intact two", isFinal: true, start: 3 }));
            // Simulate a crash mid-append: a partial JSON record at the tail.
            writeFileSync(journalPath, `${readFileSync(journalPath, "utf8")}{"key":"2.0|torn","sta`);

            const recovered = CaptionStore.load(journalPath);

            expect(recovered.committed.map((record) => record.text)).toEqual(["intact one", "intact two"]);
        });

        it("skips a corrupt line without taking down the rest of the file", () => {
            const good: CaptionRecord = { key: captionKey(1, "good"), start: 1, end: 2, text: "good" };
            const also: CaptionRecord = { key: captionKey(3, "also good"), start: 3, end: 4, text: "also good" };
            writeFileSync(
                journalPath,
                `${JSON.stringify(good)}\nnot json at all\n{"unexpected":"shape"}\n${JSON.stringify(also)}\n`,
            );

            const journal = new CaptionJournal(journalPath);

            expect(journal.load().map((record) => record.text)).toEqual(["good", "also good"]);
        });

        it("starts empty when the journal does not exist yet", () => {
            const journal = new CaptionJournal(join(workDir, "missing", "captions.jsonl"));

            expect(journal.load()).toEqual([]);
        });
    });

    describe("rendering", () => {
        it("renders committed captions plus the pending interim line", () => {
            const store = CaptionStore.load(journalPath);
            store.ingest(resultsMessage({ transcript: "committed", isFinal: true, start: 1, duration: 1 }));
            store.ingest(resultsMessage({ transcript: "in progress", isFinal: false, start: 2 }));

            expect(store.render()).toBe("[1.00s - 2.00s] committed\n[interim] in progress");
        });
    });
});
