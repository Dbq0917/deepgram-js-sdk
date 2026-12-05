import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { DeepgramClient } from "../../../src";
import {
    backoffDelayMs,
    CONCURRENCY_STATE_FORMAT,
    CONCURRENCY_STATE_VERSION,
    ConcurrencyQueueTimeoutError,
    defaultStateDirectory,
    TranscriptionConcurrency,
} from "../../../src/concurrency";

const tempDirs: string[] = [];

function tempDir(): string {
    const dir = mkdtempSync(path.join(tmpdir(), "deepgram-concurrency-"));
    tempDirs.push(dir);
    return dir;
}

function writeLease(
    dir: string,
    owner: { slot?: number; pid: number; hostname: string; expiresAt: number; namespace: string },
): void {
    const slot = owner.slot ?? 0;
    const token = `test-${owner.pid}-${slot}`;
    writeFileSync(
        path.join(dir, `slot-${slot}.json`),
        JSON.stringify({
            format: CONCURRENCY_STATE_FORMAT,
            version: CONCURRENCY_STATE_VERSION,
            slot,
            token,
            pid: owner.pid,
            hostname: owner.hostname,
            namespace: owner.namespace,
            acquiredAt: Date.now(),
            expiresAt: owner.expiresAt,
        }),
    );
}

afterEach(() => {
    for (const dir of tempDirs.splice(0)) {
        rmSync(dir, { recursive: true, force: true });
    }
});

describe("TranscriptionConcurrency", () => {
    it("shares one bounded slot pool between two client instances", async () => {
        const dir = tempDir();
        const options = {
            maxConcurrent: 2,
            stateDir: dir,
            namespace: "account",
            pollIntervalMs: 5,
            leaseTtlMs: 5_000,
        } as const;
        const first = new TranscriptionConcurrency(options);
        const second = new TranscriptionConcurrency(options);
        let active = 0;
        let peak = 0;

        const task = async (): Promise<void> => {
            active += 1;
            peak = Math.max(peak, active);
            await new Promise((resolve) => setTimeout(resolve, 25));
            active -= 1;
        };

        await Promise.all([
            first.run(task),
            second.run(task),
            first.run(task),
            second.run(task),
            first.run(task),
            second.run(task),
        ]);

        expect(peak).toBeLessThanOrEqual(2);
        expect(active).toBe(0);
        const snapshot = await first.snapshot();
        expect(snapshot.active).toBe(0);
        expect(snapshot.available).toBe(2);
        await first.dispose();
        await second.dispose();
    });

    it("reclaims a slot left by a killed process", async () => {
        const dir = tempDir();
        const namespace = "killed-worker";
        const child = spawn(
            process.execPath,
            [
                "-e",
                `
                const fs = require("node:fs");
                const path = require("node:path");
                const dir = process.argv[1];
                const namespace = process.argv[2];
                const owner = {
                    format: "${CONCURRENCY_STATE_FORMAT}",
                    version: ${CONCURRENCY_STATE_VERSION},
                    slot: 0,
                    token: "child-lease",
                    pid: process.pid,
                    hostname: process.env.HOSTNAME || "",
                    namespace,
                    acquiredAt: Date.now(),
                    expiresAt: Date.now() + 600000
                };
                fs.mkdirSync(dir, { recursive: true });
                fs.writeFileSync(path.join(dir, "slot-0.json"), JSON.stringify(owner));
                process.stdout.write("ready\\n");
                setInterval(() => {}, 1000);
                `,
                dir,
                namespace,
            ],
            { stdio: ["ignore", "pipe", "pipe"] },
        );

        await new Promise<void>((resolve, reject) => {
            const timer = setTimeout(() => reject(new Error("child did not become ready")), 2_000);
            child.stdout?.on("data", (chunk: Buffer) => {
                if (chunk.toString().includes("ready")) {
                    clearTimeout(timer);
                    resolve();
                }
            });
            child.once("error", reject);
            child.once("exit", (code) => {
                if (code !== null && code !== 0) {
                    reject(new Error(`child exited early with code ${code}`));
                }
            });
        });

        child.kill("SIGKILL");
        await new Promise<void>((resolve) => child.once("exit", () => resolve()));

        const gate = new TranscriptionConcurrency({
            maxConcurrent: 1,
            stateDir: dir,
            namespace,
            pollIntervalMs: 5,
        });
        const startedAt = Date.now();
        await gate.run(async () => {
            await new Promise((resolve) => setTimeout(resolve, 10));
        });
        expect(Date.now() - startedAt).toBeLessThan(1_000);
        expect((await gate.snapshot()).active).toBe(0);
        await gate.dispose();
    });

    it("rejects a queued acquire on abort without consuming a slot", async () => {
        const dir = tempDir();
        const gate = new TranscriptionConcurrency({
            maxConcurrent: 1,
            stateDir: dir,
            namespace: "cancel",
            pollIntervalMs: 5,
        });
        const first = await gate.acquire();
        const controller = new AbortController();
        const queued = gate.acquire({ signal: controller.signal });
        setTimeout(() => controller.abort(new Error("cancelled by user")), 10);
        await expect(queued).rejects.toThrow("cancelled by user");
        await first.release();
        const afterCancel = await gate.acquire();
        expect(afterCancel.slot).toBe(0);
        await afterCancel.release();
        await gate.dispose();
    });

    it("releases the slot on success and failure", async () => {
        const dir = tempDir();
        const gate = new TranscriptionConcurrency({
            maxConcurrent: 1,
            stateDir: dir,
            namespace: "release",
            pollIntervalMs: 5,
        });

        await expect(
            gate.run(() => {
                throw new Error("upstream failed");
            }),
        ).rejects.toThrow("upstream failed");
        await expect(gate.run(async () => "ok")).resolves.toBe("ok");

        const lease = await gate.acquire();
        expect((await gate.snapshot()).active).toBe(1);
        await lease.release();
        expect((await gate.snapshot()).active).toBe(0);
        await gate.dispose();
    });

    it("times out instead of stealing a live worker's fresh lease", async () => {
        const dir = tempDir();
        const namespace = "live-owner";
        writeLease(dir, {
            pid: process.pid,
            hostname: process.env.HOSTNAME ?? "",
            namespace,
            expiresAt: Date.now() + 600_000,
        });
        const gate = new TranscriptionConcurrency({
            maxConcurrent: 1,
            stateDir: dir,
            namespace,
            pollIntervalMs: 10,
        });
        await expect(gate.acquire({ timeoutMs: 100 })).rejects.toBeInstanceOf(ConcurrencyQueueTimeoutError);
        await gate.dispose();
    });

    it("reclaims an expired lease even when its pid is still alive", async () => {
        const dir = tempDir();
        const namespace = "expired-owner";
        writeLease(dir, {
            pid: process.pid,
            hostname: process.env.HOSTNAME ?? "",
            namespace,
            expiresAt: Date.now() - 1,
        });
        const gate = new TranscriptionConcurrency({
            maxConcurrent: 1,
            stateDir: dir,
            namespace,
            pollIntervalMs: 5,
        });
        const lease = await gate.acquire({ timeoutMs: 1_000 });
        expect(lease.slot).toBe(0);
        await lease.release();
        await gate.dispose();
    });

    it("records a shared cooldown after a rate limit", async () => {
        const dir = tempDir();
        const options = {
            maxConcurrent: 1,
            stateDir: dir,
            namespace: "rate-limit",
            baseDelayMs: 40,
            maxDelayMs: 40,
            jitterFactor: 0,
            spreadMs: 0,
            pollIntervalMs: 5,
        } as const;
        const first = new TranscriptionConcurrency(options);
        const second = new TranscriptionConcurrency(options);
        const delay = await first.noteRateLimit({ attempt: 0, retryAfterMs: 40 });
        expect(delay).toBe(40);
        expect((await second.snapshot()).cooldownRemainingMs).toBeGreaterThan(0);

        const startedAt = Date.now();
        await second.waitForCooldown();
        expect(Date.now() - startedAt).toBeGreaterThanOrEqual(20);
        expect((await second.snapshot()).cooldownRemainingMs).toBe(0);
        await first.dispose();
        await second.dispose();
    });

    it("uses jittered exponential backoff and keeps it bounded", () => {
        const low = backoffDelayMs({
            attempt: 2,
            baseDelayMs: 100,
            maxDelayMs: 1_000,
            jitterFactor: 0.5,
            random: () => 0,
        });
        const high = backoffDelayMs({
            attempt: 2,
            baseDelayMs: 100,
            maxDelayMs: 1_000,
            jitterFactor: 0.5,
            random: () => 0.99,
        });
        expect(low).toBeGreaterThanOrEqual(200);
        expect(high).toBeGreaterThan(low);
        expect(high).toBeLessThanOrEqual(1_000);
        expect(backoffDelayMs({ attempt: 20, baseDelayMs: 100, maxDelayMs: 500, jitterFactor: 0 })).toBe(500);
    });
});

describe("DeepgramClient transcription coordination", () => {
    function mockFetch() {
        const pending: Array<() => void> = [];
        let calls = 0;
        let active = 0;
        let peak = 0;
        const fetchImpl = vi.fn(async () => {
            calls += 1;
            active += 1;
            peak = Math.max(peak, active);
            await new Promise<void>((resolve) => pending.push(resolve));
            active -= 1;
            return new Response(
                JSON.stringify({
                    metadata: { request_id: `request-${calls}` },
                    results: { channels: [{ alternatives: [{ transcript: "hello" }] }] },
                }),
                { status: 200, headers: { "content-type": "application/json" } },
            );
        });
        return {
            fetchImpl,
            releaseAll: () => {
                for (const resolve of pending.splice(0)) {
                    resolve();
                }
            },
            get calls() {
                return calls;
            },
            get peak() {
                return peak;
            },
        };
    }

    it("keeps one shared in-flight slot when two clients transcribe concurrently", async () => {
        const dir = tempDir();
        const network = mockFetch();
        const options = {
            apiKey: "test-key",
            baseUrl: "http://local.test",
            fetch: network.fetchImpl as unknown as typeof fetch,
            maxRetries: 0,
            concurrency: {
                maxConcurrent: 1,
                stateDir: dir,
                namespace: "client-account",
                pollIntervalMs: 5,
            },
        };
        const first = new DeepgramClient(options);
        const second = new DeepgramClient(options);

        const firstCall = first.listen.v1.media.transcribeUrl({ url: "https://example.com/first.wav" });
        await vi.waitFor(() => expect(network.calls).toBe(1));
        const secondCall = second.listen.v1.media.transcribeUrl({ url: "https://example.com/second.wav" });
        await new Promise((resolve) => setTimeout(resolve, 30));
        expect(network.calls).toBe(1);

        network.releaseAll();
        const firstResult = await firstCall;
        await vi.waitFor(() => expect(network.calls).toBe(2));
        network.releaseAll();
        const secondResult = await secondCall;
        expect(network.peak).toBe(1);
        expect(firstResult.metadata?.request_id).toBeDefined();
        expect(secondResult.metadata?.request_id).toBeDefined();
    });

    it("does not send a request when a queued transcription is aborted", async () => {
        const dir = tempDir();
        const network = mockFetch();
        const client = new DeepgramClient({
            apiKey: "test-key",
            baseUrl: "http://local.test",
            fetch: network.fetchImpl as unknown as typeof fetch,
            maxRetries: 0,
            maxConcurrentTranscriptions: 1,
            concurrency: { stateDir: dir, namespace: "abort-client", pollIntervalMs: 5 },
        });

        const firstCall = client.listen.v1.media.transcribeUrl({ url: "https://example.com/first.wav" });
        await vi.waitFor(() => expect(network.calls).toBe(1));

        const controller = new AbortController();
        const secondCall = client.listen.v1.media.transcribeUrl(
            { url: "https://example.com/second.wav" },
            { abortSignal: controller.signal },
        );
        setTimeout(() => controller.abort(new Error("cancel queued transcription")), 15);
        await expect(secondCall).rejects.toThrow("cancel queued transcription");
        expect(network.calls).toBe(1);

        network.releaseAll();
        await firstCall;
    });

    it("returns the slot after a failed request and records a 429 cooldown", async () => {
        const dir = tempDir();
        let calls = 0;
        const fetchImpl = vi.fn(async () => {
            calls += 1;
            return new Response(JSON.stringify({ err_msg: "rate limited" }), {
                status: 429,
                headers: { "content-type": "application/json", "retry-after": "0.2" },
            });
        });
        const client = new DeepgramClient({
            apiKey: "test-key",
            baseUrl: "http://local.test",
            fetch: fetchImpl as unknown as typeof fetch,
            maxRetries: 0,
            concurrency: {
                maxConcurrent: 1,
                stateDir: dir,
                namespace: "429-client",
                baseDelayMs: 200,
                maxDelayMs: 200,
            },
        });

        await expect(
            client.listen.v1.media.transcribeUrl({ url: "https://example.com/rate.wav" }),
        ).rejects.toBeDefined();
        const gate = new TranscriptionConcurrency({
            maxConcurrent: 1,
            stateDir: dir,
            namespace: "429-client",
            pollIntervalMs: 5,
        });
        expect((await gate.snapshot()).cooldownRemainingMs).toBeGreaterThan(0);
        const lease = await gate.acquire({ timeoutMs: 1_000 });
        await lease.release();
        expect(calls).toBe(1);
        await gate.dispose();
    });

    it("keeps worker state outside the current directory", () => {
        const first = defaultStateDirectory("same-account");
        const second = defaultStateDirectory("same-account");
        expect(first).toBe(second);
        expect(first).not.toContain(process.cwd());
    });
});
