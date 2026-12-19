import type { BackgroundJobAttempt, BackgroundJobHandlers } from "@rakazo/adapter-kit";
import { afterEach, describe, expect, it, vi } from "vitest";
import { InMemoryJobQueue, jobRetryDelayMs } from "./in-memory-job-queue.js";

// A failed job is tried again, as Graphile does, instead of being dropped after its first try.
function failingTimes(times: number, seen: BackgroundJobAttempt[] = []) {
  let calls = 0;
  const handler = vi.fn(
    async (_payload: unknown, _execution: unknown, attempt?: BackgroundJobAttempt) => {
      if (attempt) seen.push(attempt);
      calls += 1;
      if (calls <= times) throw new Error("fixture failure");
    },
  );
  return handler;
}

describe("InMemoryJobQueue retries", () => {
  afterEach(() => vi.useRealTimers());

  it("waits like Graphile between tries", () => {
    expect(jobRetryDelayMs(1)).toBe(2718);
    expect(jobRetryDelayMs(2)).toBe(7389);
    expect(jobRetryDelayMs(10)).toBe(jobRetryDelayMs(25));
    expect(jobRetryDelayMs(0)).toBe(jobRetryDelayMs(1));
  });

  it("tries a failed job again until it succeeds, telling the handler which try it is", async () => {
    vi.useFakeTimers();
    const queue = new InMemoryJobQueue();
    const seen: BackgroundJobAttempt[] = [];
    const handler = failingTimes(2, seen);
    await queue.start({ "history.compact": handler } as unknown as BackgroundJobHandlers);
    await queue.enqueue({ name: "history.compact", payload: { threadId: "t1" }, maxAttempts: 5 });
    await vi.advanceTimersByTimeAsync(0);
    expect(handler).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(jobRetryDelayMs(1));
    expect(handler).toHaveBeenCalledTimes(2);
    await vi.advanceTimersByTimeAsync(jobRetryDelayMs(2));
    expect(handler).toHaveBeenCalledTimes(3);
    await vi.advanceTimersByTimeAsync(60 * 60_000);
    expect(handler).toHaveBeenCalledTimes(3);
    expect(seen).toEqual([
      { number: 1, max: 5 },
      { number: 2, max: 5 },
      { number: 3, max: 5 },
    ]);
    expect(queue.failureCounts()).toEqual([{ name: "history.compact", count: 2 }]);
    await queue.close();
  });

  it("stops after the job's last attempt", async () => {
    vi.useFakeTimers();
    const queue = new InMemoryJobQueue();
    const handler = failingTimes(99);
    await queue.start({ "history.compact": handler } as unknown as BackgroundJobHandlers);
    await queue.enqueue({ name: "history.compact", payload: { threadId: "t" }, maxAttempts: 3 });
    await vi.advanceTimersByTimeAsync(24 * 60 * 60_000);
    expect(handler).toHaveBeenCalledTimes(3);
    await queue.close();
  });

  it("leaves a retry to the newer job that replaced it under the same key", async () => {
    vi.useFakeTimers();
    const queue = new InMemoryJobQueue();
    let first = true;
    const runs: string[] = [];
    const handler = vi.fn(async (payload: { threadId: string }) => {
      runs.push(payload.threadId);
      if (first) {
        first = false;
        await queue.enqueue({
          name: "history.compact",
          payload: { threadId: "newer" },
          replaceKey: "k",
          availableAt: new Date(Date.now() + 60_000),
        });
        throw new Error("fixture failure");
      }
    });
    await queue.start({ "history.compact": handler } as unknown as BackgroundJobHandlers);
    await queue.enqueue({
      name: "history.compact",
      payload: { threadId: "older" },
      replaceKey: "k",
    });
    await vi.advanceTimersByTimeAsync(2 * 60_000);
    expect(runs).toEqual(["older", "newer"]);
    await queue.close();
  });

  it("does not retry a job cancelled while it ran", async () => {
    vi.useFakeTimers();
    const queue = new InMemoryJobQueue();
    const handler = vi.fn(async () => {
      await queue.cancelIn({} as never, "k");
      throw new Error("fixture failure");
    });
    await queue.start({ "history.compact": handler } as unknown as BackgroundJobHandlers);
    await queue.enqueue({
      name: "history.compact",
      payload: { threadId: "t" },
      replaceKey: "k",
      availableAt: new Date(Date.now() + 10),
    });
    await vi.advanceTimersByTimeAsync(60 * 60_000);
    expect(handler).toHaveBeenCalledTimes(1);
    await queue.close();
  });

  it("drops a pending retry when the queue closes, never running it early", async () => {
    vi.useFakeTimers();
    const queue = new InMemoryJobQueue();
    const handler = failingTimes(99);
    await queue.start({ "history.compact": handler } as unknown as BackgroundJobHandlers);
    await queue.enqueue({ name: "history.compact", payload: { threadId: "t" } });
    await vi.advanceTimersByTimeAsync(0);
    await queue.close();
    expect(handler).toHaveBeenCalledTimes(1);
  });
});
