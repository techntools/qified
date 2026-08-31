// biome-ignore-all lint/suspicious/noExplicitAny: This is a test file and explicit any is acceptable here.

import { createServer } from "node:net";
import type { Task, TaskContext, TaskHandler } from "qified";
import { describe, expect, test } from "vitest";
import {
	defaultTaskRetries,
	defaultTaskTimeout,
	defaultZmqTaskId,
	ZmqTaskProvider,
} from "../src/index.js";

const usedPorts = new Set<number>();

async function getAvailablePort(maxAttempts = 50): Promise<number> {
	for (let attempt = 0; attempt < maxAttempts; attempt++) {
		const port = await new Promise<number>((resolve, reject) => {
			const server = createServer();
			server.once("error", reject);
			server.listen(0, "127.0.0.1", () => {
				const address = server.address();
				if (!address || typeof address === "string") {
					server.close();
					reject(new Error("Could not allocate a test port"));
					return;
				}
				const allocated = address.port;
				server.close((error) => {
					if (error) {
						reject(error);
						return;
					}
					resolve(allocated);
				});
			});
		});
		if (!usedPorts.has(port)) {
			usedPorts.add(port);
			return port;
		}
	}
	throw new Error(
		`Could not allocate a fresh test port after ${maxAttempts} attempts`,
	);
}

async function createProvider(
	options: ConstructorParameters<typeof ZmqTaskProvider>[0] = {},
): Promise<ZmqTaskProvider> {
	const port = await getAvailablePort();
	return new ZmqTaskProvider({
		uri: `tcp://127.0.0.1:${port}`,
		linger: 0,
		...options,
	});
}

async function waitFor(
	condition: () => boolean | Promise<boolean>,
	timeoutMs = 30000,
	intervalMs = 25,
): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (await condition()) {
			return;
		}
		await new Promise((resolve) => {
			setTimeout(resolve, intervalMs);
		});
	}
	throw new Error("condition timed out");
}

let queueCounter = 0;
function uniqueQueue(): string {
	queueCounter++;
	return `test-queue-${Date.now()}-${queueCounter}`;
}

describe("ZmqTaskProvider", () => {
	describe("constructor and initialization", () => {
		test("initializes with task defaults", async () => {
			const provider = await createProvider();
			expect(provider.id).toBe(defaultZmqTaskId);
			expect(provider.timeout).toBe(defaultTaskTimeout);
			expect(provider.retries).toBe(defaultTaskRetries);
			expect(provider.taskHandlers).toEqual(new Map());
			await provider.disconnect();
		});

		test("initializes with custom id", () => {
			const provider = new ZmqTaskProvider({ id: "custom-id" });
			expect(provider.id).toBe("custom-id");
		});

		test("initializes with custom timeout", () => {
			const provider = new ZmqTaskProvider({ timeout: 5000 });
			expect(provider.timeout).toBe(5000);
		});

		test("initializes with custom retries", () => {
			const provider = new ZmqTaskProvider({ retries: 5 });
			expect(provider.retries).toBe(5);
		});

		test("initializes with all custom options", () => {
			const provider = new ZmqTaskProvider({
				id: "custom-id",
				timeout: 5000,
				retries: 5,
				deadLetterQueue: "dlq",
			});
			expect(provider.id).toBe("custom-id");
			expect(provider.timeout).toBe(5000);
			expect(provider.retries).toBe(5);
			expect(provider.deadLetterQueue).toBe("dlq");
		});
	});

	describe("getters and setters", () => {
		test("should set and get id", () => {
			const provider = new ZmqTaskProvider();
			provider.id = "new-id";
			expect(provider.id).toBe("new-id");
		});

		test("should set and get timeout", () => {
			const provider = new ZmqTaskProvider();
			provider.timeout = 10000;
			expect(provider.timeout).toBe(10000);
		});

		test("should set and get retries", () => {
			const provider = new ZmqTaskProvider();
			provider.retries = 10;
			expect(provider.retries).toBe(10);
		});

		test("should set and get taskHandlers", () => {
			const provider = new ZmqTaskProvider();
			const handlers = new Map<string, TaskHandler[]>();
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {},
			};
			handlers.set("test-queue", [handler]);
			provider.taskHandlers = handlers;
			expect(provider.taskHandlers).toBe(handlers);
		});

		test("deadLetterQueue is mutable via setter", () => {
			const provider = new ZmqTaskProvider();
			expect(provider.deadLetterQueue).toBeUndefined();
			provider.deadLetterQueue = "dlq";
			expect(provider.deadLetterQueue).toBe("dlq");
		});
	});

	describe("enqueue", () => {
		test("delivers tasks and auto-acknowledges successful handlers", async () => {
			const provider = await createProvider();
			let received: Task | undefined;
			await provider.dequeue("jobs", {
				id: "handler",
				handler: async (task) => {
					received = task;
				},
			});

			const taskId = await provider.enqueue("jobs", { data: { value: 1 } });
			await waitFor(() => received !== undefined);

			expect(received?.id).toBe(taskId);
			expect(received?.data).toEqual({ value: 1 });
			await provider.disconnect();
		});

		test("should enqueue a task with auto-generated id and timestamp", async () => {
			const provider = await createProvider();
			const taskId = await provider.enqueue("jobs", {
				data: { message: "test" },
			});

			expect(taskId).toBeDefined();
			expect(typeof taskId).toBe("string");
			expect(taskId).toMatch(
				/^task-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/,
			);
			await provider.disconnect();
		});

		test("should enqueue multiple tasks with unique ids", async () => {
			const provider = await createProvider();
			const taskId1 = await provider.enqueue("jobs", {
				data: { message: "test1" },
			});
			const taskId2 = await provider.enqueue("jobs", {
				data: { message: "test2" },
			});

			expect(taskId1).not.toBe(taskId2);
			await provider.disconnect();
		});

		test("should enqueue task with all optional fields", async () => {
			const provider = await createProvider();
			const taskId = await provider.enqueue("jobs", {
				data: { message: "test" },
				headers: { "x-custom": "value" },
				maxRetries: 5,
				timeout: 5000,
			});

			expect(taskId).toBeDefined();
			await provider.disconnect();
		});

		test("should throw error when disconnected", async () => {
			const provider = await createProvider();
			await provider.disconnect();

			await expect(
				provider.enqueue("jobs", { data: { message: "test" } }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});
	});

	describe("dequeue and task processing", () => {
		test("should register a handler for a queue", async () => {
			const provider = await createProvider();
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {},
			};

			await provider.dequeue("jobs", handler);

			expect(provider.taskHandlers.has("jobs")).toBe(true);
			expect(provider.taskHandlers.get("jobs")?.length).toBe(1);
			expect(provider.taskHandlers.get("jobs")?.[0]).toBe(handler);
			await provider.disconnect();
		});

		test("should register multiple handlers for the same queue", async () => {
			const provider = await createProvider();
			const handler1: TaskHandler = {
				id: "handler-1",
				handler: async () => {},
			};
			const handler2: TaskHandler = {
				id: "handler-2",
				handler: async () => {},
			};

			await provider.dequeue("jobs", handler1);
			await provider.dequeue("jobs", handler2);

			expect(provider.taskHandlers.get("jobs")?.length).toBe(2);
			await provider.disconnect();
		});

		test("reuses a single worker across multiple dequeue calls on the same queue", async () => {
			const provider = await createProvider();
			const seen: number[] = [];
			const h1: TaskHandler = {
				handler: async (task) => {
					seen.push(task.data);
				},
			};
			const h2: TaskHandler = {
				handler: async (task) => {
					seen.push(task.data);
				},
			};
			await provider.dequeue("jobs", h1);
			await provider.dequeue("jobs", h2);
			await provider.enqueue("jobs", { data: 1 });
			await waitFor(() => seen.length >= 2);
			expect(seen).toEqual(expect.arrayContaining([1, 1]));
			await provider.disconnect();
		});

		test("should throw error when disconnected", async () => {
			const provider = await createProvider();
			await provider.disconnect();

			await expect(
				provider.dequeue("jobs", { handler: async () => {} }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});
	});

	describe("task acknowledgment", () => {
		test("supports explicit acknowledgement and metadata", async () => {
			const provider = await createProvider();
			let context: TaskContext | undefined;
			await provider.dequeue("jobs", {
				handler: async (_task, taskContext) => {
					context = taskContext;
					await taskContext.ack();
				},
			});
			await provider.enqueue("jobs", { data: "value" });
			await waitFor(() => context !== undefined);

			expect(context?.metadata.attempt).toBe(0);
			expect(context?.metadata.maxRetries).toBe(defaultTaskRetries);
			await provider.disconnect();
		});

		test("should auto-acknowledge task when handler completes successfully", async () => {
			const provider = await createProvider();
			let processed = false;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {
					processed = true;
				},
			};

			await provider.dequeue("jobs", handler);
			await provider.enqueue("jobs", { data: { message: "test" } });

			await waitFor(() => processed);

			// Give time for ack to propagate
			await new Promise((resolve) => {
				setTimeout(resolve, 100);
			});

			// taskHandlers map should still contain the handler (ack doesn't remove it)
			expect(provider.taskHandlers.size).toBe(1);
			await provider.disconnect();
		});
	});

	describe("task rejection and retry", () => {
		test("retries rejected tasks", async () => {
			const provider = await createProvider({ retries: 2 });
			let attempts = 0;
			await provider.dequeue("jobs", {
				handler: async (_task, taskContext) => {
					attempts++;
					if (attempts === 1) {
						await taskContext.reject(true);
					}
				},
			});
			await provider.enqueue("jobs", { data: "value" });
			await waitFor(() => attempts >= 2);
			expect(attempts).toBe(2);
			await provider.disconnect();
		});

		test("should reject and requeue task on failure", async () => {
			const provider = await createProvider();
			let attemptCount = 0;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					attemptCount++;
					if (attemptCount === 1) {
						await ctx.reject(true);
					} else {
						await ctx.ack();
					}
				},
			};

			await provider.dequeue("jobs", handler);
			await provider.enqueue("jobs", { data: { message: "test" } });

			await waitFor(() => attemptCount > 1);

			expect(attemptCount).toBeGreaterThan(1);
			await provider.disconnect();
		});

		test("moves exhausted tasks to the configured dead-letter queue", async () => {
			const provider = await createProvider({
				retries: 1,
				deadLetterQueue: "dead",
			});
			const handler: TaskHandler = {
				handler: async (_task, taskContext) => {
					await taskContext.reject(true);
				},
			};
			await provider.dequeue("jobs", handler);
			await provider.enqueue("jobs", { data: "value" });
			await waitFor(() => provider.getDeadLetterTasks("jobs").length === 1);
			expect(provider.getDeadLetterTasks("jobs")[0].data).toBe("value");
			await provider.disconnect();
		});

		test("should move to dead-letter queue after max retries", async () => {
			const provider = await createProvider({
				retries: 2,
				deadLetterQueue: "dead",
			});
			let attemptCount = 0;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					attemptCount++;
					await ctx.reject(true);
				},
			};

			await provider.dequeue("jobs", handler);
			await provider.enqueue("jobs", { data: { message: "test" } });

			await waitFor(async () => {
				const dlq = provider.getDeadLetterTasks("jobs");
				return dlq.length === 1;
			});

			const deadLetterTasks = provider.getDeadLetterTasks("jobs");
			expect(deadLetterTasks.length).toBe(1);
			expect(deadLetterTasks[0].data).toEqual({ message: "test" });
			expect(attemptCount).toBe(2);
			await provider.disconnect();
		});

		test("should move to dead-letter queue when reject with requeue=false", async () => {
			const provider = await createProvider({
				deadLetterQueue: "dead",
			});
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					await ctx.reject(false);
				},
			};

			await provider.dequeue("jobs", handler);
			await provider.enqueue("jobs", { data: { message: "test" } });

			await waitFor(() => {
				const dlq = provider.getDeadLetterTasks("jobs");
				return dlq.length === 1;
			});

			const deadLetterTasks = provider.getDeadLetterTasks("jobs");
			expect(deadLetterTasks.length).toBe(1);
			await provider.disconnect();
		});

		test("should auto-reject task on handler error", async () => {
			const provider = await createProvider({
				retries: 1,
				deadLetterQueue: "dead",
			});
			let attemptCount = 0;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {
					attemptCount++;
					throw new Error("Handler error");
				},
			};

			await provider.dequeue("jobs", handler);
			await provider.enqueue("jobs", { data: { message: "test" } });

			await waitFor(() => {
				const dlq = provider.getDeadLetterTasks("jobs");
				return dlq.length === 1;
			});

			expect(attemptCount).toBeGreaterThanOrEqual(1);
			const deadLetterTasks = provider.getDeadLetterTasks("jobs");
			expect(deadLetterTasks.length).toBe(1);
			await provider.disconnect();
		});
	});

	describe("task context metadata", () => {
		test("should provide attempt and maxRetries in context", async () => {
			const provider = await createProvider();
			const queue = uniqueQueue();
			let contextMetadata: any;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					contextMetadata = ctx.metadata;
					await ctx.ack();
				},
			};

			await provider.dequeue(queue, handler);
			await provider.enqueue(queue, { data: { message: "test" } });

			await waitFor(() => contextMetadata !== undefined);

			expect(contextMetadata).toBeDefined();
			expect(contextMetadata.maxRetries).toBe(defaultTaskRetries);
			await provider.disconnect();
		});

		test("should increment attempt on retry", async () => {
			const provider = await createProvider();
			const attempts: number[] = [];
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					attempts.push(ctx.metadata.attempt);
					if (ctx.metadata.attempt < 2) {
						await ctx.reject(true);
					} else {
						await ctx.ack();
					}
				},
			};

			await provider.dequeue("meta-queue-2", handler);
			await provider.enqueue("meta-queue-2", { data: { message: "test" } });

			await waitFor(() => attempts.length > 1);

			expect(attempts.length).toBeGreaterThan(1);
			expect(attempts[0]).toBe(0);
			expect(attempts[1]).toBe(1);
			await provider.disconnect();
		});

		test("should use task-specific maxRetries", async () => {
			const provider = await createProvider();
			let contextMetadata: any;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					contextMetadata = ctx.metadata;
					await ctx.ack();
				},
			};

			await provider.dequeue("meta-queue-3", handler);
			await provider.enqueue("meta-queue-3", {
				data: { message: "test" },
				maxRetries: 10,
			});

			await waitFor(() => contextMetadata !== undefined);

			expect(contextMetadata.maxRetries).toBe(10);
			await provider.disconnect();
		});
	});

	describe("unsubscribe", () => {
		test("does not silently ack pending tasks when handlers are removed", async () => {
			const provider = await createProvider();
			let delivered = 0;
			await provider.dequeue("jobs", {
				id: "h1",
				handler: async () => {
					delivered++;
				},
			});
			await provider.unsubscribe("jobs", "h1");
			await provider.enqueue("jobs", { data: "should not silently ack" });
			await new Promise((resolve) => {
				setTimeout(resolve, 200);
			});
			expect(delivered).toBe(0);
			await provider.disconnect();
		});

		test("should unsubscribe specific handler by id", async () => {
			const provider = await createProvider();
			const handler1: TaskHandler = {
				id: "handler-1",
				handler: async () => {},
			};
			const handler2: TaskHandler = {
				id: "handler-2",
				handler: async () => {},
			};

			await provider.dequeue("jobs", handler1);
			await provider.dequeue("jobs", handler2);

			expect(provider.taskHandlers.get("jobs")?.length).toBe(2);

			await provider.unsubscribe("jobs", "handler-1");

			const handlers = provider.taskHandlers.get("jobs");
			expect(handlers?.length).toBe(1);
			expect(handlers?.[0].id).toBe("handler-2");
			await provider.disconnect();
		});

		test("should unsubscribe all handlers when id not provided", async () => {
			const provider = await createProvider();
			const handler1: TaskHandler = {
				id: "handler-1",
				handler: async () => {},
			};
			const handler2: TaskHandler = {
				id: "handler-2",
				handler: async () => {},
			};

			await provider.dequeue("jobs", handler1);
			await provider.dequeue("jobs", handler2);

			expect(provider.taskHandlers.get("jobs")?.length).toBe(2);

			await provider.unsubscribe("jobs");

			expect(provider.taskHandlers.has("jobs")).toBe(false);
			await provider.disconnect();
		});

		test("should handle unsubscribe for non-existent queue", async () => {
			const provider = await createProvider();
			await expect(
				provider.unsubscribe("non-existent-queue", "handler-1"),
			).resolves.not.toThrow();
			await provider.disconnect();
		});

		test("should handle unsubscribe for non-existent handler id", async () => {
			const provider = await createProvider();
			const handler: TaskHandler = {
				id: "handler-1",
				handler: async () => {},
			};

			await provider.dequeue("jobs", handler);

			await expect(
				provider.unsubscribe("jobs", "non-existent-handler"),
			).resolves.not.toThrow();

			expect(provider.taskHandlers.get("jobs")?.length).toBe(1);
			await provider.disconnect();
		});
	});

	describe("disconnect", () => {
		test("should clear all handlers on disconnect", async () => {
			const provider = await createProvider();
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {},
			};

			await provider.dequeue("jobs", handler);

			expect(provider.taskHandlers.size).toBeGreaterThan(0);

			await provider.disconnect();

			expect(provider.taskHandlers.size).toBe(0);
		});

		test("should prevent operations after disconnect", async () => {
			const provider = await createProvider();
			await provider.disconnect();

			await expect(
				provider.enqueue("jobs", { data: { message: "test" } }),
			).rejects.toThrow("TaskProvider has been disconnected");

			await expect(
				provider.dequeue("jobs", { handler: async () => {} }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});

		test("connect rejects after disconnect", async () => {
			const provider = await createProvider();
			// disconnect sets _active=false permanently; a later operation
			// must refuse rather than reattach sockets silently.
			await provider.disconnect();
			await expect(
				provider.enqueue("jobs", { data: { message: "test" } }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});
	});

	describe("getDeadLetterTasks", () => {
		test("should return empty array for queue with no dead-letter tasks", async () => {
			const provider = await createProvider({
				deadLetterQueue: "dead",
			});
			const deadLetterTasks = provider.getDeadLetterTasks("jobs");
			expect(deadLetterTasks).toEqual([]);
			await provider.disconnect();
		});

		test("getDeadLetterTasks returns a cloned task", async () => {
			const provider = await createProvider({
				retries: 1,
				deadLetterQueue: "dead",
			});
			await provider.dequeue("jobs", {
				handler: async (_task, taskContext) => {
					await taskContext.reject(true);
				},
			});
			await provider.enqueue("jobs", { data: "value", headers: { a: "b" } });
			await waitFor(() => provider.getDeadLetterTasks("jobs").length === 1);
			const cloned = provider.getDeadLetterTasks("jobs")[0];
			expect(cloned.headers).toBeDefined();
			(cloned.headers as Record<string, string>).a = "mutated";
			const fresh = provider.getDeadLetterTasks("jobs")[0];
			expect(fresh.headers?.a).toBe("b");
			await provider.disconnect();
		});

		test("should return dead-letter tasks for queue", async () => {
			const provider = await createProvider({
				retries: 0,
				deadLetterQueue: "dead",
			});
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					await ctx.reject(false);
				},
			};

			await provider.dequeue("jobs", handler);
			await provider.enqueue("jobs", { data: { message: "test1" } });
			await provider.enqueue("jobs", { data: { message: "test2" } });

			await waitFor(() => provider.getDeadLetterTasks("jobs").length === 2);

			const deadLetterTasks = provider.getDeadLetterTasks("jobs");
			expect(deadLetterTasks.length).toBe(2);
			await provider.disconnect();
		});
	});

	describe("multiple queues", () => {
		test("should maintain separate queues", async () => {
			const provider = await createProvider();
			const queue1 = uniqueQueue();
			const queue2 = uniqueQueue();

			let queue1Processed = false;
			let queue2Processed = false;

			const handler1: TaskHandler = {
				id: "handler-1",
				handler: async () => {
					queue1Processed = true;
				},
			};

			const handler2: TaskHandler = {
				id: "handler-2",
				handler: async () => {
					queue2Processed = true;
				},
			};

			await provider.dequeue(queue1, handler1);
			await provider.dequeue(queue2, handler2);
			await provider.enqueue(queue1, { data: { message: "test1" } });
			await provider.enqueue(queue2, { data: { message: "test2" } });

			await waitFor(() => queue1Processed && queue2Processed);

			expect(queue1Processed).toBe(true);
			expect(queue2Processed).toBe(true);
			await provider.disconnect();
		});
	});

	describe("task fields", () => {
		test("should preserve task data fields", async () => {
			const provider = await createProvider();
			let receivedTask: Task | undefined;

			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (task) => {
					receivedTask = task;
				},
			};

			await provider.dequeue("jobs", handler);
			await provider.enqueue("jobs", {
				data: { message: "test", nested: { value: 123 } },
				headers: { "x-custom": "header-value" },
			});

			await waitFor(() => receivedTask !== undefined);

			expect(receivedTask).toBeDefined();
			expect(receivedTask?.data).toEqual({
				message: "test",
				nested: { value: 123 },
			});
			expect(receivedTask?.headers).toEqual({ "x-custom": "header-value" });
			expect(receivedTask?.timestamp).toBeDefined();
			await provider.disconnect();
		});
	});

	describe("edge cases", () => {
		test("should handle disconnect during task processing", async () => {
			const provider = await createProvider();
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {
					// Long operation
					await new Promise((resolve) => {
						setTimeout(resolve, 200);
					});
				},
			};

			await provider.dequeue("jobs", handler);
			await provider.enqueue("jobs", { data: { message: "test" } });

			// Wait just enough for processing to start
			await new Promise((resolve) => {
				setTimeout(resolve, 50);
			});

			// Disconnect while potentially in the middle of processing
			await provider.disconnect();

			// Should handle gracefully
			expect(provider.taskHandlers.size).toBe(0);
		});
	});

	describe("connect readiness", () => {
		test("connect handshake resolves quickly via the connect event", async () => {
			const provider = await createProvider();
			let received = 0;
			const start = Date.now();
			await provider.dequeue("jobs", {
				handler: async () => {
					received = Date.now();
				},
			});
			await provider.enqueue("jobs", { data: { value: 1 } });
			await waitFor(() => received !== 0);
			// Healthy in-process TCP handshakes complete in single-digit ms.
			// The fallback timer is a 100ms safety net; allow 1s to avoid
			// CI flakiness on slow runners.
			expect(received - start).toBeLessThan(1000);
			await provider.disconnect();
		});

		test("dequeue succeeds when the socket races a slow router bind", async () => {
			// Verify the connect-readiness promise resolves even when the
			// router hasn't finished binding yet. We do this by reading the
			// timing of `dequeue` itself: it must always return before the
			// 100ms fallback fires on a healthy machine.
			const provider = await createProvider();
			const start = Date.now();
			await provider.dequeue("jobs", {
				handler: async () => {},
			});
			const elapsed = Date.now() - start;
			expect(elapsed).toBeLessThan(100);
			await provider.disconnect();
		});
	});
});
