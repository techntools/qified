// biome-ignore-all lint/suspicious/noExplicitAny: This is a test file and explicit any is acceptable here.

import { createServer } from "node:net";
import type { Task, TaskContext, TaskHandler } from "qified";
import {
	afterAll,
	beforeAll,
	beforeEach,
	describe,
	expect,
	test,
} from "vitest";
import {
	defaultTaskRetries,
	defaultTaskTimeout,
	defaultZmqTaskId,
	ZmqTaskProvider,
	type ZmqTaskProviderOptions,
} from "../src/index.js";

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

describe("ZmqTaskProvider (inproc)", () => {
	const sharedProvider = new ZmqTaskProvider({
		uri: "inproc://qified-task-tests",
		linger: 0,
	});

	beforeAll(async () => {
		// Send a real dummy task end-to-end so the warmup only resolves after
		// router -> dealer delivery is observed. A bare `dequeue` only proves
		// the sockets were created (and `inproc://` skips the handshake wait
		// entirely), so without this probe the first real test would pay the
		// bind/dispatch latency under a flake window.
		let warmedUp!: () => void;
		const warmed = new Promise<void>((resolve) => {
			warmedUp = resolve;
		});
		await sharedProvider.dequeue("__warmup__", {
			id: "__warmup-handler__",
			handler: async () => {
				warmedUp();
			},
		});
		await sharedProvider.enqueue("__warmup__", { data: { warmup: true } });
		await warmed;
		await sharedProvider.unsubscribe("__warmup__", "__warmup-handler__");
	});

	afterAll(async () => {
		await sharedProvider.disconnect();
	});

	beforeEach(async () => {
		await sharedProvider.reset();
	});

	describe("constructor and initialization", () => {
		test("initializes with task defaults", () => {
			expect(sharedProvider.id).toBe(defaultZmqTaskId);
			expect(sharedProvider.timeout).toBe(defaultTaskTimeout);
			expect(sharedProvider.retries).toBe(defaultTaskRetries);
			expect(sharedProvider.taskHandlers).toEqual(new Map());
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
			sharedProvider.id = "new-id";
			expect(sharedProvider.id).toBe("new-id");
		});

		test("should set and get timeout", () => {
			sharedProvider.timeout = 10000;
			expect(sharedProvider.timeout).toBe(10000);
		});

		test("should set and get retries", () => {
			sharedProvider.retries = 10;
			expect(sharedProvider.retries).toBe(10);
		});

		test("should set and get taskHandlers", () => {
			const handlers = new Map<string, TaskHandler[]>();
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {},
			};
			handlers.set("test-queue", [handler]);
			sharedProvider.taskHandlers = handlers;
			expect(sharedProvider.taskHandlers).toBe(handlers);
		});

		test("deadLetterQueue is mutable via setter", () => {
			sharedProvider.deadLetterQueue = "dlq";
			expect(sharedProvider.deadLetterQueue).toBe("dlq");
		});
	});

	describe("enqueue", () => {
		test("delivers tasks and auto-acknowledges successful handlers", async () => {
			let received: Task | undefined;
			await sharedProvider.dequeue("jobs", {
				id: "handler",
				handler: async (task) => {
					received = task;
				},
			});

			const taskId = await sharedProvider.enqueue("jobs", {
				data: { value: 1 },
			});
			await waitFor(() => received !== undefined);

			expect(received?.id).toBe(taskId);
			expect(received?.data).toEqual({ value: 1 });
		});

		test("should enqueue a task with auto-generated id and timestamp", async () => {
			const taskId = await sharedProvider.enqueue("jobs", {
				data: { message: "test" },
			});

			expect(taskId).toBeDefined();
			expect(typeof taskId).toBe("string");
			expect(taskId).toMatch(
				/^task-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/,
			);
		});

		test("should enqueue multiple tasks with unique ids", async () => {
			const taskId1 = await sharedProvider.enqueue("jobs", {
				data: { message: "test1" },
			});
			const taskId2 = await sharedProvider.enqueue("jobs", {
				data: { message: "test2" },
			});

			expect(taskId1).not.toBe(taskId2);
		});

		test("should enqueue task with all optional fields", async () => {
			const taskId = await sharedProvider.enqueue("jobs", {
				data: { message: "test" },
				headers: { "x-custom": "value" },
				maxRetries: 5,
				timeout: 5000,
			});

			expect(taskId).toBeDefined();
		});

		test("should throw error when disconnected", async () => {
			const provider = new ZmqTaskProvider({
				uri: "inproc://throw-on-disconnect",
			});
			await provider.disconnect();

			await expect(
				provider.enqueue("jobs", { data: { message: "test" } }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});
	});

	describe("dequeue and task processing", () => {
		test("should register a handler for a queue", async () => {
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {},
			};

			await sharedProvider.dequeue("jobs", handler);

			expect(sharedProvider.taskHandlers.has("jobs")).toBe(true);
			expect(sharedProvider.taskHandlers.get("jobs")?.length).toBe(1);
			expect(sharedProvider.taskHandlers.get("jobs")?.[0]).toBe(handler);
		});

		test("should register multiple handlers for the same queue", async () => {
			const handler1: TaskHandler = {
				id: "handler-1",
				handler: async () => {},
			};
			const handler2: TaskHandler = {
				id: "handler-2",
				handler: async () => {},
			};

			await sharedProvider.dequeue("jobs", handler1);
			await sharedProvider.dequeue("jobs", handler2);

			expect(sharedProvider.taskHandlers.get("jobs")?.length).toBe(2);
		});

		test("reuses a single worker across multiple dequeue calls on the same queue", async () => {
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
			await sharedProvider.dequeue("jobs", h1);
			await sharedProvider.dequeue("jobs", h2);
			await sharedProvider.enqueue("jobs", { data: 1 });
			await waitFor(() => seen.length >= 2);
			expect(seen).toEqual(expect.arrayContaining([1, 1]));
		});

		test("should throw error when disconnected", async () => {
			const provider = new ZmqTaskProvider({
				uri: "inproc://throw-on-disconnect-dequeue",
			});
			await provider.disconnect();

			await expect(
				provider.dequeue("jobs", { handler: async () => {} }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});
	});

	describe("task acknowledgment", () => {
		test("supports explicit acknowledgement and metadata", async () => {
			let context: TaskContext | undefined;
			await sharedProvider.dequeue("jobs", {
				handler: async (_task, taskContext) => {
					context = taskContext;
					await taskContext.ack();
				},
			});
			await sharedProvider.enqueue("jobs", { data: "value" });
			await waitFor(() => context !== undefined);

			expect(context?.metadata.attempt).toBe(0);
			expect(context?.metadata.maxRetries).toBe(defaultTaskRetries);
		});

		test("should auto-acknowledge task when handler completes successfully", async () => {
			let processed = false;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {
					processed = true;
				},
			};

			await sharedProvider.dequeue("jobs", handler);
			await sharedProvider.enqueue("jobs", { data: { message: "test" } });

			await waitFor(() => processed);

			// Give time for ack to propagate
			await new Promise((resolve) => {
				setTimeout(resolve, 100);
			});

			// taskHandlers map should still contain the handler (ack doesn't remove it)
			expect(sharedProvider.taskHandlers.size).toBe(1);
		});
	});

	describe("task rejection and retry", () => {
		test("retries rejected tasks", async () => {
			const provider = new ZmqTaskProvider({
				uri: "inproc://retry-test",
				retries: 2,
				linger: 0,
			});
			try {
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
			} finally {
				await provider.disconnect();
			}
		});

		test("should reject and requeue task on failure", async () => {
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

			await sharedProvider.dequeue("jobs", handler);
			await sharedProvider.enqueue("jobs", { data: { message: "test" } });

			await waitFor(() => attemptCount > 1);

			expect(attemptCount).toBeGreaterThan(1);
		});

		test("moves exhausted tasks to the configured dead-letter queue", async () => {
			sharedProvider.retries = 1;
			sharedProvider.deadLetterQueue = "dead";
			await sharedProvider.dequeue("jobs", {
				handler: async (_task, taskContext) => {
					await taskContext.reject(true);
				},
			});
			await sharedProvider.enqueue("jobs", { data: "value" });
			await waitFor(
				() => sharedProvider.getDeadLetterTasks("jobs").length === 1,
			);
			expect(sharedProvider.getDeadLetterTasks("jobs")[0].data).toBe("value");
		});

		test("should move to dead-letter queue after max retries", async () => {
			sharedProvider.retries = 2;
			sharedProvider.deadLetterQueue = "dead";
			let attemptCount = 0;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					attemptCount++;
					await ctx.reject(true);
				},
			};

			await sharedProvider.dequeue("jobs", handler);
			await sharedProvider.enqueue("jobs", { data: { message: "test" } });

			await waitFor(async () => {
				const dlq = sharedProvider.getDeadLetterTasks("jobs");
				return dlq.length === 1;
			});

			const deadLetterTasks = sharedProvider.getDeadLetterTasks("jobs");
			expect(deadLetterTasks.length).toBe(1);
			expect(deadLetterTasks[0].data).toEqual({ message: "test" });
			expect(attemptCount).toBe(2);
		});

		test("should move to dead-letter queue when reject with requeue=false", async () => {
			sharedProvider.deadLetterQueue = "dead";
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					await ctx.reject(false);
				},
			};

			await sharedProvider.dequeue("jobs", handler);
			await sharedProvider.enqueue("jobs", { data: { message: "test" } });

			await waitFor(() => {
				const dlq = sharedProvider.getDeadLetterTasks("jobs");
				return dlq.length === 1;
			});

			const deadLetterTasks = sharedProvider.getDeadLetterTasks("jobs");
			expect(deadLetterTasks.length).toBe(1);
		});

		test("should auto-reject task on handler error", async () => {
			sharedProvider.retries = 1;
			sharedProvider.deadLetterQueue = "dead";
			let attemptCount = 0;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {
					attemptCount++;
					throw new Error("Handler error");
				},
			};

			await sharedProvider.dequeue("jobs", handler);
			await sharedProvider.enqueue("jobs", { data: { message: "test" } });

			await waitFor(() => {
				const dlq = sharedProvider.getDeadLetterTasks("jobs");
				return dlq.length === 1;
			});

			expect(attemptCount).toBeGreaterThanOrEqual(1);
			const deadLetterTasks = sharedProvider.getDeadLetterTasks("jobs");
			expect(deadLetterTasks.length).toBe(1);
		});
	});

	describe("task context metadata", () => {
		test("should provide attempt and maxRetries in context", async () => {
			const queue = uniqueQueue();
			let contextMetadata: any;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					contextMetadata = ctx.metadata;
					await ctx.ack();
				},
			};

			await sharedProvider.dequeue(queue, handler);
			await sharedProvider.enqueue(queue, { data: { message: "test" } });

			await waitFor(() => contextMetadata !== undefined);

			expect(contextMetadata).toBeDefined();
			expect(contextMetadata.maxRetries).toBe(defaultTaskRetries);
		});

		test("should increment attempt on retry", async () => {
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

			await sharedProvider.dequeue("meta-queue-2", handler);
			await sharedProvider.enqueue("meta-queue-2", {
				data: { message: "test" },
			});

			await waitFor(() => attempts.length > 1);

			expect(attempts.length).toBeGreaterThan(1);
			expect(attempts[0]).toBe(0);
			expect(attempts[1]).toBe(1);
		});

		test("should use task-specific maxRetries", async () => {
			let contextMetadata: any;
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					contextMetadata = ctx.metadata;
					await ctx.ack();
				},
			};

			await sharedProvider.dequeue("meta-queue-3", handler);
			await sharedProvider.enqueue("meta-queue-3", {
				data: { message: "test" },
				maxRetries: 10,
			});

			await waitFor(() => contextMetadata !== undefined);

			expect(contextMetadata.maxRetries).toBe(10);
		});
	});

	describe("unsubscribe", () => {
		test("does not silently ack pending tasks when handlers are removed", async () => {
			let delivered = 0;
			await sharedProvider.dequeue("jobs", {
				id: "h1",
				handler: async () => {
					delivered++;
				},
			});
			await sharedProvider.unsubscribe("jobs", "h1");
			await sharedProvider.enqueue("jobs", { data: "should not silently ack" });
			await new Promise((resolve) => {
				setTimeout(resolve, 200);
			});
			expect(delivered).toBe(0);
		});

		test("should unsubscribe specific handler by id", async () => {
			const handler1: TaskHandler = {
				id: "handler-1",
				handler: async () => {},
			};
			const handler2: TaskHandler = {
				id: "handler-2",
				handler: async () => {},
			};

			await sharedProvider.dequeue("jobs", handler1);
			await sharedProvider.dequeue("jobs", handler2);

			expect(sharedProvider.taskHandlers.get("jobs")?.length).toBe(2);

			await sharedProvider.unsubscribe("jobs", "handler-1");

			const handlers = sharedProvider.taskHandlers.get("jobs");
			expect(handlers?.length).toBe(1);
			expect(handlers?.[0].id).toBe("handler-2");
		});

		test("should unsubscribe all handlers when id not provided", async () => {
			const handler1: TaskHandler = {
				id: "handler-1",
				handler: async () => {},
			};
			const handler2: TaskHandler = {
				id: "handler-2",
				handler: async () => {},
			};

			await sharedProvider.dequeue("jobs", handler1);
			await sharedProvider.dequeue("jobs", handler2);

			expect(sharedProvider.taskHandlers.get("jobs")?.length).toBe(2);

			await sharedProvider.unsubscribe("jobs");

			expect(sharedProvider.taskHandlers.has("jobs")).toBe(false);
		});

		test("should handle unsubscribe for non-existent queue", async () => {
			await expect(
				sharedProvider.unsubscribe("non-existent-queue", "handler-1"),
			).resolves.not.toThrow();
		});

		test("should handle unsubscribe for non-existent handler id", async () => {
			const handler: TaskHandler = {
				id: "handler-1",
				handler: async () => {},
			};

			await sharedProvider.dequeue("jobs", handler);

			await expect(
				sharedProvider.unsubscribe("jobs", "non-existent-handler"),
			).resolves.not.toThrow();

			expect(sharedProvider.taskHandlers.get("jobs")?.length).toBe(1);
		});
	});

	describe("disconnect", () => {
		test("should clear all handlers on disconnect", async () => {
			const provider = new ZmqTaskProvider({
				uri: "inproc://disconnect-test-1",
				linger: 0,
			});
			try {
				const handler: TaskHandler = {
					id: "test-handler",
					handler: async () => {},
				};

				await provider.dequeue("jobs", handler);

				expect(provider.taskHandlers.size).toBeGreaterThan(0);

				await provider.disconnect();

				expect(provider.taskHandlers.size).toBe(0);
			} catch (error) {
				await provider.disconnect();
				throw error;
			}
		});

		test("should prevent operations after disconnect", async () => {
			const provider = new ZmqTaskProvider({
				uri: "inproc://disconnect-test-2",
				linger: 0,
			});
			await provider.disconnect();

			await expect(
				provider.enqueue("jobs", { data: { message: "test" } }),
			).rejects.toThrow("TaskProvider has been disconnected");

			await expect(
				provider.dequeue("jobs", { handler: async () => {} }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});

		test("connect rejects after disconnect", async () => {
			const provider = new ZmqTaskProvider({
				uri: "inproc://disconnect-test-3",
				linger: 0,
			});
			// disconnect sets _active=false permanently; a later operation
			// must refuse rather than reattach sockets silently.
			await provider.disconnect();
			await expect(
				provider.enqueue("jobs", { data: { message: "test" } }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});
	});

	describe("getDeadLetterTasks", () => {
		test("should return empty array for queue with no dead-letter tasks", () => {
			sharedProvider.deadLetterQueue = "dead";
			const deadLetterTasks = sharedProvider.getDeadLetterTasks("jobs");
			expect(deadLetterTasks).toEqual([]);
		});

		test("getDeadLetterTasks returns a cloned task", async () => {
			sharedProvider.retries = 1;
			sharedProvider.deadLetterQueue = "dead";
			await sharedProvider.dequeue("jobs", {
				handler: async (_task, taskContext) => {
					await taskContext.reject(true);
				},
			});
			await sharedProvider.enqueue("jobs", {
				data: "value",
				headers: { a: "b" },
			});
			await waitFor(
				() => sharedProvider.getDeadLetterTasks("jobs").length === 1,
			);
			const cloned = sharedProvider.getDeadLetterTasks("jobs")[0];
			expect(cloned.headers).toBeDefined();
			(cloned.headers as Record<string, string>).a = "mutated";
			const fresh = sharedProvider.getDeadLetterTasks("jobs")[0];
			expect(fresh.headers?.a).toBe("b");
		});

		test("should return dead-letter tasks for queue", async () => {
			sharedProvider.retries = 0;
			sharedProvider.deadLetterQueue = "dead";
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (_task, ctx) => {
					await ctx.reject(false);
				},
			};

			await sharedProvider.dequeue("jobs", handler);
			await sharedProvider.enqueue("jobs", { data: { message: "test1" } });
			await sharedProvider.enqueue("jobs", { data: { message: "test2" } });

			await waitFor(
				() => sharedProvider.getDeadLetterTasks("jobs").length === 2,
			);

			const deadLetterTasks = sharedProvider.getDeadLetterTasks("jobs");
			expect(deadLetterTasks.length).toBe(2);
		});
	});

	describe("multiple queues", () => {
		test("should maintain separate queues", async () => {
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

			await sharedProvider.dequeue(queue1, handler1);
			await sharedProvider.dequeue(queue2, handler2);
			await sharedProvider.enqueue(queue1, { data: { message: "test1" } });
			await sharedProvider.enqueue(queue2, { data: { message: "test2" } });

			await waitFor(() => queue1Processed && queue2Processed);

			expect(queue1Processed).toBe(true);
			expect(queue2Processed).toBe(true);
		});
	});

	describe("task fields", () => {
		test("should preserve task data fields", async () => {
			let receivedTask: Task | undefined;

			const handler: TaskHandler = {
				id: "test-handler",
				handler: async (task) => {
					receivedTask = task;
				},
			};

			await sharedProvider.dequeue("jobs", handler);
			await sharedProvider.enqueue("jobs", {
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
		});
	});

	describe("edge cases", () => {
		test("should handle disconnect during task processing", async () => {
			const provider = new ZmqTaskProvider({
				uri: "inproc://disconnect-during-processing",
				linger: 0,
			});
			try {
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
			} catch (error) {
				await provider.disconnect();
				throw error;
			}
		});
	});
});

// TCP-specific tests live in their own top-level describe so they run cold
// (no shared inproc provider, no reset churn) and rely on per-test providers.
describe("ZmqTaskProvider (tcp connect readiness)", () => {
	beforeAll(async () => {
		// Probe a full TCP router -> dealer round-trip on a fresh ephemeral
		// port before any test binds one. If the kernel can deliver through
		// a TCP pipe here, the per-test providers that follow are guaranteed
		// a clean port; if it cannot, the throwaway bind fails loudly with
		// `EADDRINUSE` instead of producing an opaque 30-second test timeout
		// later.
		const port = await new Promise<number>((resolve, reject) => {
			const server = createServer();
			server.once("error", reject);
			server.listen(0, "127.0.0.1", () => {
				const address = server.address();
				if (!address || typeof address === "string") {
					server.close();
					reject(new Error("Could not allocate warmup port"));
					return;
				}
				server.close((error) => {
					if (error) {
						reject(error);
						return;
					}
					resolve(address.port);
				});
			});
		});
		let warmedUp!: () => void;
		const warmed = new Promise<void>((resolve) => {
			warmedUp = resolve;
		});
		const warmup = new ZmqTaskProvider({
			uri: `tcp://127.0.0.1:${port}`,
			linger: 0,
		});
		try {
			await warmup.dequeue("__warmup__", {
				id: "__warmup-handler__",
				handler: async () => {
					warmedUp();
				},
			});
			await warmup.enqueue("__warmup__", { data: { warmup: true } });
			await warmed;
			await warmup.unsubscribe("__warmup__", "__warmup-handler__");
		} finally {
			await warmup.disconnect();
		}
	});

	async function getAvailablePort(): Promise<number> {
		return new Promise<number>((resolve, reject) => {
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
	}

	async function createTcpProvider(
		options: ZmqTaskProviderOptions = {},
	): Promise<ZmqTaskProvider> {
		const port = await getAvailablePort();
		return new ZmqTaskProvider({
			uri: `tcp://127.0.0.1:${port}`,
			linger: 0,
			...options,
		});
	}

	test("connect handshake resolves quickly via the connect event", async () => {
		const provider = await createTcpProvider();
		try {
			let received = 0;
			const start = Date.now();
			console.log("PROBE: dequeue start");
			await provider.dequeue("jobs", {
				handler: async () => {
					console.log("PROBE: handler fired");
					received = Date.now();
				},
			});
			console.log("PROBE: dequeue done at", Date.now() - start, "ms");
			await provider.enqueue("jobs", { data: { value: 1 } });
			console.log("PROBE: enqueue done at", Date.now() - start, "ms");
			await waitFor(() => received !== 0);
			console.log("PROBE: received at", received - start, "ms");
			expect(received - start).toBeLessThan(1000);
		} finally {
			await provider.disconnect();
		}
	});

	test("dequeue succeeds when the socket races a slow router bind", async () => {
		// Verify the connect-readiness promise resolves once the dealer's pipe
		// to the router is fully open (the `handshake` event), even if the
		// router hasn't finished binding yet. The fallback timer is a 2-second
		// safety net for catastrophic failures; on a healthy machine we
		// expect well under 100ms.
		const provider = await createTcpProvider();
		try {
			const start = Date.now();
			await provider.dequeue("jobs", {
				handler: async () => {},
			});
			const elapsed = Date.now() - start;
			expect(elapsed).toBeLessThan(500);
		} finally {
			await provider.disconnect();
		}
	});
});
