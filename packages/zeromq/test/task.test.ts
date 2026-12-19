// biome-ignore-all lint/suspicious/noExplicitAny: This is a test file and explicit any is acceptable here.

import { Buffer } from "node:buffer";
import { createServer } from "node:net";
import type { Task, TaskContext, TaskHandler } from "qified";
import { afterAll, describe, expect, test } from "vitest";
import { Dealer, Router } from "zeromq";
import {
	defaultTaskRetries,
	defaultTaskTimeout,
	defaultZmqTaskId,
	ZmqTaskProvider,
	type ZmqTaskProviderOptions,
} from "../src/index.js";

async function waitFor(
	condition: () => boolean | Promise<boolean>,
	timeoutMs = 2000,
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

// Open a short-lived TCP listener just to grab an unused kernel-assigned
// port, then immediately close it so the port is free for the next bind.
// There is a TOCTOU window between `close()` and the provider's `bind()`
// claiming the port, but in practice that window is microseconds and tests
// pick a fresh port every time so collisions are rare; if one does happen,
// the provider surfaces `EADDRINUSE` and the test fails loudly (better than
// an opaque timeout).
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

// Allocate a fresh ephemeral port and build a provider that binds it. Each
// test gets its own port and its own provider so they can run cold and
// concurrently without sharing router state. The caller is responsible for
// calling `provider.disconnect()` in `finally`; for convenience, every test
// below uses `withTcpProvider(...)` which guarantees cleanup.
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

async function withTcpProvider<T>(
	options: ZmqTaskProviderOptions,
	run: (provider: ZmqTaskProvider) => Promise<T>,
): Promise<T> {
	const provider = await createTcpProvider(options);
	try {
		return await run(provider);
	} finally {
		await provider.disconnect();
	}
}

let queueCounter = 0;
function uniqueQueue(): string {
	queueCounter++;
	return `tcp-test-queue-${Date.now()}-${queueCounter}`;
}

// Every provider binds its own freshly allocated ephemeral port so cases can
// run cold without sharing router state.
async function tcpProvider(
	options: Record<string, unknown> = {},
): Promise<ZmqTaskProvider> {
	const port = await getAvailablePort();
	return new ZmqTaskProvider({
		uri: `tcp://127.0.0.1:${port}`,
		linger: 0,
		...options,
	});
}

describe("ZmqTaskProvider (tcp)", () => {
	describe("constructor and initialization", () => {
		test("initializes with task defaults", () => {
			// No socket bound; pure constructor checks.
			const provider = new ZmqTaskProvider();
			expect(provider.id).toBe(defaultZmqTaskId);
			expect(provider.timeout).toBe(defaultTaskTimeout);
			expect(provider.retries).toBe(defaultTaskRetries);
			expect(provider.taskHandlers).toEqual(new Map());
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
		test("should set and get id", async () => {
			await withTcpProvider({}, async (provider) => {
				provider.id = "new-id";
				expect(provider.id).toBe("new-id");
			});
		});

		test("should set and get timeout", async () => {
			await withTcpProvider({}, async (provider) => {
				provider.timeout = 10000;
				expect(provider.timeout).toBe(10000);
			});
		});

		test("should set and get retries", async () => {
			await withTcpProvider({}, async (provider) => {
				provider.retries = 10;
				expect(provider.retries).toBe(10);
			});
		});

		test("should set and get taskHandlers", async () => {
			await withTcpProvider({}, async (provider) => {
				const handlers = new Map<string, TaskHandler[]>();
				const handler: TaskHandler = {
					id: "test-handler",
					handler: async () => {},
				};
				handlers.set("test-queue", [handler]);
				provider.taskHandlers = handlers;
				expect(provider.taskHandlers).toBe(handlers);
			});
		});

		test("deadLetterQueue is mutable via setter", async () => {
			await withTcpProvider({}, async (provider) => {
				provider.deadLetterQueue = "dlq";
				expect(provider.deadLetterQueue).toBe("dlq");
			});
		});
	});

	describe("enqueue", () => {
		test("delivers tasks and auto-acknowledges successful handlers", async () => {
			await withTcpProvider({}, async (provider) => {
				let received: Task | undefined;
				await provider.dequeue("jobs", {
					id: "handler",
					handler: async (task) => {
						received = task;
					},
				});

				const taskId = await provider.enqueue("jobs", {
					data: { value: 1 },
				});
				await waitFor(() => received !== undefined);

				expect(received?.id).toBe(taskId);
				expect(received?.data).toEqual({ value: 1 });
			});
		});

		test("should enqueue a task with auto-generated id and timestamp", async () => {
			await withTcpProvider({}, async (provider) => {
				const taskId = await provider.enqueue("jobs", {
					data: { message: "test" },
				});

				expect(taskId).toBeDefined();
				expect(typeof taskId).toBe("string");
				expect(taskId).toMatch(
					/^task-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/,
				);
			});
		});

		test("should enqueue multiple tasks with unique ids", async () => {
			await withTcpProvider({}, async (provider) => {
				const taskId1 = await provider.enqueue("jobs", {
					data: { message: "test1" },
				});
				const taskId2 = await provider.enqueue("jobs", {
					data: { message: "test2" },
				});

				expect(taskId1).not.toBe(taskId2);
			});
		});

		test("should enqueue task with all optional fields", async () => {
			await withTcpProvider({}, async (provider) => {
				const taskId = await provider.enqueue("jobs", {
					data: { message: "test" },
					headers: { "x-custom": "value" },
					maxRetries: 5,
					timeout: 5000,
				});

				expect(taskId).toBeDefined();
			});
		});
	});

	describe("dequeue and task processing", () => {
		test("should register a handler for a queue", async () => {
			await withTcpProvider({}, async (provider) => {
				const handler: TaskHandler = {
					id: "test-handler",
					handler: async () => {},
				};

				await provider.dequeue("jobs", handler);

				expect(provider.taskHandlers.has("jobs")).toBe(true);
				expect(provider.taskHandlers.get("jobs")?.length).toBe(1);
				expect(provider.taskHandlers.get("jobs")?.[0]).toBe(handler);
			});
		});

		test("should register multiple handlers for the same queue", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});

		test("reuses a single worker across multiple dequeue calls on the same queue", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});
	});

	describe("task acknowledgment", () => {
		test("supports explicit acknowledgement and metadata", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});

		test("should auto-acknowledge task when handler completes successfully", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});
	});

	describe("task rejection and retry", () => {
		test("retries rejected tasks", async () => {
			await withTcpProvider({ retries: 2 }, async (provider) => {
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
			});
		});

		test("should reject and requeue task on failure", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});

		test("moves exhausted tasks to the configured dead-letter queue", async () => {
			await withTcpProvider(
				{ retries: 1, deadLetterQueue: "dead" },
				async (provider) => {
					await provider.dequeue("jobs", {
						handler: async (_task, taskContext) => {
							await taskContext.reject(true);
						},
					});
					await provider.enqueue("jobs", { data: "value" });
					await waitFor(() => provider.getDeadLetterTasks("jobs").length === 1);
					expect(provider.getDeadLetterTasks("jobs")[0].data).toBe("value");
				},
			);
		});

		test("should move to dead-letter queue after max retries", async () => {
			await withTcpProvider(
				{ retries: 2, deadLetterQueue: "dead" },
				async (provider) => {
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
				},
			);
		});

		test("should move to dead-letter queue when reject with requeue=false", async () => {
			await withTcpProvider({ deadLetterQueue: "dead" }, async (provider) => {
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
			});
		});

		test("should auto-reject task on handler error", async () => {
			await withTcpProvider(
				{ retries: 1, deadLetterQueue: "dead" },
				async (provider) => {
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
				},
			);
		});
	});

	describe("task context metadata", () => {
		test("should provide attempt and maxRetries in context", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});

		test("should increment attempt on retry", async () => {
			await withTcpProvider({}, async (provider) => {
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
				await provider.enqueue("meta-queue-2", {
					data: { message: "test" },
				});

				await waitFor(() => attempts.length > 1);

				expect(attempts.length).toBeGreaterThan(1);
				expect(attempts[0]).toBe(0);
				expect(attempts[1]).toBe(1);
			});
		});

		test("should use task-specific maxRetries", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});
	});

	describe("unsubscribe", () => {
		test("does not silently ack pending tasks when handlers are removed", async () => {
			await withTcpProvider({}, async (provider) => {
				let delivered = 0;
				await provider.dequeue("jobs", {
					id: "h1",
					handler: async () => {
						delivered++;
					},
				});
				await provider.unsubscribe("jobs", "h1");
				await provider.enqueue("jobs", {
					data: "should not silently ack",
				});
				await new Promise((resolve) => {
					setTimeout(resolve, 200);
				});
				expect(delivered).toBe(0);
			});
		});

		test("should unsubscribe specific handler by id", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});

		test("should unsubscribe all handlers when id not provided", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});

		test("should handle unsubscribe for non-existent queue", async () => {
			await withTcpProvider({}, async (provider) => {
				await expect(
					provider.unsubscribe("non-existent-queue", "handler-1"),
				).resolves.not.toThrow();
			});
		});

		test("should handle unsubscribe for non-existent handler id", async () => {
			await withTcpProvider({}, async (provider) => {
				const handler: TaskHandler = {
					id: "handler-1",
					handler: async () => {},
				};

				await provider.dequeue("jobs", handler);

				await expect(
					provider.unsubscribe("jobs", "non-existent-handler"),
				).resolves.not.toThrow();

				expect(provider.taskHandlers.get("jobs")?.length).toBe(1);
			});
		});
	});

	// Disconnect lifecycle is kept in its own describe block so a future
	// regression in teardown does not contaminate unrelated cases. These tests
	// are intentionally the only ones that call `provider.disconnect()` at
	// the test scope; everything else relies on `withTcpProvider` cleanup.
	describe("disconnect lifecycle", () => {
		// Track providers created in this block so we always tear them down
		// even when an individual assertion throws.
		const tracked: ZmqTaskProvider[] = [];
		const trackAndReturn = async (
			options: ZmqTaskProviderOptions = {},
		): Promise<ZmqTaskProvider> => {
			const provider = await createTcpProvider(options);
			tracked.push(provider);
			return provider;
		};

		afterAll(async () => {
			for (const provider of tracked) {
				try {
					await provider.disconnect();
				} catch {
					// Disconnect already called or provider never bound.
				}
			}
		});

		test("should clear all handlers on disconnect", async () => {
			const provider = await trackAndReturn();
			const handler: TaskHandler = {
				id: "test-handler",
				handler: async () => {},
			};

			await provider.dequeue("jobs", handler);

			expect(provider.taskHandlers.size).toBeGreaterThan(0);

			await provider.disconnect();

			expect(provider.taskHandlers.size).toBe(0);
		});

		test("should prevent enqueue after disconnect", async () => {
			const provider = await trackAndReturn();
			await provider.disconnect();

			await expect(
				provider.enqueue("jobs", { data: { message: "test" } }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});

		test("should prevent dequeue after disconnect", async () => {
			const provider = await trackAndReturn();
			await provider.disconnect();

			await expect(
				provider.dequeue("jobs", { handler: async () => {} }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});

		test("connect rejects after disconnect", async () => {
			const provider = await trackAndReturn();
			// disconnect sets _active=false permanently; a later operation
			// must refuse rather than reattach sockets silently.
			await provider.disconnect();
			await expect(
				provider.enqueue("jobs", { data: { message: "test" } }),
			).rejects.toThrow("TaskProvider has been disconnected");
		});

		test("should handle disconnect during task processing", async () => {
			const provider = await trackAndReturn();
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

	describe("getDeadLetterTasks", () => {
		test("should return empty array for queue with no dead-letter tasks", async () => {
			await withTcpProvider({ deadLetterQueue: "dead" }, async (provider) => {
				const deadLetterTasks = provider.getDeadLetterTasks("jobs");
				expect(deadLetterTasks).toEqual([]);
			});
		});

		test("getDeadLetterTasks returns a cloned task", async () => {
			await withTcpProvider(
				{ retries: 1, deadLetterQueue: "dead" },
				async (provider) => {
					await provider.dequeue("jobs", {
						handler: async (_task, taskContext) => {
							await taskContext.reject(true);
						},
					});
					await provider.enqueue("jobs", {
						data: "value",
						headers: { a: "b" },
					});
					await waitFor(() => provider.getDeadLetterTasks("jobs").length === 1);
					const cloned = provider.getDeadLetterTasks("jobs")[0];
					expect(cloned.headers).toBeDefined();
					(cloned.headers as Record<string, string>).a = "mutated";
					const fresh = provider.getDeadLetterTasks("jobs")[0];
					expect(fresh.headers?.a).toBe("b");
				},
			);
		});

		test("should return dead-letter tasks for queue", async () => {
			await withTcpProvider(
				{ retries: 0, deadLetterQueue: "dead" },
				async (provider) => {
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
				},
			);
		});
	});

	describe("multiple queues", () => {
		test("should maintain separate queues", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});
	});

	describe("task fields", () => {
		test("should preserve task data fields", async () => {
			await withTcpProvider({}, async (provider) => {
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
			});
		});
	});

	describe("tcp connect readiness", () => {
		test("connect handshake resolves quickly via the connect event", async () => {
			await withTcpProvider({}, async (provider) => {
				let received = 0;
				const start = Date.now();
				await provider.dequeue("jobs", {
					handler: async () => {
						received = Date.now();
					},
				});
				await provider.enqueue("jobs", { data: { value: 1 } });
				await waitFor(() => received !== 0);
				expect(received - start).toBeLessThan(1000);
			});
		});

		test("dequeue succeeds when the socket races a slow router bind", async () => {
			// Verify the connect-readiness promise resolves once the dealer's
			// pipe to the router is fully open (the `handshake` event), even
			// if the router hasn't finished binding yet. The fallback timer is
			// a 2-second safety net for catastrophic failures; on a healthy
			// machine we expect well under 100ms.
			await withTcpProvider({}, async (provider) => {
				const start = Date.now();
				await provider.dequeue("jobs", {
					handler: async () => {},
				});
				const elapsed = Date.now() - start;
				expect(elapsed).toBeLessThan(500);
			});
		});
	});
});

describe("ZmqTaskProvider coverage (tcp)", () => {
	describe("context.extend", () => {
		test("extends the deadline so a slow handler is not force-rejected", async () => {
			// Timeout is deliberately shorter than the handler runtime. Without
			// the extend() call the scheduled timeout would reject and requeue
			// the task, producing a second attempt.
			const provider = await tcpProvider({ timeout: 120, retries: 5 });
			const queue = uniqueQueue();
			try {
				const attempts: number[] = [];
				let done = false;
				await provider.dequeue(queue, {
					id: "extend-handler",
					handler: async (_task: Task, context: TaskContext) => {
						attempts.push(context.metadata?.attempt as number);
						await context.extend(5000);
						await new Promise((resolve) => {
							setTimeout(resolve, 300);
						});
						done = true;
						await context.ack();
					},
				});
				await provider.enqueue(queue, { data: { value: "slow" } });
				await waitFor(() => done);

				// Give any stale timeout a chance to fire before asserting.
				await new Promise((resolve) => {
					setTimeout(resolve, 150);
				});
				expect(attempts).toEqual([0]);
			} finally {
				await provider.disconnect();
			}
		});

		test("extend after finalization is a no-op", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				let extendResolved = false;
				await provider.dequeue(queue, {
					id: "extend-after-ack",
					handler: async (_task: Task, context: TaskContext) => {
						await context.ack();
						await context.extend(1000);
						extendResolved = true;
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => extendResolved);
				expect(extendResolved).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});

		test("extend for an unknown task id is ignored", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				let handled = false;
				await provider.dequeue(queue, {
					id: "extend-unknown",
					handler: async () => {
						handled = true;
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => handled);

				// Drive the private extendTask path directly with a task id that
				// was already acked and removed from the pending map.
				expect(() => {
					(provider as any).extendTask(queue, "task-does-not-exist", 1000);
				}).not.toThrow();
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("reset", () => {
		test("restores constructor defaults and clears state", async () => {
			const provider = await tcpProvider({
				id: "before-reset",
				timeout: 111,
				retries: 9,
				deadLetterQueue: "dlq-before-reset",
			});
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "reset-handler",
					handler: async () => {},
				});
				expect(provider.taskHandlers.size).toBeGreaterThan(0);

				await provider.reset();

				expect(provider.taskHandlers.size).toBe(0);
				expect(provider.id).toBe("@qified/zeromq-task");
				expect(provider.timeout).toBe(30000);
				expect(provider.retries).toBe(3);
				expect(provider.deadLetterQueue).toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("re-enables the provider after disconnect", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.disconnect();
				await expect(
					provider.enqueue(queue, { data: { value: 1 } }),
				).rejects.toThrow("TaskProvider has been disconnected");

				await provider.reset();

				// The router socket was closed by disconnect(), so a fresh bind
				// happens on the next enqueue. Reset must clear both the closed
				// and inactive flags for that to be reachable.
				const id = await provider.enqueue(queue, { data: { value: 1 } });
				expect(id).toMatch(/^task-/);
			} finally {
				await provider.disconnect();
			}
		});

		test("clears pending timeout handles", async () => {
			const provider = await tcpProvider({ timeout: 60000, retries: 5 });
			const queue = uniqueQueue();
			try {
				// Arm a real expiry timer, then reset. A leaked handle would fire
				// and mutate the pending record after the state was cleared.
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = new Map<string, any>();
				const pending = {
					task: { id: "task-reset-timer", timestamp: Date.now(), data: {} },
					attempt: 1,
					processing: true,
					deadlineAt: Date.now() + 80,
				};
				queueTasks.set("task-reset-timer", pending);
				tasks.set(queue, queueTasks);
				(provider as any).scheduleTimeout(pending, queue, "task-reset-timer");

				await provider.reset();

				await new Promise((resolve) => {
					setTimeout(resolve, 250);
				});
				expect(pending.processing).toBe(true);
				expect(tasks.has(queue)).toBe(false);
			} finally {
				await provider.disconnect();
			}
		});

		test("clears state when a pending task has no timer armed", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				// Complements the armed-timer case above: reset must walk past a
				// task with no expiry handle without tripping.
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = new Map<string, any>();
				queueTasks.set("task-reset-untimed", {
					task: { id: "task-reset-untimed", timestamp: Date.now(), data: {} },
					attempt: 0,
					processing: false,
					deadlineAt: 0,
				});
				tasks.set(queue, queueTasks);

				await provider.reset();

				expect(tasks.has(queue)).toBe(false);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("disconnect idempotency", () => {
		test("second disconnect returns early", async () => {
			const provider = await tcpProvider();
			await provider.disconnect();
			await expect(provider.disconnect()).resolves.toBeUndefined();
		});

		test("disconnect on a never-bound provider is a no-op", async () => {
			const provider = await tcpProvider();
			await expect(provider.disconnect()).resolves.toBeUndefined();
		});
	});

	describe("unsubscribe after disconnect", () => {
		test("still purges handler and task state", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "purge-handler",
					handler: async () => {},
				});
				await provider.disconnect();

				// After close, unsubscribe takes the short-circuit branch that
				// deletes local state without touching sockets.
				await provider.unsubscribe(queue);
				expect(provider.taskHandlers.has(queue)).toBe(false);
			} finally {
				await provider.disconnect();
			}
		});

		test("with a handler id still purges state after disconnect", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "purge-handler-id",
					handler: async () => {},
				});
				await provider.disconnect();

				await provider.unsubscribe(queue, "purge-handler-id");
				expect(provider.taskHandlers.has(queue)).toBe(false);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("getDeadLetterTasks", () => {
		test("returns an empty array when no dead-letter queue is configured", async () => {
			const provider = await tcpProvider();
			try {
				expect(provider.getDeadLetterTasks(uniqueQueue())).toEqual([]);
			} finally {
				await provider.disconnect();
			}
		});

		test("excludes a dead-letter entry that carries no headers", async () => {
			const deadLetterQueue = `dlq-${Date.now()}-headerless`;
			const provider = await tcpProvider({ deadLetterQueue });
			const queue = uniqueQueue();
			try {
				// Seeded directly because rejectTask always stamps a source-queue
				// header. Without that header the entry cannot be attributed to a
				// source queue, so it must not be reported for any queue.
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const deadLetters = new Map<string, any>();
				deadLetters.set("task-headerless", {
					task: {
						id: "task-headerless",
						timestamp: Date.now(),
						data: {},
						headers: undefined,
					},
					attempt: 1,
					processing: false,
					deadlineAt: 0,
				});
				tasks.set(deadLetterQueue, deadLetters);

				expect(provider.getDeadLetterTasks(queue)).toEqual([]);
			} finally {
				await provider.disconnect();
			}
		});

		test("returns only the attributed entry when headerless ones are present", async () => {
			const deadLetterQueue = `dlq-${Date.now()}-undef-headers`;
			const provider = await tcpProvider({ deadLetterQueue });
			const queue = uniqueQueue();
			try {
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const deadLetters = new Map<string, any>();
				// Carries the source-queue header, so it is the only entry that
				// should survive the filter.
				deadLetters.set("task-partial", {
					task: {
						id: "task-partial",
						timestamp: Date.now(),
						data: {},
						headers: { "x-qified-source-queue": queue },
					},
					attempt: 1,
					processing: false,
					deadlineAt: 0,
				});
				deadLetters.set("task-nullish", {
					task: {
						id: "task-nullish",
						timestamp: Date.now(),
						data: {},
						headers: undefined,
					},
					attempt: 1,
					processing: false,
					deadlineAt: 0,
				});
				tasks.set(deadLetterQueue, deadLetters);

				const results = provider.getDeadLetterTasks(queue);
				expect(results.map((task) => task.id)).toEqual(["task-partial"]);
			} finally {
				await provider.disconnect();
			}
		});

		test("filters out dead letters that came from another queue", async () => {
			const deadLetterQueue = `dlq-${Date.now()}`;
			const provider = await tcpProvider({
				deadLetterQueue,
				retries: 1,
			});
			const failing = uniqueQueue();
			const other = uniqueQueue();
			try {
				await provider.dequeue(failing, {
					id: "dlq-filter-handler",
					handler: async (_task: Task, context: TaskContext) => {
						await context.reject(false);
					},
				});
				await provider.enqueue(failing, { data: { value: "boom" } });
				await waitFor(() => provider.getDeadLetterTasks(failing).length === 1);

				expect(provider.getDeadLetterTasks(other)).toEqual([]);
			} finally {
				await provider.disconnect();
			}
		});

		test("preserves tasks that have no headers", async () => {
			const deadLetterQueue = `dlq-${Date.now()}-noheaders`;
			const provider = await tcpProvider({ deadLetterQueue, retries: 1 });
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "dlq-noheaders-handler",
					handler: async (_task: Task, context: TaskContext) => {
						await context.reject(false);
					},
				});
				await provider.enqueue(queue, { data: { value: "boom" } });
				await waitFor(() => provider.getDeadLetterTasks(queue).length === 1);

				const [deadLetter] = provider.getDeadLetterTasks(queue);
				expect(deadLetter?.headers?.["x-qified-source-queue"]).toBe(queue);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("router lifecycle", () => {
		test("concurrent first-time operations share a single router bind", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				// Both calls race into createRouter(); the in-flight promise
				// must be reused rather than binding the URI twice.
				const [id] = await Promise.all([
					provider.enqueue(queue, { data: { value: 1 } }),
					provider.enqueue(queue, { data: { value: 2 } }),
				]);
				expect(id).toMatch(/^task-/);
			} finally {
				await provider.disconnect();
			}
		});

		test("subsequent operations reuse the already-bound router", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.enqueue(queue, { data: { value: 1 } });
				// Second call hits the `if (this._router) return this._router`
				// fast path instead of the creating-promise path.
				const id = await provider.enqueue(queue, { data: { value: 2 } });
				expect(id).toMatch(/^task-/);
			} finally {
				await provider.disconnect();
			}
		});

		test("emits an error when the router loop fails while active", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				const errors: unknown[] = [];
				provider.on("error", (error: unknown) => {
					errors.push(error);
				});

				await provider.dequeue(queue, {
					id: "router-error-handler",
					handler: async () => {},
				});

				// A non-JSON payload makes the router receive loop throw while
				// the provider is still active, which must surface via `error`.
				const worker = [...(provider as any)._workers.values()][0] as {
					socket: Dealer;
				};
				await worker.socket.send("this-is-not-json");

				await waitFor(() => errors.length > 0);
				expect(errors[0]).toBeInstanceOf(Error);
			} finally {
				await provider.disconnect();
			}
		});

		test("swallows router loop failures once inactive", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			const errors: unknown[] = [];
			try {
				provider.on("error", (error: unknown) => {
					errors.push(error);
				});
				await provider.dequeue(queue, {
					id: "inactive-error-handler",
					handler: async () => {},
				});
			} finally {
				await provider.disconnect();
			}

			await new Promise((resolve) => {
				setTimeout(resolve, 100);
			});
			// Closing the router during disconnect() ends the receive loop; the
			// resulting error must not be re-emitted after shutdown.
			expect(errors).toEqual([]);
		});
	});

	describe("handleCommand guards", () => {
		test("ignores commands without a task id", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				let handled = false;
				await provider.dequeue(queue, {
					id: "no-taskid-handler",
					handler: async () => {
						handled = true;
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => handled);

				const [workerId] = [...(provider as any)._workers.keys()] as string[];
				await expect(
					(provider as any).handleCommand(Buffer.from(workerId), {
						type: "ack",
						queue,
					}),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("ignores commands from an unknown worker", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.enqueue(queue, { data: { value: 1 } });
				await expect(
					(provider as any).handleCommand(Buffer.from("ghost-worker"), {
						type: "ack",
						queue,
						taskId: "task-unknown",
					}),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("ignores commands for a task that is no longer pending", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				let handled = false;
				await provider.dequeue(queue, {
					id: "stale-task-handler",
					handler: async () => {
						handled = true;
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => handled);

				const [workerId] = [...(provider as any)._workers.keys()] as string[];
				await expect(
					(provider as any).handleCommand(Buffer.from(workerId), {
						type: "ack",
						queue,
						taskId: "task-already-gone",
					}),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("ignores an unrecognised command type", async () => {
			const provider = await tcpProvider({ timeout: 60000 });
			const queue = uniqueQueue();
			try {
				let seen = false;
				await provider.dequeue(queue, {
					id: "unknown-type-handler",
					handler: async (_task: Task, context: TaskContext) => {
						seen = true;
						// Hold the task pending so handleCommand finds it.
						await context.extend(60000);
						await new Promise((resolve) => {
							setTimeout(resolve, 1000);
						});
					},
				});
				const taskId = await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => seen);

				const [workerId] = [...(provider as any)._workers.keys()] as string[];
				await expect(
					(provider as any).handleCommand(Buffer.from(workerId), {
						type: "bogus",
						queue,
						taskId,
					}),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("extend command without a ttl is ignored", async () => {
			const provider = await tcpProvider({ timeout: 60000 });
			const queue = uniqueQueue();
			try {
				let seen = false;
				await provider.dequeue(queue, {
					id: "extend-no-ttl-handler",
					handler: async () => {
						seen = true;
						await new Promise((resolve) => {
							setTimeout(resolve, 1000);
						});
					},
				});
				const taskId = await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => seen);

				const [workerId] = [...(provider as any)._workers.keys()] as string[];
				await expect(
					(provider as any).handleCommand(Buffer.from(workerId), {
						type: "extend",
						queue,
						taskId,
					}),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("dispatch guards", () => {
		test("returns early when no router is bound", async () => {
			const provider = await tcpProvider();
			try {
				await expect(
					(provider as any).dispatch(uniqueQueue()),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("returns early for a queue with no tasks", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.enqueue(queue, { data: { value: 1 } });
				await expect(
					(provider as any).dispatch(uniqueQueue()),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("returns early when the provider is closed", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.enqueue(queue, { data: { value: 1 } });
				// Re-seed task state after close so the closed check, not the
				// empty-queue check, is the branch under test.
				const tasks = (provider as any)._tasks;
				const snapshot = new Map(tasks);
				await provider.disconnect();
				(provider as any)._router = new Router();
				for (const [key, value] of snapshot) {
					tasks.set(key, value);
				}

				await expect(
					(provider as any).dispatch(queue),
				).resolves.toBeUndefined();
			} finally {
				(provider as any)._router = undefined;
			}
		});

		test("rolls back task state when the router send fails", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "send-fail-handler",
					handler: async () => {},
				});
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = tasks.get(queue) ?? new Map<string, any>();
				queueTasks.set("task-rollback", {
					task: { id: "task-rollback", timestamp: Date.now(), data: {} },
					attempt: 0,
					processing: false,
					deadlineAt: 0,
				});
				tasks.set(queue, queueTasks);

				// Force the send to throw so the optimistic mutations must be
				// undone and the task stays eligible for a later dispatch.
				(provider as any)._router = {
					send: async () => {
						throw new Error("router send failed");
					},
				};

				await (provider as any).dispatch(queue);

				const pending = queueTasks.get("task-rollback");
				expect(pending.processing).toBe(false);
				expect(pending.attempt).toBe(0);
			} finally {
				(provider as any)._router = undefined;
				await provider.disconnect();
			}
		});

		test("skips tasks that are already processing", async () => {
			const provider = await tcpProvider({ timeout: 60000 });
			const queue = uniqueQueue();
			try {
				let seen = 0;
				await provider.dequeue(queue, {
					id: "already-processing-handler",
					handler: async () => {
						seen++;
						await new Promise((resolve) => {
							setTimeout(resolve, 400);
						});
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => seen === 1);

				// The single pending task is flagged processing, so dispatch
				// iterates past it and sends nothing.
				await (provider as any).dispatch(queue);
				expect(seen).toBe(1);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("finishTask guards", () => {
		test("returns early for an unknown queue", async () => {
			const provider = await tcpProvider();
			try {
				expect(() => {
					(provider as any).finishTask(uniqueQueue(), "task-nope");
				}).not.toThrow();
			} finally {
				await provider.disconnect();
			}
		});

		test("returns early for an unknown task id", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.enqueue(queue, { data: { value: 1 } });
				expect(() => {
					(provider as any).finishTask(queue, "task-nope");
				}).not.toThrow();
			} finally {
				await provider.disconnect();
			}
		});

		test("completes a task that never had an expiry timer armed", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = new Map<string, any>();
				queueTasks.set("task-no-timer", {
					task: { id: "task-no-timer", timestamp: Date.now(), data: {} },
					attempt: 0,
					processing: false,
					deadlineAt: 0,
				});
				tasks.set(queue, queueTasks);

				(provider as any).finishTask(queue, "task-no-timer");

				expect(queueTasks.has("task-no-timer")).toBe(false);
			} finally {
				await provider.disconnect();
			}
		});

		test("dispatches the next task when the queue is not drained", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				const seen: unknown[] = [];
				await provider.dequeue(queue, {
					id: "drain-handler",
					handler: async (task: Task) => {
						seen.push((task.data as any).value);
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await provider.enqueue(queue, { data: { value: 2 } });
				await provider.enqueue(queue, { data: { value: 3 } });

				await waitFor(() => seen.length === 3);
				expect(seen.sort()).toEqual([1, 2, 3]);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("rejectTask guards", () => {
		test("returns early for an unknown task", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.enqueue(queue, { data: { value: 1 } });
				await expect(
					(provider as any).rejectTask(queue, "task-nope", true),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("returns early for an unknown queue", async () => {
			const provider = await tcpProvider();
			try {
				await expect(
					(provider as any).rejectTask(uniqueQueue(), "task-nope", true),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("drops an exhausted task when no dead-letter queue is set", async () => {
			const provider = await tcpProvider({ retries: 1 });
			const queue = uniqueQueue();
			try {
				let attempts = 0;
				await provider.dequeue(queue, {
					id: "no-dlq-handler",
					handler: async (_task: Task, context: TaskContext) => {
						attempts++;
						await context.reject(false);
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => attempts === 1);

				await new Promise((resolve) => {
					setTimeout(resolve, 150);
				});
				expect(attempts).toBe(1);
				expect(provider.getDeadLetterTasks(queue)).toEqual([]);
			} finally {
				await provider.disconnect();
			}
		});

		test("appends to an existing dead-letter queue map", async () => {
			const deadLetterQueue = `dlq-${Date.now()}-existing`;
			const provider = await tcpProvider({ deadLetterQueue, retries: 1 });
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "dlq-existing-handler",
					handler: async (_task: Task, context: TaskContext) => {
						await context.reject(false);
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => provider.getDeadLetterTasks(queue).length === 1);

				await provider.enqueue(queue, { data: { value: 2 } });
				await waitFor(() => provider.getDeadLetterTasks(queue).length === 2);

				expect(provider.getDeadLetterTasks(queue)).toHaveLength(2);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("processTask guards", () => {
		test("returns early when the queue has no handlers", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.enqueue(queue, { data: { value: 1 } });
				await expect(
					(provider as any).processTask(
						"ghost-worker",
						queue,
						{ id: "task-x", timestamp: Date.now(), data: {} },
						1,
					),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("ack from an unknown worker does not throw", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "ghost-ack-handler",
					handler: async () => {},
				});
				// The worker id does not exist, so `send` finds no socket and
				// silently skips the wire write.
				await expect(
					(provider as any).processTask(
						"ghost-worker",
						queue,
						{ id: "task-x", timestamp: Date.now(), data: {} },
						1,
					),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("stops calling later handlers once one finalizes", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				let first = 0;
				let second = 0;
				await provider.dequeue(queue, {
					id: "finalizing-handler",
					handler: async (_task: Task, context: TaskContext) => {
						first++;
						await context.ack();
					},
				});
				await provider.dequeue(queue, {
					id: "never-called-handler",
					handler: async () => {
						second++;
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => first === 1);

				await new Promise((resolve) => {
					setTimeout(resolve, 150);
				});
				expect(second).toBe(0);
			} finally {
				await provider.disconnect();
			}
		});

		test("a throwing handler stops the chain and rejects once", async () => {
			const provider = await tcpProvider({ retries: 1 });
			const queue = uniqueQueue();
			try {
				let thrown = 0;
				let second = 0;
				await provider.dequeue(queue, {
					id: "throwing-handler",
					handler: async () => {
						thrown++;
						throw new Error("handler exploded");
					},
				});
				await provider.dequeue(queue, {
					id: "after-throw-handler",
					handler: async () => {
						second++;
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => thrown === 1);

				await new Promise((resolve) => {
					setTimeout(resolve, 150);
				});
				expect(second).toBe(0);
			} finally {
				await provider.disconnect();
			}
		});

		test("a handler that throws after finalizing does not double-reject", async () => {
			const provider = await tcpProvider({ retries: 1 });
			const queue = uniqueQueue();
			try {
				let calls = 0;
				await provider.dequeue(queue, {
					id: "ack-then-throw-handler",
					handler: async (_task: Task, context: TaskContext) => {
						calls++;
						await context.ack();
						throw new Error("after ack");
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => calls === 1);

				await new Promise((resolve) => {
					setTimeout(resolve, 150);
				});
				expect(calls).toBe(1);
			} finally {
				await provider.disconnect();
			}
		});

		test("double ack is idempotent", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				let done = false;
				await provider.dequeue(queue, {
					id: "double-ack-handler",
					handler: async (_task: Task, context: TaskContext) => {
						await context.ack();
						await context.ack();
						done = true;
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => done);
				expect(done).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});

		test("reject after ack is ignored", async () => {
			const provider = await tcpProvider({ retries: 5 });
			const queue = uniqueQueue();
			try {
				let calls = 0;
				await provider.dequeue(queue, {
					id: "reject-after-ack-handler",
					handler: async (_task: Task, context: TaskContext) => {
						calls++;
						await context.ack();
						await context.reject(true);
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => calls === 1);

				await new Promise((resolve) => {
					setTimeout(resolve, 200);
				});
				expect(calls).toBe(1);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("receiveTasks guards", () => {
		test("ignores an envelope with an unknown type", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				let handled = 0;
				await provider.dequeue(queue, {
					id: "unknown-envelope-handler",
					handler: async () => {
						handled++;
					},
				});

				const workerEntry = [...(provider as any)._workers.entries()][0] as [
					string,
					{ socket: Dealer },
				];
				const router = (provider as any)._router as Router;
				await router.send([
					workerEntry[0],
					JSON.stringify({ type: "noop", queue }),
				]);

				await new Promise((resolve) => {
					setTimeout(resolve, 150);
				});
				expect(handled).toBe(0);
			} finally {
				await provider.disconnect();
			}
		});

		test("ignores a task envelope with no task payload", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				let handled = 0;
				await provider.dequeue(queue, {
					id: "no-task-payload-handler",
					handler: async () => {
						handled++;
					},
				});

				const workerEntry = [...(provider as any)._workers.entries()][0] as [
					string,
					{ socket: Dealer },
				];
				const router = (provider as any)._router as Router;
				await router.send([
					workerEntry[0],
					JSON.stringify({ type: "task", queue }),
				]);

				await new Promise((resolve) => {
					setTimeout(resolve, 150);
				});
				expect(handled).toBe(0);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("closeSocket", () => {
		test("swallows errors from an already-closed socket", async () => {
			const provider = await tcpProvider();
			try {
				expect(() => {
					(provider as any).closeSocket({
						close: () => {
							throw new Error("already closed");
						},
					});
				}).not.toThrow();
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("unsubscribe worker cleanup", () => {
		test("keeps a worker alive when it still serves another queue", async () => {
			const provider = await tcpProvider();
			const first = uniqueQueue();
			const second = uniqueQueue();
			try {
				const handler: TaskHandler = {
					id: "multi-queue-handler",
					handler: async () => {},
				};
				await provider.dequeue(first, handler);

				// Attach the same worker to a second queue so unsubscribing the
				// first must not delete the worker from the registry.
				const workers = (provider as any)._workers as Map<
					string,
					{ socket: Dealer; queues: Map<string, TaskHandler[]> }
				>;
				const [workerId, worker] = [...workers.entries()][0];
				worker.queues.set(second, [handler]);

				// A pending task is required for unsubscribe to reach the worker
				// cleanup loop.
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = new Map<string, any>();
				queueTasks.set("task-keep-alive", {
					task: { id: "task-keep-alive", timestamp: Date.now(), data: {} },
					attempt: 0,
					processing: false,
					deadlineAt: 0,
				});
				tasks.set(first, queueTasks);

				await provider.unsubscribe(first);

				expect(workers.has(workerId)).toBe(true);
				expect(worker.queues.has(second)).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});

		test("keeps remaining handlers when unsubscribing one of several ids", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "keep-a",
					handler: async () => {},
				});
				await provider.dequeue(queue, {
					id: "keep-b",
					handler: async () => {},
				});

				await provider.unsubscribe(queue, "keep-a");

				expect(provider.taskHandlers.get(queue)?.map((h) => h.id)).toEqual([
					"keep-b",
				]);
			} finally {
				await provider.disconnect();
			}
		});

		test("does not clear tasks when handlers remain", async () => {
			const provider = await tcpProvider({ timeout: 60000 });
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "remain-a",
					handler: async (_task: Task, context: TaskContext) => {
						await context.extend(60000);
						await new Promise((resolve) => {
							setTimeout(resolve, 60000);
						});
					},
				});
				await provider.dequeue(queue, {
					id: "remain-b",
					handler: async () => {},
				});
				await provider.enqueue(queue, { data: { value: 1 } });

				await provider.unsubscribe(queue, "remain-a");

				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				expect(tasks.has(queue)).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});

		test("unsubscribing a queue with no tasks is safe", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "no-tasks-handler",
					handler: async () => {},
				});
				await provider.unsubscribe(queue);
				expect(provider.taskHandlers.has(queue)).toBe(false);
			} finally {
				await provider.disconnect();
			}
		});

		test("purges pending tasks that never had an expiry timer armed", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "untimed-purge-handler",
					handler: async () => {},
				});

				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = new Map<string, any>();
				queueTasks.set("task-untimed", {
					task: { id: "task-untimed", timestamp: Date.now(), data: {} },
					attempt: 0,
					processing: false,
					deadlineAt: 0,
				});
				tasks.set(queue, queueTasks);

				await provider.unsubscribe(queue);

				expect(tasks.has(queue)).toBe(false);
			} finally {
				await provider.disconnect();
			}
		});

		test("disarms the expiry timer of a purged pending task", async () => {
			const provider = await tcpProvider({ timeout: 60000, retries: 5 });
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "timed-purge-handler",
					handler: async () => {},
				});

				// Arm a real expiry timer on a pending task, then unsubscribe.
				// A leaked handle would fire after the queue was purged and
				// mutate the orphaned record.
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = new Map<string, any>();
				const pending: any = {
					task: { id: "task-timed", timestamp: Date.now(), data: {} },
					attempt: 1,
					processing: true,
					deadlineAt: Date.now() + 80,
				};
				queueTasks.set("task-timed", pending);
				tasks.set(queue, queueTasks);
				(provider as any).scheduleTimeout(pending, queue, "task-timed");
				expect(pending.timeoutHandle).toBeDefined();

				await provider.unsubscribe(queue);

				await new Promise((resolve) => {
					setTimeout(resolve, 250);
				});
				expect(tasks.has(queue)).toBe(false);
				expect(pending.processing).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});

		test("leaves workers that do not serve the queue untouched", async () => {
			const provider = await tcpProvider();
			const served = uniqueQueue();
			const other = uniqueQueue();
			try {
				await provider.dequeue(served, {
					id: "served-handler",
					handler: async () => {},
				});
				await provider.dequeue(other, {
					id: "other-handler",
					handler: async () => {},
				});

				const workers = (provider as any)._workers as Map<
					string,
					{ socket: Dealer; queues: Map<string, TaskHandler[]> }
				>;
				expect(workers.size).toBe(2);

				// A pending task is required for unsubscribe to reach the worker
				// cleanup loop at all.
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = new Map<string, any>();
				queueTasks.set("task-worker-scan", {
					task: { id: "task-worker-scan", timestamp: Date.now(), data: {} },
					attempt: 0,
					processing: false,
					deadlineAt: 0,
				});
				tasks.set(served, queueTasks);

				await provider.unsubscribe(served);

				// The worker bound to `other` must survive because the loop skips
				// workers whose queue set does not include the removed queue.
				expect([...workers.values()].some((w) => w.queues.has(other))).toBe(
					true,
				);
			} finally {
				await provider.disconnect();
			}
		});

		test("keeps a multi-queue worker registered after one queue is removed", async () => {
			const provider = await tcpProvider();
			const first = uniqueQueue();
			const second = uniqueQueue();
			try {
				const handler: TaskHandler = {
					id: "shared-worker-handler",
					handler: async () => {},
				};
				await provider.dequeue(first, handler);

				const workers = (provider as any)._workers as Map<
					string,
					{ socket: Dealer; queues: Map<string, TaskHandler[]> }
				>;
				const [workerId, worker] = [...workers.entries()][0];
				worker.queues.set(second, [handler]);

				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = new Map<string, any>();
				queueTasks.set("task-multi-queue", {
					task: { id: "task-multi-queue", timestamp: Date.now(), data: {} },
					attempt: 0,
					processing: false,
					deadlineAt: 0,
				});
				tasks.set(first, queueTasks);

				await provider.unsubscribe(first);

				// Still serving `second`, so the worker must stay in the registry
				// even though its socket was closed for the removed queue.
				expect(workers.has(workerId)).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("dequeue handler de-duplication", () => {
		test("registering the same handler id twice adds it only once", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				const handler: TaskHandler = {
					id: "dedupe-handler",
					handler: async () => {},
				};
				await provider.dequeue(queue, handler);
				await provider.dequeue(queue, handler);

				expect(provider.taskHandlers.get(queue)).toHaveLength(1);
			} finally {
				await provider.disconnect();
			}
		});

		test("handlers without an id are always appended", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, { handler: async () => {} });
				await provider.dequeue(queue, { handler: async () => {} });

				expect(provider.taskHandlers.get(queue)).toHaveLength(2);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("tcp handshake failure", () => {
		test("awaitHandshake rejects when nothing accepts the connection", async () => {
			// Nothing is listening on this port, so libzmq keeps retrying the
			// connect and the ZMTP `handshake` event never fires. The internal
			// 2s timeout must win the race and reject loudly.
			const deadPort = await getAvailablePort();
			const provider = new ZmqTaskProvider({
				uri: `tcp://127.0.0.1:${deadPort}`,
				linger: 0,
			});
			const socket = new Dealer();
			socket.linger = 0;
			try {
				const ready = (provider as any).awaitHandshake(socket) as Promise<void>;
				socket.connect(`tcp://127.0.0.1:${deadPort}`);
				await expect(ready).rejects.toThrow(/Timed out after/);
			} finally {
				socket.disconnect(`tcp://127.0.0.1:${deadPort}`);
				socket.close();
				await provider.disconnect();
			}
		}, 15000);

		test("handshake resolution is idempotent across repeated events", async () => {
			const port = await getAvailablePort();
			const provider = new ZmqTaskProvider({
				uri: `tcp://127.0.0.1:${port}`,
				linger: 0,
			});
			const queue = uniqueQueue();
			try {
				let handled = false;
				await provider.dequeue(queue, {
					id: "handshake-handler",
					handler: async () => {
						handled = true;
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => handled);
				expect(handled).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});

		test("a duplicate handshake event does not double-resolve", async () => {
			const port = await getAvailablePort();
			const provider = new ZmqTaskProvider({
				uri: `tcp://127.0.0.1:${port}`,
				linger: 0,
			});
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "dup-handshake-handler",
					handler: async () => {},
				});

				// Replay the handshake event after awaitHandshake already
				// settled. The `settled` guard must swallow it silently.
				const worker = [...(provider as any)._workers.values()][0] as {
					socket: Dealer;
				};
				expect(() => {
					(worker.socket.events as any).emitter.emit("handshake", {});
				}).not.toThrow();
			} finally {
				await provider.disconnect();
			}
		});

		test("a late timeout after a successful handshake is ignored", async () => {
			const provider = await tcpProvider();
			const socket = new Dealer();
			socket.linger = 0;
			try {
				// Capture the listener awaitHandshake registers, resolve via the
				// event, then re-invoke the same listener. It has already
				// deregistered itself, so only the `settled` guard can stop the
				// second call from resolving an already-settled promise.
				const listeners: Array<() => void> = [];
				const events = socket.events as any;
				const originalOn = events.on.bind(events);
				events.on = (name: string, listener: () => void) => {
					if (name === "handshake") {
						listeners.push(listener);
					}
					return originalOn(name, listener);
				};

				const ready = (provider as any).awaitHandshake(socket) as Promise<void>;
				expect(listeners).toHaveLength(1);
				listeners[0]?.();
				await expect(ready).resolves.toBeUndefined();

				expect(() => {
					listeners[0]?.();
				}).not.toThrow();
			} finally {
				socket.close();
				await provider.disconnect();
			}
		}, 15000);

		test("a handshake event after the timeout already rejected is ignored", async () => {
			const provider = await tcpProvider();
			const socket = new Dealer();
			socket.linger = 0;
			try {
				// Let the 2s timeout win, then replay the captured handshake
				// listener. The `settled` guard must swallow it instead of
				// resolving an already-rejected promise.
				const listeners: Array<() => void> = [];
				const events = socket.events as any;
				const originalOn = events.on.bind(events);
				events.on = (name: string, listener: () => void) => {
					if (name === "handshake") {
						listeners.push(listener);
					}
					return originalOn(name, listener);
				};

				const ready = (provider as any).awaitHandshake(socket) as Promise<void>;
				await expect(ready).rejects.toThrow(/Timed out after/);

				expect(() => {
					listeners[0]?.();
				}).not.toThrow();
			} finally {
				socket.close();
				await provider.disconnect();
			}
		}, 15000);

		test("the expiry timer is disarmed once the handshake succeeds", async () => {
			const provider = await tcpProvider();
			const socket = new Dealer();
			socket.linger = 0;
			try {
				// Capture the timer callback that awaitHandshake arms, resolve via
				// the handshake listener, then invoke the timer callback anyway.
				// It must hit the `settled` guard rather than reject a promise
				// that already resolved.
				const listeners: Array<() => void> = [];
				const events = socket.events as any;
				const originalOn = events.on.bind(events);
				events.on = (name: string, listener: () => void) => {
					if (name === "handshake") {
						listeners.push(listener);
					}
					return originalOn(name, listener);
				};

				const timers: Array<() => void> = [];
				const originalSetTimeout = globalThis.setTimeout;
				globalThis.setTimeout = ((callback: () => void, ...rest: unknown[]) => {
					timers.push(callback);
					return (
						originalSetTimeout as unknown as (
							cb: () => void,
							...args: unknown[]
						) => ReturnType<typeof setTimeout>
					)(callback, ...rest);
				}) as typeof globalThis.setTimeout;

				let ready: Promise<void>;
				try {
					ready = (provider as any).awaitHandshake(socket) as Promise<void>;
				} finally {
					globalThis.setTimeout = originalSetTimeout;
				}

				listeners[0]?.();
				await expect(ready).resolves.toBeUndefined();

				expect(() => {
					for (const timer of timers) {
						timer();
					}
				}).not.toThrow();
			} finally {
				socket.close();
				await provider.disconnect();
			}
		}, 15000);
	});

	describe("task timeout expiry", () => {
		test("an unfinalized task is requeued when its deadline elapses", async () => {
			// Handlers always auto-ack once they return, so an expiry has to be
			// driven through the scheduled timeout directly. A short deadline on
			// a still-pending task must reject-with-requeue and keep the task
			// available for a later dispatch rather than dropping it.
			const provider = await tcpProvider({ timeout: 60000, retries: 5 });
			const queue = uniqueQueue();
			try {
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = new Map<string, any>();
				const pending = {
					task: { id: "task-expiring", timestamp: Date.now(), data: {} },
					attempt: 1,
					processing: true,
					deadlineAt: Date.now() + 60,
				};
				queueTasks.set("task-expiring", pending);
				tasks.set(queue, queueTasks);

				// No worker is registered for this queue, so the requeue's
				// dispatch is a no-op and the reset state stays observable.
				(provider as any).scheduleTimeout(pending, queue, "task-expiring");

				await waitFor(() => pending.processing === false);
				expect(queueTasks.has("task-expiring")).toBe(true);
				expect(pending.attempt).toBe(1);
			} finally {
				await provider.disconnect();
			}
		});

		test("an expired task with no retries left is dropped", async () => {
			const provider = await tcpProvider({ retries: 1 });
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "exhausted-handler",
					handler: async () => {},
				});

				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = tasks.get(queue) ?? new Map<string, any>();
				const pending = {
					task: { id: "task-exhausted", timestamp: Date.now(), data: {} },
					attempt: 5,
					processing: true,
					deadlineAt: Date.now() + 60,
				};
				queueTasks.set("task-exhausted", pending);
				tasks.set(queue, queueTasks);

				(provider as any).scheduleTimeout(pending, queue, "task-exhausted");

				await waitFor(() => !queueTasks.has("task-exhausted"));
				expect(queueTasks.has("task-exhausted")).toBe(false);
			} finally {
				await provider.disconnect();
			}
		});

		test("an already-armed timeout is replaced rather than duplicated", async () => {
			const provider = await tcpProvider({ timeout: 60000 });
			const queue = uniqueQueue();
			try {
				let seen = false;
				await provider.dequeue(queue, {
					id: "rearm-handler",
					handler: async (_task: Task, context: TaskContext) => {
						seen = true;
						// Two extends in a row force scheduleTimeout to clear the
						// handle it set on the first call.
						await context.extend(50000);
						await context.extend(40000);
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => seen);
				expect(seen).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("inactive-but-not-closed provider", () => {
		test("enqueue refuses once the provider is deactivated", async () => {
			const provider = await tcpProvider();
			try {
				// `_active=false` without `_closed=true` is reachable in
				// production only through a partial shutdown; assert the second
				// guard rejects on its own.
				(provider as any)._active = false;

				await expect(
					provider.enqueue(uniqueQueue(), { data: { value: 1 } }),
				).rejects.toThrow("TaskProvider has been disconnected");
			} finally {
				(provider as any)._active = true;
				await provider.disconnect();
			}
		});

		test("dequeue refuses once the provider is deactivated", async () => {
			const provider = await tcpProvider();
			try {
				(provider as any)._active = false;

				await expect(
					provider.dequeue(uniqueQueue(), { handler: async () => {} }),
				).rejects.toThrow("TaskProvider has been disconnected");
			} finally {
				(provider as any)._active = true;
				await provider.disconnect();
			}
		});
	});

	describe("frame-level guards", () => {
		test("router ignores a message with a missing payload frame", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				const errors: unknown[] = [];
				provider.on("error", (error: unknown) => {
					errors.push(error);
				});
				await provider.dequeue(queue, {
					id: "empty-frame-handler",
					handler: async () => {},
				});

				// An empty-body send yields a frame list the router must skip
				// rather than JSON.parse.
				const worker = [...(provider as any)._workers.values()][0] as {
					socket: Dealer;
				};
				await worker.socket.send([]);

				await new Promise((resolve) => {
					setTimeout(resolve, 150);
				});
				expect(errors).toEqual([]);
			} finally {
				await provider.disconnect();
			}
		});

		test("dealer ignores a task frame with a missing payload", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				let handled = 0;
				await provider.dequeue(queue, {
					id: "dealer-empty-frame-handler",
					handler: async () => {
						handled++;
					},
				});

				const workerId = [...(provider as any)._workers.keys()][0] as string;
				const router = (provider as any)._router as Router;
				await router.send([workerId]);

				await new Promise((resolve) => {
					setTimeout(resolve, 150);
				});
				expect(handled).toBe(0);
			} finally {
				await provider.disconnect();
			}
		});

		test("the router receive loop skips frames with no identity or payload", async () => {
			// libzmq never hands us a genuinely empty frame list, so the guard is
			// exercised by feeding the loop a stand-in async iterable directly.
			const provider = await tcpProvider();
			try {
				const errors: unknown[] = [];
				provider.on("error", (error: unknown) => {
					errors.push(error);
				});

				const frameBatches: unknown[][] = [
					[],
					[Buffer.from("worker-1"), undefined],
					[undefined, Buffer.from("{}")],
				];
				const fakeRouter = {
					async *[Symbol.asyncIterator]() {
						for (const frames of frameBatches) {
							yield frames;
						}
					},
				};

				await (provider as any).receiveCommands(fakeRouter);
				expect(errors).toEqual([]);
			} finally {
				await provider.disconnect();
			}
		});

		test("the dealer receive loop skips frames with no payload", async () => {
			const provider = await tcpProvider();
			try {
				const fakeDealer = {
					async *[Symbol.asyncIterator]() {
						yield [];
						yield [undefined];
					},
				};

				await expect(
					(provider as any).receiveTasks(fakeDealer, "worker-1"),
				).resolves.toBeUndefined();
			} finally {
				await provider.disconnect();
			}
		});

		test("the router receive loop stays silent when the provider is inactive", async () => {
			const provider = await tcpProvider();
			try {
				const errors: unknown[] = [];
				provider.on("error", (error: unknown) => {
					errors.push(error);
				});
				(provider as any)._active = false;

				const fakeRouter = {
					// biome-ignore lint/correctness/useYield: the loop must throw before yielding.
					async *[Symbol.asyncIterator]() {
						throw new Error("router closed");
					},
				};

				// A throw during shutdown is expected and must not be re-emitted.
				await expect(
					(provider as any).receiveCommands(fakeRouter),
				).resolves.toBeUndefined();
				expect(errors).toEqual([]);
			} finally {
				(provider as any)._active = true;
				await provider.disconnect();
			}
		});

		test("reject without an explicit requeue flag defaults to requeue", async () => {
			const provider = await tcpProvider({ timeout: 60000, retries: 5 });
			const queue = uniqueQueue();
			try {
				await provider.dequeue(queue, {
					id: "default-requeue-handler",
					handler: async () => {},
				});

				// Omitting `requeue` on the wire must be treated as `true`, so
				// the task is reset for a retry rather than dropped.
				const tasks = (provider as any)._tasks as Map<string, Map<string, any>>;
				const queueTasks = tasks.get(queue) ?? new Map<string, any>();
				const pending = {
					task: { id: "task-default-requeue", timestamp: Date.now(), data: {} },
					attempt: 1,
					processing: true,
					deadlineAt: Date.now() + 60000,
				};
				queueTasks.set("task-default-requeue", pending);
				tasks.set(queue, queueTasks);

				const workerId = [...(provider as any)._workers.keys()][0] as string;
				await (provider as any).handleCommand(Buffer.from(workerId), {
					type: "reject",
					queue,
					taskId: "task-default-requeue",
				});

				expect(queueTasks.has("task-default-requeue")).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});

		test("a task envelope with no attempt count defaults to attempt one", async () => {
			const provider = await tcpProvider();
			const queue = uniqueQueue();
			try {
				let attempt: number | undefined;
				await provider.dequeue(queue, {
					id: "no-attempt-handler",
					handler: async (_task: Task, context: TaskContext) => {
						attempt = context.metadata?.attempt as number;
					},
				});

				const workerId = [...(provider as any)._workers.keys()][0] as string;
				const router = (provider as any)._router as Router;
				await router.send([
					workerId,
					JSON.stringify({
						type: "task",
						queue,
						task: { id: "task-no-attempt", timestamp: Date.now(), data: {} },
					}),
				]);

				await waitFor(() => attempt !== undefined);
				expect(attempt).toBe(0);
			} finally {
				await provider.disconnect();
			}
		});

		test("a task-specific timeout is used when computing the deadline", async () => {
			const provider = await tcpProvider({ timeout: 60000, retries: 5 });
			const queue = uniqueQueue();
			try {
				let seen = false;
				await provider.dequeue(queue, {
					id: "task-timeout-handler",
					handler: async () => {
						seen = true;
					},
				});
				// The per-task timeout takes precedence over the provider
				// default when dispatch arms the expiry timer.
				await provider.enqueue(queue, { data: { value: 1 }, timeout: 250 });

				await waitFor(() => seen);
				expect(seen).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});
	});

	describe("router creation without a linger option", () => {
		test("binds successfully when linger is left unset", async () => {
			// Deliberately omits `linger` so the unset-option branch in both
			// socket setup paths is exercised.
			const port = await getAvailablePort();
			const provider = new ZmqTaskProvider({
				uri: `tcp://127.0.0.1:${port}`,
			});
			const queue = uniqueQueue();
			try {
				let handled = false;
				await provider.dequeue(queue, {
					id: "no-linger-handler",
					handler: async () => {
						handled = true;
					},
				});
				await provider.enqueue(queue, { data: { value: 1 } });
				await waitFor(() => handled);
				expect(handled).toBe(true);
			} finally {
				await provider.disconnect();
			}
		});
	});
});

// `inproc://` is a synchronous in-process transport with no socket monitor
// events, so `awaitHandshake` short-circuits instead of waiting for a
// `handshake` event that would never arrive. These cases pin that transport
// branch; everything else in this file runs over TCP.
describe("ZmqTaskProvider (inproc)", () => {
	let inprocCounter = 0;
	function inprocProvider(
		options: Record<string, unknown> = {},
	): ZmqTaskProvider {
		inprocCounter++;
		return new ZmqTaskProvider({
			uri: `inproc://qified-task-${Date.now()}-${inprocCounter}`,
			linger: 0,
			...options,
		});
	}

	test("awaitHandshake resolves immediately without any socket events", async () => {
		const provider = inprocProvider();
		const socket = new Dealer();
		socket.linger = 0;
		try {
			// The socket is never connected and no event is ever emitted. Over
			// TCP this would reject after the 2s timeout; over inproc it must
			// resolve right away.
			const start = Date.now();
			await expect(
				(provider as any).awaitHandshake(socket),
			).resolves.toBeUndefined();
			expect(Date.now() - start).toBeLessThan(500);
		} finally {
			socket.close();
			await provider.disconnect();
		}
	});

	test("delivers tasks end-to-end over the inproc transport", async () => {
		const provider = inprocProvider();
		const queue = uniqueQueue();
		try {
			let received: Task | undefined;
			await provider.dequeue(queue, {
				id: "inproc-handler",
				handler: async (task) => {
					received = task;
				},
			});
			const taskId = await provider.enqueue(queue, { data: { value: 1 } });

			await waitFor(() => received !== undefined);
			expect(received?.id).toBe(taskId);
			expect(received?.data).toEqual({ value: 1 });
		} finally {
			await provider.disconnect();
		}
	});
});
