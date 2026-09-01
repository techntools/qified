import { randomUUID } from "node:crypto";
import type {
	EnqueueTask,
	Task,
	TaskContext,
	TaskHandler,
	TaskProvider,
	TaskProviderOptions,
} from "qified";
import { Dealer, Router } from "zeromq";

export type ZmqTaskProviderOptions = TaskProviderOptions & {
	uri?: string;
	id?: string;
	linger?: number;
};

export const defaultZmqTaskUri = "tcp://localhost:5559";
export const defaultZmqTaskId = "@qified/zeromq-task";
export const defaultTaskTimeout = 30000;
export const defaultTaskRetries = 3;

type TaskEnvelope = {
	type: "task" | "ack" | "reject" | "extend";
	queue: string;
	task?: Task;
	taskId?: string;
	attempt?: number;
	ttl?: number;
	requeue?: boolean;
};

type PendingTask = {
	task: Task;
	attempt: number;
	processing: boolean;
	deadlineAt: number;
	timeoutHandle?: ReturnType<typeof setTimeout>;
};

type WorkerState = {
	socket: Dealer;
	queues: Map<string, TaskHandler[]>;
};

export class ZmqTaskProvider implements TaskProvider {
	private _id: string;
	private _timeout: number;
	private _retries: number;
	private _uri: string;
	private _linger: number | undefined;
	private _taskHandlers = new Map<string, TaskHandler[]>();
	private _tasks = new Map<string, Map<string, PendingTask>>();
	private _deadLetterQueueName: string | undefined;
	private _workers = new Map<string, WorkerState>();
	private _router: Router | undefined;
	private _creatingRouter: Promise<Router> | undefined;
	private _active = true;
	private _closed = false;

	constructor(options: ZmqTaskProviderOptions = {}) {
		this._id = options.id ?? defaultZmqTaskId;
		this._timeout = options.timeout ?? defaultTaskTimeout;
		this._retries = options.retries ?? defaultTaskRetries;
		this._uri = options.uri ?? defaultZmqTaskUri;
		this._linger = options.linger;
		this._deadLetterQueueName = options.deadLetterQueue;
	}

	public get id(): string {
		return this._id;
	}

	public set id(id: string) {
		this._id = id;
	}

	public get timeout(): number {
		return this._timeout;
	}

	public set timeout(timeout: number) {
		this._timeout = timeout;
	}

	public get retries(): number {
		return this._retries;
	}

	public set retries(retries: number) {
		this._retries = retries;
	}

	public get deadLetterQueue(): string | undefined {
		return this._deadLetterQueueName;
	}

	public set deadLetterQueue(name: string | undefined) {
		this._deadLetterQueueName = name;
	}

	public get taskHandlers(): Map<string, TaskHandler[]> {
		return this._taskHandlers;
	}

	public set taskHandlers(value: Map<string, TaskHandler[]>) {
		this._taskHandlers = value;
	}

	private generateTaskId(): string {
		return `task-${randomUUID()}`;
	}

	private async createRouter(): Promise<Router> {
		if (this._router) {
			return this._router;
		}
		if (!this._creatingRouter) {
			const router = new Router();
			if (this._linger !== undefined) {
				router.linger = this._linger;
			}
			this._creatingRouter = router.bind(this._uri).then(() => {
				this._router = router;
				void this.receiveCommands(router);
				return router;
			});
		}
		return this._creatingRouter;
	}

	private async receiveCommands(router: Router): Promise<void> {
		try {
			for await (const frames of router) {
				const identity = frames[0];
				const payload = frames.at(-1);
				if (!identity || !payload) {
					continue;
				}
				const command = JSON.parse(payload.toString()) as TaskEnvelope;
				await this.handleCommand(identity, command);
			}
		} catch {
			// Router closed during shutdown.
		}
	}

	private async handleCommand(
		identity: Buffer,
		command: TaskEnvelope,
	): Promise<void> {
		if (!command.taskId) {
			return;
		}
		const workerId = identity.toString();
		const worker = this._workers.get(workerId);
		if (!worker) {
			return;
		}
		const queueTasks = this._tasks.get(command.queue);
		if (!queueTasks?.has(command.taskId)) {
			return;
		}

		if (command.type === "ack") {
			this.finishTask(command.queue, command.taskId);
		} else if (command.type === "reject") {
			await this.rejectTask(
				command.queue,
				command.taskId,
				command.requeue ?? true,
			);
		} else if (command.type === "extend" && command.ttl !== undefined) {
			this.extendTask(command.queue, command.taskId, command.ttl);
		}
	}

	public async enqueue(queue: string, taskData: EnqueueTask): Promise<string> {
		if (this._closed) {
			throw new Error("TaskProvider has been disconnected");
		}
		if (!this._active) {
			throw new Error("TaskProvider has been disconnected");
		}
		await this.createRouter();
		const task: Task = {
			id: this.generateTaskId(),
			timestamp: Date.now(),
			...taskData,
		};
		const queueTasks = this._tasks.get(queue) ?? new Map<string, PendingTask>();
		queueTasks.set(task.id, {
			task,
			attempt: 0,
			processing: false,
			deadlineAt: 0,
		});
		this._tasks.set(queue, queueTasks);
		await this.dispatch(queue);
		return task.id;
	}

	public async dequeue(queue: string, handler: TaskHandler): Promise<void> {
		if (this._closed) {
			throw new Error("TaskProvider has been disconnected");
		}
		if (!this._active) {
			throw new Error("TaskProvider has been disconnected");
		}
		const handlers = this._taskHandlers.get(queue) ?? [];
		if (
			!handler.id ||
			!handlers.some((existing) => existing.id === handler.id)
		) {
			handlers.push(handler);
		}
		this._taskHandlers.set(queue, handlers);

		await this.createRouter();

		const existingWorker = [...this._workers.entries()].find(([, w]) =>
			w.queues.has(queue),
		);
		if (existingWorker) {
			existingWorker[1].queues.set(queue, handlers);
			await this.dispatch(queue);
			return;
		}

		const workerId = `${this._id}-${randomUUID()}`;
		const socket = new Dealer();
		socket.routingId = workerId;
		if (this._linger !== undefined) {
			socket.linger = this._linger;
		}
		const ready = this.waitForConnect(socket);
		socket.connect(this._uri);
		await ready;
		const queues = new Map<string, TaskHandler[]>();
		queues.set(queue, handlers);
		this._workers.set(workerId, { socket, queues });
		void this.receiveTasks(socket, workerId);
		await this.dispatch(queue);
	}

	private async receiveTasks(socket: Dealer, workerId: string): Promise<void> {
		try {
			for await (const frames of socket) {
				const payload = frames.at(-1);
				if (!payload) {
					continue;
				}
				const envelope = JSON.parse(payload.toString()) as TaskEnvelope;
				if (envelope.type === "task" && envelope.task) {
					await this.processTask(
						workerId,
						envelope.queue,
						envelope.task,
						envelope.attempt ?? 1,
					);
				}
			}
		} catch {
			// Dealer closed during shutdown.
		}
	}

	private async waitForConnect(socket: Dealer): Promise<void> {
		// Resolve when ZMQ reports the dealer's pipe is fully open to the
		// router. The relevant events (in order of arrival) are:
		//
		//   `connect`        — outgoing TCP/IPC socket established
		//   `connect:delay`  — connect succeeded after libzmq retried
		//   `handshake`      — ZMTP handshake completed (true readiness gate)
		//   `accept`         — peer accepted our connection
		//
		// We resolve on whichever arrives first. The `handshake` event is the
		// strictest signal — after it fires, libzmq guarantees the peer's pipe
		// is open and `router.send(...)` will not silently drop the message
		// because the dealer is still in mid-handshake.
		//
		// `inproc://` is special: it is a synchronous in-process transport with
		// no socket monitor events. The pipe is open as soon as `connect()`
		// returns, so we resolve immediately without waiting on events.
		//
		// A 2-second fallback covers catastrophic failures (wrong URI, broker
		// down) for non-inproc transports. On a healthy runner all of these
		// events fire in single-digit ms; on cold CI runners or under load we
		// may see hundreds of ms. If the fallback wins the race the socket is
		// almost certainly not ready and the next `router.send` would silently
		// drop, so we throw to fail loudly instead of producing a "received:
		// undefined" timeout 30s later.
		if (this._uri.startsWith("inproc://")) {
			return;
		}
		const FALLBACK_TIMEOUT_MS = 2000;
		const ready = new Promise<void>((resolve, reject) => {
			let settled = false;
			const events = socket.events;
			const onReady = () => {
				if (settled) {
					return;
				}
				settled = true;
				clearTimeout(timer);
				events.off("connect", onReady);
				events.off("connect:delay", onReady);
				events.off("handshake", onReady);
				events.off("accept", onReady);
				resolve();
			};
			const onTimeout = () => {
				if (settled) {
					return;
				}
				settled = true;
				events.off("connect", onReady);
				events.off("connect:delay", onReady);
				events.off("handshake", onReady);
				events.off("accept", onReady);
				reject(
					new Error(
						`Timed out after ${FALLBACK_TIMEOUT_MS}ms waiting for dealer socket to connect to router`,
					),
				);
			};
			const timer = setTimeout(onTimeout, FALLBACK_TIMEOUT_MS);
			events.on("connect", onReady);
			events.on("connect:delay", onReady);
			events.on("handshake", onReady);
			events.on("accept", onReady);
		});
		await ready;
	}

	private async dispatch(queue: string): Promise<void> {
		const router = this._router;
		const queueTasks = this._tasks.get(queue);
		if (!router || !queueTasks) {
			return;
		}
		if (this._closed) {
			return;
		}
		const worker = [...this._workers.entries()].find(([, item]) =>
			item.queues.has(queue),
		);
		if (!worker) {
			return;
		}
		const workerId = worker[0];
		for (const pending of queueTasks.values()) {
			if (pending.processing) {
				continue;
			}
			pending.processing = true;
			pending.attempt++;
			pending.deadlineAt = Date.now() + (pending.task.timeout ?? this._timeout);
			try {
				await router.send([
					workerId,
					JSON.stringify({
						type: "task",
						queue,
						task: pending.task,
						attempt: pending.attempt,
					}),
				]);
			} catch {
				// Send failed (router closed mid-flight). Roll back the
				// optimistic mutations so the task can be retried later.
				pending.processing = false;
				pending.attempt--;
				return;
			}
			this.scheduleTimeout(pending, queue, pending.task.id);
			break;
		}
	}

	private scheduleTimeout(
		pending: PendingTask,
		queue: string,
		taskId: string,
	): void {
		const ttl = Math.max(0, pending.deadlineAt - Date.now());
		if (pending.timeoutHandle) {
			clearTimeout(pending.timeoutHandle);
		}
		pending.timeoutHandle = setTimeout(() => {
			void this.rejectTask(queue, taskId, true);
		}, ttl);
	}

	private async processTask(
		workerId: string,
		queue: string,
		task: Task,
		attempt: number,
	): Promise<void> {
		const handlers = this._taskHandlers.get(queue) ?? [];
		if (handlers.length === 0) {
			return;
		}
		const maxRetries = task.maxRetries ?? this._retries;
		let finalized = false;
		const send = async (envelope: TaskEnvelope): Promise<void> => {
			const worker = this._workers.get(workerId);
			if (worker) {
				await worker.socket.send(JSON.stringify(envelope));
			}
		};
		const context: TaskContext = {
			ack: async () => {
				if (!finalized) {
					finalized = true;
					await send({ type: "ack", queue, taskId: task.id });
				}
			},
			reject: async (requeue = true) => {
				if (!finalized) {
					finalized = true;
					await send({ type: "reject", queue, taskId: task.id, requeue });
				}
			},
			extend: async (ttl: number) => {
				if (!finalized) {
					await send({ type: "extend", queue, taskId: task.id, ttl });
				}
			},
			metadata: { attempt: Math.max(0, attempt - 1), maxRetries },
		};

		for (const handler of handlers) {
			try {
				await handler.handler(task, context);
			} catch {
				if (!finalized) {
					await context.reject(true);
				}
				finalized = true;
				break;
			}
			if (finalized) {
				break;
			}
		}
		await context.ack();
	}

	private finishTask(queue: string, taskId: string): void {
		const queueTasks = this._tasks.get(queue);
		if (!queueTasks) {
			return;
		}
		const pending = queueTasks.get(taskId);
		if (!pending) {
			return;
		}
		if (pending.timeoutHandle) {
			clearTimeout(pending.timeoutHandle);
			pending.timeoutHandle = undefined;
		}
		queueTasks.delete(taskId);
		if (queueTasks.size > 0) {
			void this.dispatch(queue);
		}
	}

	private async rejectTask(
		queue: string,
		taskId: string,
		requeue: boolean,
	): Promise<void> {
		const queueTasks = this._tasks.get(queue);
		const pending = queueTasks?.get(taskId);
		if (!pending) {
			return;
		}
		if (requeue && pending.attempt < this._retries) {
			pending.processing = false;
			if (pending.timeoutHandle) {
				clearTimeout(pending.timeoutHandle);
				pending.timeoutHandle = undefined;
			}
			await this.dispatch(queue);
			return;
		}
		if (this._deadLetterQueueName) {
			const deadLetters =
				this._tasks.get(this._deadLetterQueueName) ??
				new Map<string, PendingTask>();
			deadLetters.set(`${taskId}#${randomUUID()}`, {
				...pending,
				task: {
					...pending.task,
					headers: {
						...pending.task.headers,
						"x-qified-source-queue": queue,
					},
				},
				processing: false,
			});
			this._tasks.set(this._deadLetterQueueName, deadLetters);
		}
		this.finishTask(queue, taskId);
	}

	private extendTask(queue: string, taskId: string, ttl: number): void {
		const pending = this._tasks.get(queue)?.get(taskId);
		if (!pending) {
			return;
		}
		pending.deadlineAt = Date.now() + ttl;
		this.scheduleTimeout(pending, queue, taskId);
	}

	public async unsubscribe(queue: string, id?: string): Promise<void> {
		if (this._closed) {
			this._taskHandlers.delete(queue);
			this._tasks.delete(queue);
			return;
		}
		const handlers = this._taskHandlers.get(queue);
		if (!handlers) {
			return;
		}
		if (id) {
			const remaining = handlers.filter((handler) => handler.id !== id);
			if (remaining.length > 0) {
				this._taskHandlers.set(queue, remaining);
			} else {
				this._taskHandlers.delete(queue);
			}
		} else {
			this._taskHandlers.delete(queue);
		}

		// Remove any pending tasks that can no longer be handled to avoid silent acks.
		const queueTasks = this._tasks.get(queue);
		if (queueTasks && this._taskHandlers.get(queue) === undefined) {
			for (const pending of queueTasks.values()) {
				if (pending.timeoutHandle) {
					clearTimeout(pending.timeoutHandle);
				}
			}
			queueTasks.clear();
			this._tasks.delete(queue);

			// Close the worker(s) bound to this queue to avoid leaking sockets.
			const workersToClose: Dealer[] = [];
			for (const [workerId, worker] of this._workers) {
				if (worker.queues.has(queue)) {
					worker.queues.delete(queue);
					workersToClose.push(worker.socket);
					if (worker.queues.size === 0) {
						this._workers.delete(workerId);
					}
				}
			}
			for (const socket of workersToClose) {
				this.closeSocket(socket);
			}
		}
	}

	private closeSocket(socket: Dealer | Router): void {
		try {
			socket.close();
		} catch {
			// Socket already closed or close raced with shutdown.
		}
	}

	/**
	 * Clear all handler/task/worker state and re-enable the provider without
	 * tearing down the bound router. Intended for tests that reuse a single
	 * provider across multiple cases; production code should call `disconnect()`
	 * and construct a new instance instead.
	 */
	public async reset(): Promise<void> {
		// Close any active workers but keep the router bound so the next
		// dequeue/enqueue can reuse the inproc transport without rebinding.
		const workersToClose = [...this._workers.values()];
		this._workers.clear();
		for (const tasks of this._tasks.values()) {
			for (const pending of tasks.values()) {
				if (pending.timeoutHandle) {
					clearTimeout(pending.timeoutHandle);
				}
			}
		}
		this._taskHandlers.clear();
		this._tasks.clear();
		for (const worker of workersToClose) {
			this.closeSocket(worker.socket);
		}
		this._active = true;
		this._closed = false;
		// Restore constructor defaults so tests that mutate these fields do
		// not leak into siblings. The default URI is preserved so the bound
		// router stays reachable.
		this._id = defaultZmqTaskId;
		this._timeout = defaultTaskTimeout;
		this._retries = defaultTaskRetries;
		this._deadLetterQueueName = undefined;
	}

	public async disconnect(): Promise<void> {
		if (this._closed) {
			return;
		}
		this._closed = true;
		this._active = false;
		for (const tasks of this._tasks.values()) {
			for (const pending of tasks.values()) {
				if (pending.timeoutHandle) {
					clearTimeout(pending.timeoutHandle);
				}
			}
		}
		// Snapshot workers and close their sockets before clearing the map so
		// that any in-flight `dispatch` that already passed the worker existence
		// check still sees the worker when it sends.
		const workersToClose = [...this._workers.values()];
		this._workers.clear();
		this._taskHandlers.clear();
		this._tasks.clear();
		for (const worker of workersToClose) {
			this.closeSocket(worker.socket);
		}
		if (this._router) {
			const router = this._router;
			this._router = undefined;
			this._creatingRouter = undefined;
			this.closeSocket(router);
		}
	}

	public getDeadLetterTasks(queue: string): Task[] {
		const deadLetterQueue = this._deadLetterQueueName;
		if (!deadLetterQueue) {
			return [];
		}
		return [...(this._tasks.get(deadLetterQueue)?.values() ?? [])]
			.filter(
				(pending) => pending.task.headers?.["x-qified-source-queue"] === queue,
			)
			.map((pending) => ({
				...pending.task,
				headers: pending.task.headers
					? { ...pending.task.headers }
					: pending.task.headers,
			}));
	}
}
