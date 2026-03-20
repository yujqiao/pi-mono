import { existsSync, unlinkSync } from "node:fs";
import * as net from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import type { AgentSession } from "../src/core/agent-session.js";
import { AuthStorage } from "../src/core/auth-storage.js";
import { ModelRegistry } from "../src/core/model-registry.js";
import { createAgentSession } from "../src/core/sdk.js";
import { SessionManager } from "../src/core/session-manager.js";
import { SettingsManager } from "../src/core/settings-manager.js";
import { serializeJsonLine } from "../src/modes/rpc/jsonl.js";
import { type RpcSocketServer, startRpcSocket } from "../src/modes/rpc/rpc-socket.js";
import type { RpcCommand, RpcResponse } from "../src/modes/rpc/rpc-types.js";

// ============================================================================
// Helpers
// ============================================================================

function getSocketPath(): string {
	return join(tmpdir(), `pi-rpc-test-${process.pid}-${Date.now()}.sock`);
}

/**
 * Minimal JSONL reader for test client.
 */
function readJsonLines(socket: net.Socket, onLine: (data: any) => void): void {
	let buffer = "";
	socket.on("data", (chunk) => {
		buffer += chunk.toString();
		while (true) {
			const idx = buffer.indexOf("\n");
			if (idx === -1) break;
			const line = buffer.slice(0, idx);
			buffer = buffer.slice(idx + 1);
			try {
				onLine(JSON.parse(line));
			} catch {
				// ignore
			}
		}
	});
}

/**
 * Send an RPC command and wait for the response.
 */
function sendCommand(socket: net.Socket, command: RpcCommand): Promise<RpcResponse> {
	return new Promise((resolve, reject) => {
		const id = `test-${Date.now()}-${Math.random()}`;
		const fullCommand = { ...command, id };
		const timeout = setTimeout(() => reject(new Error(`Timeout waiting for response to ${command.type}`)), 10000);

		const handler = (data: any) => {
			if (data.type === "response" && data.id === id) {
				clearTimeout(timeout);
				socket.off("parsed", handler);
				resolve(data as RpcResponse);
			}
		};

		// Use a custom event to route parsed lines
		socket.on("parsed", handler);
		socket.write(serializeJsonLine(fullCommand));
	});
}

/**
 * Connect to socket and set up JSON line parsing.
 * Parsed objects are emitted via "parsed" event on the socket.
 */
function connectClient(socketPath: string): Promise<net.Socket> {
	return new Promise((resolve, reject) => {
		const socket = net.connect(socketPath);
		socket.on("connect", () => {
			readJsonLines(socket, (data) => {
				socket.emit("parsed", data);
			});
			resolve(socket);
		});
		socket.on("error", reject);
	});
}

// ============================================================================
// Tests
// ============================================================================

describe("RPC Socket Server", () => {
	let socketPath: string;
	let server: RpcSocketServer;
	let session: AgentSession;
	let clients: net.Socket[];

	beforeEach(async () => {
		socketPath = getSocketPath();
		clients = [];

		const authStorage = AuthStorage.create();
		const modelRegistry = new ModelRegistry(authStorage);

		const result = await createAgentSession({
			sessionManager: SessionManager.inMemory(),
			settingsManager: SettingsManager.inMemory(),
			authStorage,
			modelRegistry,
		});
		session = result.session;
	});

	afterEach(async () => {
		for (const client of clients) {
			client.destroy();
		}
		if (server) {
			await server.close();
		}
		session?.dispose();
		// Clean up socket file
		try {
			unlinkSync(socketPath);
		} catch {
			// ignore
		}
	});

	test("should start and accept connections", async () => {
		server = startRpcSocket(session, socketPath);

		// Wait for server to be listening
		await new Promise((resolve) => setTimeout(resolve, 100));
		expect(existsSync(socketPath)).toBe(true);

		const client = await connectClient(socketPath);
		clients.push(client);

		// Connection established
		expect(client.writable).toBe(true);
	});

	test("should handle get_state command", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client = await connectClient(socketPath);
		clients.push(client);

		const response = await sendCommand(client, { type: "get_state" });
		expect(response.success).toBe(true);
		if (response.success && response.command === "get_state") {
			expect(response.data.isStreaming).toBe(false);
			expect(response.data.messageCount).toBe(0);
		}
	});

	test("should handle get_commands command", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client = await connectClient(socketPath);
		clients.push(client);

		const response = await sendCommand(client, { type: "get_commands" });
		expect(response.success).toBe(true);
	});

	test("should block new_session in sidecar mode", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client = await connectClient(socketPath);
		clients.push(client);

		const response = await sendCommand(client, { type: "new_session" });
		expect(response.success).toBe(false);
		if (!response.success) {
			expect(response.error).toContain("new_session");
			expect(response.error).toContain("not supported via RPC socket sidecar");
		}
	});

	test("should block switch_session in sidecar mode", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client = await connectClient(socketPath);
		clients.push(client);

		const response = await sendCommand(client, { type: "switch_session", sessionPath: "/tmp/fake.jsonl" });
		expect(response.success).toBe(false);
		if (!response.success) {
			expect(response.error).toContain("switch_session");
			expect(response.error).toContain("not supported via RPC socket sidecar");
		}
	});

	test("should block fork in sidecar mode", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client = await connectClient(socketPath);
		clients.push(client);

		const response = await sendCommand(client, { type: "fork", entryId: "fake-id" });
		expect(response.success).toBe(false);
		if (!response.success) {
			expect(response.error).toContain("fork");
			expect(response.error).toContain("not supported via RPC socket sidecar");
		}
	});

	test("should support multiple clients", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client1 = await connectClient(socketPath);
		const client2 = await connectClient(socketPath);
		clients.push(client1, client2);

		// Both should get responses
		const [r1, r2] = await Promise.all([
			sendCommand(client1, { type: "get_state" }),
			sendCommand(client2, { type: "get_state" }),
		]);

		expect(r1.success).toBe(true);
		expect(r2.success).toBe(true);
	});

	test("should handle client disconnect gracefully", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client1 = await connectClient(socketPath);
		const client2 = await connectClient(socketPath);
		clients.push(client2); // Only keep client2 for cleanup

		// Disconnect client1
		client1.destroy();
		await new Promise((resolve) => setTimeout(resolve, 100));

		// client2 should still work
		const response = await sendCommand(client2, { type: "get_state" });
		expect(response.success).toBe(true);
	});

	test("should handle invalid JSON gracefully", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client = await connectClient(socketPath);
		clients.push(client);

		// Send invalid JSON
		const errorPromise = new Promise<any>((resolve) => {
			client.on("parsed", (data: any) => {
				if (data.type === "response" && data.command === "parse") {
					resolve(data);
				}
			});
		});

		client.write("not valid json\n");
		const response = await errorPromise;
		expect(response.success).toBe(false);
		expect(response.error).toContain("Failed to parse");
	});

	test("should handle unknown commands", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client = await connectClient(socketPath);
		clients.push(client);

		const response = await sendCommand(client, { type: "nonexistent_command" } as any);
		expect(response.success).toBe(false);
		if (!response.success) {
			expect(response.error).toContain("Unknown command");
		}
	});

	test("should clean up socket file on close", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));
		expect(existsSync(socketPath)).toBe(true);

		await server.close();
		expect(existsSync(socketPath)).toBe(false);

		// Prevent double-close in afterEach
		server = undefined!;
	});

	test("should handle stale socket file", async () => {
		// Create a stale socket file
		const { writeFileSync } = await import("node:fs");
		writeFileSync(socketPath, "stale");
		expect(existsSync(socketPath)).toBe(true);

		// Server should start successfully by unlinking the stale file
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client = await connectClient(socketPath);
		clients.push(client);

		const response = await sendCommand(client, { type: "get_state" });
		expect(response.success).toBe(true);
	});

	test("should ignore extension_ui_response messages", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client = await connectClient(socketPath);
		clients.push(client);

		// Send an extension_ui_response — should not crash or return error
		client.write(
			serializeJsonLine({
				type: "extension_ui_response",
				id: "fake-id",
				value: "test",
			}),
		);

		// Should still be able to send normal commands
		await new Promise((resolve) => setTimeout(resolve, 100));
		const response = await sendCommand(client, { type: "get_state" });
		expect(response.success).toBe(true);
	});
});

// ============================================================================
// Integration tests (require API key)
// ============================================================================

describe.skipIf(!process.env.ANTHROPIC_API_KEY && !process.env.ANTHROPIC_OAUTH_TOKEN)("RPC Socket Integration", () => {
	let socketPath: string;
	let server: RpcSocketServer;
	let session: AgentSession;
	let clients: net.Socket[];

	beforeEach(async () => {
		socketPath = getSocketPath();
		clients = [];

		const authStorage = AuthStorage.create();
		const modelRegistry = new ModelRegistry(authStorage);

		const result = await createAgentSession({
			sessionManager: SessionManager.inMemory(),
			settingsManager: SettingsManager.inMemory(),
			authStorage,
			modelRegistry,
			model: (await modelRegistry.getAvailable()).find((m) => m.provider === "anthropic" && m.id.includes("sonnet")),
		});
		session = result.session;
	});

	afterEach(async () => {
		for (const client of clients) {
			client.destroy();
		}
		if (server) {
			await server.close();
		}
		session?.dispose();
		try {
			unlinkSync(socketPath);
		} catch {
			// ignore
		}
	});

	test("should stream events for prompt", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client = await connectClient(socketPath);
		clients.push(client);

		// Collect events
		const events: any[] = [];
		client.on("parsed", (data: any) => {
			if (data.type !== "response") {
				events.push(data);
			}
		});

		// Send prompt
		const response = await sendCommand(client, {
			type: "prompt",
			message: "Reply with just the word 'pong'",
		});
		expect(response.success).toBe(true);

		// Wait for agent_end
		await new Promise<void>((resolve, reject) => {
			const timeout = setTimeout(() => reject(new Error("Timeout waiting for agent_end")), 60000);
			client.on("parsed", (data: any) => {
				if (data.type === "agent_end") {
					clearTimeout(timeout);
					resolve();
				}
			});
		});

		// Should have received streaming events
		const eventTypes = events.map((e) => e.type);
		expect(eventTypes).toContain("agent_start");
		expect(eventTypes).toContain("agent_end");
		expect(eventTypes).toContain("message_start");
	}, 90000);

	test("should broadcast events to multiple clients", async () => {
		server = startRpcSocket(session, socketPath);
		await new Promise((resolve) => setTimeout(resolve, 100));

		const client1 = await connectClient(socketPath);
		const client2 = await connectClient(socketPath);
		clients.push(client1, client2);

		const events1: any[] = [];
		const events2: any[] = [];

		client1.on("parsed", (data: any) => {
			if (data.type !== "response") events1.push(data);
		});
		client2.on("parsed", (data: any) => {
			if (data.type !== "response") events2.push(data);
		});

		// Send prompt from client1
		await sendCommand(client1, {
			type: "prompt",
			message: "Reply with just 'hello'",
		});

		// Wait for agent_end on both clients
		await Promise.all([
			new Promise<void>((resolve, reject) => {
				const timeout = setTimeout(() => reject(new Error("Timeout c1")), 60000);
				client1.on("parsed", (data: any) => {
					if (data.type === "agent_end") {
						clearTimeout(timeout);
						resolve();
					}
				});
			}),
			new Promise<void>((resolve, reject) => {
				const timeout = setTimeout(() => reject(new Error("Timeout c2")), 60000);
				client2.on("parsed", (data: any) => {
					if (data.type === "agent_end") {
						clearTimeout(timeout);
						resolve();
					}
				});
			}),
		]);

		// Both should have received events
		expect(events1.some((e) => e.type === "agent_start")).toBe(true);
		expect(events2.some((e) => e.type === "agent_start")).toBe(true);
	}, 90000);
});
