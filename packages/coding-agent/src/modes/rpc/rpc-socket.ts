/**
 * RPC socket sidecar: Unix domain socket server for RPC commands.
 *
 * Runs alongside another mode (typically TUI) to provide programmatic access
 * to the same AgentSession. Commands and events use the same JSONL protocol
 * as the stdin/stdout RPC mode.
 *
 * Key differences from standalone RPC mode:
 * - Does NOT bind extensions or create an ExtensionUIContext (the primary mode owns that)
 * - Session-mutating commands (new_session, switch_session, fork) are blocked
 *   to prevent TUI state desync
 * - Multiple clients can connect simultaneously; each gets its own event stream
 */

import * as fs from "node:fs";
import * as net from "node:net";
import type { AgentSession } from "../../core/agent-session.js";
import { attachJsonlLineReader, serializeJsonLine } from "./jsonl.js";
import { createRpcCommandHandler } from "./rpc-command-handler.js";
import type { RpcCommand, RpcResponse } from "./rpc-types.js";

export interface RpcSocketServer {
	/** Close the server and clean up the socket file. */
	close(): Promise<void>;
	/** The socket path this server is listening on. */
	socketPath: string;
}

/**
 * Start an RPC socket server alongside the current mode.
 *
 * The server accepts connections on a Unix domain socket and handles
 * the same RPC command protocol as `--mode rpc`, minus session-mutating
 * commands that would desync the TUI.
 */
export function startRpcSocket(session: AgentSession, socketPath: string): RpcSocketServer {
	// Clean up stale socket from a previous crashed process
	try {
		fs.unlinkSync(socketPath);
	} catch {
		// Ignore - file doesn't exist
	}

	const server = net.createServer((socket) => {
		handleConnection(session, socket);
	});

	server.on("error", (err) => {
		console.error(`[rpc-socket] Server error: ${err.message}`);
	});

	server.listen(socketPath, () => {
		// Set permissions: owner-only access (0o600)
		try {
			fs.chmodSync(socketPath, 0o600);
		} catch {
			// Best effort - some systems may not support this
		}
	});

	const cleanup = () => {
		try {
			fs.unlinkSync(socketPath);
		} catch {
			// Ignore
		}
	};

	// Clean up socket file on process exit
	process.on("exit", cleanup);

	return {
		socketPath,
		async close() {
			return new Promise<void>((resolve, reject) => {
				// Close all existing connections
				server.close((err) => {
					cleanup();
					process.off("exit", cleanup);
					if (err) reject(err);
					else resolve();
				});
			});
		},
	};
}

/**
 * Handle a single client connection.
 */
function handleConnection(session: AgentSession, socket: net.Socket): void {
	const output = (obj: RpcResponse | object) => {
		if (!socket.writable) return;
		try {
			socket.write(serializeJsonLine(obj));
		} catch {
			// Socket may have been destroyed between the writable check and write
		}
	};

	// Create command handler in sidecar mode (blocks session-mutating commands)
	const handleCommand = createRpcCommandHandler({
		session,
		isSidecar: true,
		onPromptError: (id, msg) => output({ id, type: "response", command: "prompt", success: false, error: msg }),
	});

	// Subscribe to agent events and forward to this client
	const unsubscribe = session.subscribe((event) => {
		output(event);
	});

	// Set up JSONL reader for incoming commands
	const detach = attachJsonlLineReader(socket, (line) => {
		void handleLine(line);
	});

	async function handleLine(line: string): Promise<void> {
		try {
			const parsed = JSON.parse(line);

			// Ignore extension UI responses — the primary mode handles those
			if (parsed.type === "extension_ui_response") {
				return;
			}

			const command = parsed as RpcCommand;
			const response = await handleCommand(command);
			output(response);
		} catch (e: any) {
			output({
				type: "response",
				command: "parse",
				success: false,
				error: `Failed to parse command: ${e.message}`,
			} as RpcResponse);
		}
	}

	// Clean up on disconnect
	socket.on("close", () => {
		unsubscribe();
		detach();
	});

	socket.on("error", () => {
		unsubscribe();
		detach();
	});
}
