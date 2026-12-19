// hya-bus process adapter. Edit bundles/shared/hya-bus-process/process.ts,
// then run bun bundles/shared/hya-bus-process/sync.ts to refresh bundle assets.
import { createInterface } from "node:readline";

/** Process protocol v1 retains JSON-RPC framing. Validate business data at the endpoint. */
export type BusRequest = Record<string, unknown> & {
  method: string;
  id?: number | string;
  params?: unknown;
};

export type BusHandler = (frame: BusRequest) => void | boolean | Promise<void | boolean>;

export interface BusHandlers {
  /** Return true to stop. Detach tasks awaiting reverse calls so the reader stays live. */
  request: BusHandler;
  /** Route replies by shape before consulting IDs. Each direction owns its ID space. */
  response?: (frame: Record<string, unknown>) => void;
  /** Strict endpoints report protocol errors by default. Hooks may ignore invalid input. */
  malformed?: (kind: "json" | "frame") => void;
}

/** Send a frame without blocking dispatch of a reverse call. */
export function sendFrame(frame: unknown, flushed?: () => void): void {
  process.stdout.write(JSON.stringify(frame) + "\n", flushed);
}

/** Wait for the write before advancing a serial stream or closing the transport. */
export function flushFrame(frame: unknown): Promise<void> {
  return new Promise((resolve, reject) => {
    process.stdout.write(JSON.stringify(frame) + "\n", (err) => err ? reject(err) : resolve());
  });
}

/** One transport per process. No credentials, grants or routes are shared between bundles. */
export class ProcessBus {
  private readonly reader = createInterface({ input: process.stdin, crlfDelay: Infinity, terminal: false });

  close(): void {
    this.reader.close();
  }

  async serve(handlers: BusHandlers): Promise<void> {
    try {
      for await (const line of this.reader) {
        if (!line.trim()) continue;
        let frame: unknown;
        try {
          frame = JSON.parse(line);
        } catch {
          if (handlers.malformed) handlers.malformed("json");
          else await flushFrame({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } });
          continue;
        }
        const message = frame && typeof frame === "object" && !Array.isArray(frame)
          ? frame as Record<string, unknown> : null;
        if (message && handlers.response && !("method" in message)) {
          // Do not leave the reverse call pending or hand a malformed error
          // (e.g. error: null) to an endpoint expecting an RPC error object.
          if (typeof message.id !== "string" && !Number.isSafeInteger(message.id)) {
            handlers.malformed?.("frame");
            continue;
          }
          const error = message.error;
          const success = "result" in message && !("error" in message);
          const failure = !("result" in message) && error !== null && typeof error === "object"
            && "code" in error && Number.isSafeInteger(error.code)
            && "message" in error && typeof error.message === "string";
          handlers.response(message.jsonrpc === "2.0" && (success || failure) ? message : {
            jsonrpc: "2.0", id: message.id,
            error: { code: -32603, message: "Malformed host response" },
          });
          continue;
        }
        if (!message || typeof message.method !== "string") {
          if (handlers.malformed) handlers.malformed("frame");
          else await flushFrame({ jsonrpc: "2.0", id: null, error: { code: -32600, message: "Invalid Request" } });
          continue;
        }
        const id = message.id;
        if (id !== undefined && typeof id !== "string" && !Number.isSafeInteger(id)) {
          if (handlers.malformed) handlers.malformed("frame");
          else await flushFrame({ jsonrpc: "2.0", id: null, error: { code: -32600, message: "Invalid request id" } });
          continue;
        }
        if (await handlers.request(message as BusRequest)) break;
      }
    } finally {
      this.close();
    }
  }
}
