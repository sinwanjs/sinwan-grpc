/**
 * SinwanJS gRPC — grpc-web Proxy
 *
 * An HTTP/1.1 server (Bun.serve) that lets browsers call a gRPC server with
 * the grpc-web protocol:
 *  - `application/grpc-web` / `+proto` (binary) and `application/grpc-web-text`
 *    (base64) requests are forwarded over one shared HTTP/2 connection;
 *  - request headers are forwarded as gRPC metadata (authorization, custom
 *    keys), except transport headers;
 *  - the gRPC reply (already length-prefixed messages) is passed through and
 *    its trailers (or the headers of a trailers-only error reply) are
 *    appended as a grpc-web trailer frame;
 *  - every reply carries the CORS headers, and exposes `grpc-status` /
 *    `grpc-message` to browser code.
 */

import * as http2 from "node:http2";

export interface GRPCWebProxyOptions {
  /** Port for the HTTP/1.1 proxy server. Default: 8080 (0 = a free port). */
  port?: number;
  /** Host to bind. Default: "0.0.0.0". */
  host?: string;
  /** Target gRPC server address (e.g. "localhost:50051"). */
  target: string;
  /** CORS origin. Default: "*". */
  corsOrigin?: string;
  /** Enable verbose logging. Default: false. */
  verbose?: boolean;
}

export interface GRPCWebProxyHandle {
  port: number;
  close: () => Promise<void>;
}

const DEFAULT_ALLOW_HEADERS =
  "content-type, x-grpc-web, x-user-agent, grpc-timeout, authorization";
const EXPOSE_HEADERS = "grpc-status, grpc-message, grpc-status-details-bin";

/** Request headers that describe the HTTP/1.1 transport, not gRPC metadata. */
const NOT_METADATA = new Set([
  "host",
  "connection",
  "keep-alive",
  "content-length",
  "content-type",
  "transfer-encoding",
  "upgrade",
  "te",
  "accept",
  "accept-encoding",
  "accept-language",
  "origin",
  "referer",
  "user-agent",
  "x-user-agent",
  "x-grpc-web",
  "cache-control",
  "pragma",
]);

/**
 * Start a grpc-web proxy server in front of `options.target`.
 */
export function startGRPCWebProxy(
  options: GRPCWebProxyOptions,
): Promise<GRPCWebProxyHandle> {
  const target = options.target;
  const verbose = options.verbose ?? false;
  const corsOrigin = options.corsOrigin ?? "*";
  const corsHeaders: Record<string, string> = {
    "Access-Control-Allow-Origin": corsOrigin,
    "Access-Control-Expose-Headers": EXPOSE_HEADERS,
    ...(corsOrigin === "*" ? {} : { Vary: "Origin" }),
  };

  // One HTTP/2 connection for every request, re-opened when it goes away.
  let session: http2.ClientHttp2Session | undefined;
  const getSession = (): http2.ClientHttp2Session => {
    if (session && !session.closed && !session.destroyed) return session;
    const opened = http2.connect(`http://${target}`);
    opened.on("error", (error: Error) => {
      if (verbose) console.error(`[grpc-web-proxy] HTTP/2 error: ${error.message}`);
    });
    opened.on("close", () => {
      if (session === opened) session = undefined;
    });
    session = opened;
    return opened;
  };

  const server = Bun.serve({
    port: options.port ?? 8080,
    hostname: options.host ?? "0.0.0.0",
    fetch: async (req: Request): Promise<Response> => {
      if (req.method === "OPTIONS") {
        return new Response(null, {
          status: 204,
          headers: {
            ...corsHeaders,
            "Access-Control-Allow-Methods": "POST, OPTIONS",
            "Access-Control-Allow-Headers":
              req.headers.get("access-control-request-headers") ??
              DEFAULT_ALLOW_HEADERS,
            "Access-Control-Max-Age": "86400",
          },
        });
      }

      if (req.method !== "POST") {
        return new Response("Method Not Allowed", {
          status: 405,
          headers: { "content-type": "text/plain", ...corsHeaders },
        });
      }

      const contentType = req.headers.get("content-type") ?? "";
      if (!contentType.startsWith("application/grpc-web")) {
        return new Response("Unsupported Media Type", {
          status: 415,
          headers: { "content-type": "text/plain", ...corsHeaders },
        });
      }

      const isText = contentType.startsWith("application/grpc-web-text");
      const path = new URL(req.url).pathname;
      if (verbose) console.log(`[grpc-web-proxy] ${req.method} ${path}`);

      const raw = Buffer.from(await req.arrayBuffer());
      const body = isText ? Buffer.from(raw.toString("latin1"), "base64") : raw;
      const reply = await forwardToGRPC(getSession, path, body, req.headers, verbose);
      if (!reply) {
        return new Response("Bad Gateway", {
          status: 502,
          headers: { "content-type": "text/plain", ...corsHeaders },
        });
      }

      const grpcWebBody = Buffer.concat([reply.data, trailerFrame(reply.trailers)]);
      return new Response(isText ? grpcWebBody.toString("base64") : grpcWebBody, {
        status: 200,
        headers: {
          ...corsHeaders,
          "content-type": isText
            ? "application/grpc-web-text"
            : contentType.startsWith("application/grpc-web+proto")
              ? "application/grpc-web+proto"
              : "application/grpc-web",
        },
      });
    },
  });

  return Promise.resolve({
    port: server.port ?? options.port ?? 8080,
    close: async () => {
      await server.stop(true);
      session?.close();
    },
  });
}

/** A grpc-web trailer frame: flag 0x80, length, `key:value\r\n` lines. */
function trailerFrame(trailers: Record<string, string>): Buffer {
  const text = Object.entries(trailers)
    .map(([key, value]) => `${key}:${value}\r\n`)
    .join("");
  const payload = Buffer.from(text, "utf-8");
  const frame = Buffer.alloc(5 + payload.length);
  frame.writeUInt8(0x80, 0);
  frame.writeUInt32BE(payload.length, 1);
  payload.copy(frame, 5);
  return frame;
}

/** gRPC-relevant entries of HTTP/2 headers (no pseudo-headers, no content-type). */
function grpcTrailers(headers: http2.IncomingHttpHeaders): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [key, value] of Object.entries(headers)) {
    if (key.startsWith(":") || key === "content-type" || value === undefined) continue;
    out[key] = Array.isArray(value) ? value.join(",") : String(value);
  }
  return out;
}

/**
 * Forward one call. Resolves with the gRPC body (length-prefixed messages,
 * passed through) and its status trailers, or `undefined` when the target
 * cannot be reached.
 */
function forwardToGRPC(
  getSession: () => http2.ClientHttp2Session,
  path: string,
  body: Buffer,
  headers: Headers,
  verbose: boolean,
): Promise<{ data: Buffer; trailers: Record<string, string> } | undefined> {
  return new Promise((resolve) => {
    let settled = false;
    const finish = (
      value: { data: Buffer; trailers: Record<string, string> } | undefined,
    ) => {
      if (settled) return;
      settled = true;
      resolve(value);
    };

    const grpcHeaders: http2.OutgoingHttpHeaders = {
      ":method": "POST",
      ":path": path,
      ":scheme": "http",
      "content-type": "application/grpc",
      te: "trailers",
    };
    headers.forEach((value, key) => {
      const name = key.toLowerCase();
      if (NOT_METADATA.has(name) || name.startsWith("sec-") || name.startsWith("access-control-")) return;
      grpcHeaders[name] = value;
    });

    let stream: http2.ClientHttp2Stream;
    try {
      stream = getSession().request(grpcHeaders);
    } catch (error) {
      if (verbose) console.error(`[grpc-web-proxy] request failed: ${String(error)}`);
      finish(undefined);
      return;
    }

    const chunks: Buffer[] = [];
    let responseHeaders: http2.IncomingHttpHeaders = {};
    let trailers: http2.IncomingHttpHeaders | undefined;

    stream.on("response", (received: http2.IncomingHttpHeaders) => {
      responseHeaders = received;
    });
    stream.on("data", (chunk: Buffer) => chunks.push(chunk));
    stream.on("trailers", (received: http2.IncomingHttpHeaders) => {
      trailers = received;
    });
    stream.on("error", (error: Error) => {
      if (verbose) console.error(`[grpc-web-proxy] stream error: ${error.message}`);
      finish(undefined);
    });
    stream.on("end", () => {
      // A trailers-only reply (an error before any message) carries its
      // status in the response headers.
      const status = grpcTrailers(trailers ?? responseHeaders);
      if (status["grpc-status"] === undefined) status["grpc-status"] = "2";
      finish({ data: Buffer.concat(chunks), trailers: status });
    });

    stream.end(body);
  });
}
