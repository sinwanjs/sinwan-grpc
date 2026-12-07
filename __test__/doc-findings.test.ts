/**
 * Regressions for the issues found while writing the agent docs
 * (sinwan-agent/sinwan-grpc/grpc-doc-findings.md), one block per finding.
 * Real servers on 127.0.0.1:0 with __test__/test.proto.
 */
import { afterEach, describe, expect, test } from "bun:test";
import * as api from "@opentelemetry/api";
import * as grpc from "@grpc/grpc-js";
import { join } from "node:path";
import { Sinwan, type GrpcContext } from "sinwan-engine";
import {
  GRPCChannelPool,
  GRPCHealthChecker,
  GRPCRouter,
  addReflectionToServer,
  createGRPCClient,
  createGRPCError,
  createReflectionService,
  createTracingClientInterceptor,
  createTracingServerInterceptor,
  formatLoadBalancingTarget,
  getPropagationContext,
  grpcUnary,
  resolveCompressionOptions,
  resolveLoadBalancingOptions,
  sinwanGRPC,
  startGRPCWebProxy,
  type GRPCClient,
  type GRPCCompressionConfig,
  type GRPCListenOptions,
  type GRPCReconnectOptions,
  type GRPCServerHandle,
  type GRPCServiceConfig,
} from "../src/index";
import { createTestRuntime } from "./helpers";

const PROTO = join(import.meta.dir, "test.proto");
const target = { proto: PROTO, package: "test.v1", service: "TestService" };
type Hello = { name: string };
type Reply = { message: string };

const noop = {
  StreamGreetings: () => {},
  CollectGreetings: () => ({ count: 0 }),
  Chat: () => {},
};

const open: Array<{ stop(): Promise<void> } | GRPCClient> = [];
afterEach(async () => {
  for (const item of open.splice(0)) {
    if ("close" in item) item.close();
    else await item.stop();
  }
});

async function serve(
  methods: GRPCServiceConfig["methods"],
  options: GRPCListenOptions = {},
): Promise<{ handle: GRPCServerHandle; client: GRPCClient }> {
  const router = new GRPCRouter();
  router.grpc("test", { ...target, methods });
  const handle = await router.listen(createTestRuntime(), { address: "127.0.0.1:0", ...options });
  const client = createGRPCClient({ ...target, address: `127.0.0.1:${handle.port}` });
  open.push(router, client);
  return { handle, client };
}

const statusName = (error: unknown): string =>
  error instanceof Error && "code" in error && typeof error.code === "number" ? grpc.status[error.code] ?? "?" : "?";

describe("1. health works without a .proto file next to the bundle", () => {
  test("listen({ health: true }) serves grpc.health.v1.Health", async () => {
    const { handle } = await serve({ SayHello: () => ({ message: "x" }), ...noop }, { health: true });
    const Health = grpc.makeGenericClientConstructor(GRPCHealthChecker.loadServiceDefinition(), "Health");
    const health = new Health(`127.0.0.1:${handle.port}`, grpc.credentials.createInsecure());
    const check = (service: string) =>
      new Promise<unknown>((resolve) => health.makeUnaryRequest(
        "/grpc.health.v1.Health/Check",
        (value: { service: string }) => GRPCHealthChecker.loadServiceDefinition().Check!.requestSerialize(value),
        (bytes: Buffer) => GRPCHealthChecker.loadServiceDefinition().Check!.responseDeserialize(bytes),
        { service },
        (error, value) => resolve(error ? statusName(error) : value),
      ));
    expect(await check("")).toEqual({ status: "SERVING" });
    expect(await check("test.v1.TestService")).toEqual({ status: "SERVING" });
    expect(await check("nope")).toBe("NOT_FOUND");
    health.close();
  });
});

describe("2. production does not leak error messages", () => {
  const env = process.env.NODE_ENV;
  afterEach(() => {
    process.env.NODE_ENV = env;
  });

  test("plain errors are masked; gRPC errors and 4xx statusCode keep their meaning", async () => {
    const { client } = await serve({
      SayHello: (_ctx: GrpcContext, request: Hello) => {
        if (request.name === "secret") throw new Error("db password is hunter2");
        if (request.name === "grpc") throw createGRPCError(grpc.status.NOT_FOUND, "no such greeting");
        throw Object.assign(new Error("todo 7 not found"), { statusCode: 404 });
      },
      ...noop,
    });
    process.env.NODE_ENV = "production";
    const details = (name: string) =>
      client.unary("SayHello", { name }).then(
        () => "ok",
        (error: grpc.ServiceError) => `${grpc.status[error.code]} ${error.details}`,
      );
    expect(await details("secret")).toBe("INTERNAL Internal Server Error");
    expect(await details("grpc")).toBe("NOT_FOUND no such greeting");
    expect((await details("http")).startsWith("NOT_FOUND")).toBe(true);
  });
});

describe("3. the Sinwan augmentation matches the engine", () => {
  test("no beforeGRPC; grpc() returns void", async () => {
    const app = await Sinwan.create();
    app.register(sinwanGRPC);
    // @ts-expect-error beforeGRPC is not part of the API
    expect(app.beforeGRPC).toBeUndefined();
    const result: void = app.grpc("typed", { ...target, methods: { SayHello: () => ({ message: "x" }), ...noop } });
    expect(result).toBeUndefined();
  });
});

describe("4. deadline propagation sees the call's deadline", () => {
  test("getPropagationContext().deadline is the client deadline", async () => {
    const seen: Array<number | undefined> = [];
    const { client } = await serve(
      {
        SayHello: () => {
          seen.push(getPropagationContext()?.deadline);
          return { message: "x" };
        },
        ...noop,
      },
      { propagation: { deadline: true } },
    );
    const deadline = Date.now() + 5000;
    await client.unary("SayHello", { name: "x" }, { options: { deadline } });
    expect(seen[0]).toBeDefined();
    expect(Math.abs((seen[0] ?? 0) - deadline)).toBeLessThan(1000);
  });
});

describe("5. the channel pool speaks protobuf", () => {
  test("unaryCall with a service encodes and decodes messages", async () => {
    const { handle } = await serve({ SayHello: (_ctx: GrpcContext, request: Hello) => ({ message: `pool ${request.name}` }), ...noop });
    const pool = new GRPCChannelPool({ addresses: [`127.0.0.1:${handle.port}`], service: target });
    expect(await pool.unaryCall<Hello, Reply>("SayHello", { name: "a" })).toEqual({ message: "pool a" });
    pool.close();
  });

  test("unaryCall without a service rejects with an explanation", async () => {
    const pool = new GRPCChannelPool({ addresses: ["127.0.0.1:1"] });
    await expect(pool.unaryCall("SayHello", {})).rejects.toThrow("service");
    pool.close();
    await expect(pool.unaryCall("SayHello", {})).rejects.toThrow("closed");
  });
});

describe("6. load balancing", () => {
  test("ipv4/ipv6 targets; DNS names are refused", () => {
    expect(formatLoadBalancingTarget(["127.0.0.1:1", "127.0.0.1:2"])).toBe("ipv4:127.0.0.1:1,127.0.0.1:2");
    expect(formatLoadBalancingTarget(["[::1]:1", "[::1]:2"])).toBe("ipv6:[::1]:1,[::1]:2");
    expect(formatLoadBalancingTarget(["api.internal:50051"])).toBe("api.internal:50051");
    expect(() => formatLoadBalancingTarget(["a.internal:1", "b.internal:1"])).toThrow("DNS");
  });

  test("round_robin through the service config reaches every server", async () => {
    const ports: number[] = [];
    for (const name of ["a", "b"]) {
      const { handle } = await serve({ SayHello: () => ({ message: name }), ...noop });
      ports.push(handle.port);
    }
    const client = createGRPCClient({
      ...target,
      address: formatLoadBalancingTarget(ports.map((port) => `127.0.0.1:${port}`)),
      options: resolveLoadBalancingOptions({ policy: "round_robin" }),
    });
    open.push(client);
    await client.waitForReady(Date.now() + 2000);
    const names = new Set<string>();
    for (let i = 0; i < 6; i++) names.add((await client.unary<Hello, Reply>("SayHello", { name: "x" })).message);
    expect([...names].sort()).toEqual(["a", "b"]);
  });
});

describe("7. no options that grpc-js ignores", () => {
  test("compression and reconnect take only supported settings", () => {
    // @ts-expect-error minSize is not supported by grpc-js
    const compression: GRPCCompressionConfig = { algorithm: "gzip", minSize: 10 };
    // @ts-expect-error minBackoffMs is not supported by grpc-js
    const reconnect: GRPCReconnectOptions = { minBackoffMs: 1 };
    // @ts-expect-error reconnection cannot be disabled in grpc-js
    const disabled: GRPCReconnectOptions = { enabled: false };
    expect(resolveCompressionOptions(compression)).toEqual({ "grpc.default_compression_algorithm": 2 });
    expect([reconnect, disabled].length).toBe(2);
  });
});

describe("8. grpc-web proxy", () => {
  const encodeHello = (name: string) => new Uint8Array([0x0a, name.length, ...new TextEncoder().encode(name)]);
  const frame = (flag: number, payload: Uint8Array) => {
    const out = new Uint8Array(5 + payload.length);
    out[0] = flag;
    new DataView(out.buffer).setUint32(1, payload.length);
    out.set(payload, 5);
    return out;
  };
  const readFrames = (body: Uint8Array) => {
    const frames: Array<{ flag: number; payload: Uint8Array }> = [];
    for (let i = 0; i < body.length; ) {
      const length = new DataView(body.buffer, body.byteOffset).getUint32(i + 1);
      frames.push({ flag: body[i] ?? 0, payload: body.slice(i + 5, i + 5 + length) });
      i += 5 + length;
    }
    return frames;
  };

  test("CORS, single framing, trailers, errors, metadata, grpc-web-text", async () => {
    const auths: string[] = [];
    const { handle } = await serve({
      SayHello: (_ctx: GrpcContext, request: Hello, call: grpc.ServerUnaryCall<Hello, Reply>) => {
        auths.push(String(call.metadata.get("authorization")[0] ?? ""));
        if (request.name === "bad") throw createGRPCError(grpc.status.INVALID_ARGUMENT, "bad name");
        return { message: `Hello ${request.name}` };
      },
      ...noop,
    });
    const proxy = await startGRPCWebProxy({ target: `127.0.0.1:${handle.port}`, host: "127.0.0.1", port: 0, corsOrigin: "https://app.example" });
    open.push({ stop: proxy.close });
    const url = `http://127.0.0.1:${proxy.port}/test.v1.TestService/SayHello`;
    const headers = { "content-type": "application/grpc-web+proto", "x-grpc-web": "1", authorization: "Bearer t" };

    const ok = await fetch(url, { method: "POST", headers, body: frame(0, encodeHello("web")) });
    expect(ok.headers.get("access-control-allow-origin")).toBe("https://app.example");
    expect(ok.headers.get("access-control-expose-headers")).toContain("grpc-status");
    const frames = readFrames(new Uint8Array(await ok.arrayBuffer()));
    expect(frames.map((f) => f.flag)).toEqual([0, 0x80]);
    expect(new TextDecoder().decode(frames[0]!.payload).endsWith("Hello web")).toBe(true);
    expect(new TextDecoder().decode(frames[1]!.payload)).toContain("grpc-status:0");
    expect(auths).toEqual(["Bearer t"]);

    const bad = await fetch(url, { method: "POST", headers, body: frame(0, encodeHello("bad")) });
    const badText = new TextDecoder().decode(new Uint8Array(await bad.arrayBuffer()));
    expect(badText).toContain("grpc-status:3");
    expect(badText).toContain("grpc-message:bad%20name"); // percent-encoded, per the gRPC spec

    const text = await fetch(url, {
      method: "POST",
      headers: { ...headers, "content-type": "application/grpc-web-text" },
      body: Buffer.from(frame(0, encodeHello("b64"))).toString("base64"),
    });
    expect(text.headers.get("content-type")).toBe("application/grpc-web-text");
    const decoded = new Uint8Array(Buffer.from(await text.text(), "base64"));
    expect(new TextDecoder().decode(readFrames(decoded)[0]!.payload).endsWith("Hello b64")).toBe(true);

    const preflight = await fetch(url, { method: "OPTIONS", headers: { "access-control-request-headers": "authorization, x-custom" } });
    expect(preflight.headers.get("access-control-allow-headers")).toBe("authorization, x-custom");
  });
});

describe("9. tracing links server spans to the caller", () => {
  test("the server span's parent is the client span's trace; names have one slash", async () => {
    const started: Array<{ name: string; parentTrace?: string }> = [];
    let counter = 0;
    const tracer: api.Tracer = {
      startSpan(name, _options, context) {
        const parent = api.trace.getSpanContext(context ?? api.context.active());
        started.push({ name, parentTrace: parent?.traceId });
        return api.trace.wrapSpanContext({ traceId: parent?.traceId ?? "a".repeat(32), spanId: (++counter).toString(16).padStart(16, "0"), traceFlags: 1 });
      },
      startActiveSpan: () => {
        throw new Error("unused");
      },
    };
    api.trace.setGlobalTracerProvider({ getTracer: () => tracer });
    api.propagation.setGlobalPropagator({
      inject(context, carrier, setter) {
        const span = api.trace.getSpanContext(context);
        if (span) setter.set(carrier, "traceparent", `00-${span.traceId}-${span.spanId}-01`);
      },
      extract(context, carrier, getter) {
        const raw = getter.get(carrier, "traceparent");
        const value = Array.isArray(raw) ? raw[0] : raw;
        if (!value) return context;
        const [, traceId = "", spanId = ""] = value.split("-");
        return api.trace.setSpanContext(context, { traceId, spanId, traceFlags: 1, isRemote: true });
      },
      fields: () => ["traceparent"],
    });
    const router = new GRPCRouter();
    router.grpc("test", { ...target, methods: { SayHello: () => ({ message: "x" }), ...noop } });
    const handle = await router.listen(createTestRuntime(), { address: "127.0.0.1:0", interceptors: [createTracingServerInterceptor()] });
    const client = createGRPCClient({ ...target, address: `127.0.0.1:${handle.port}`, interceptors: [createTracingClientInterceptor()] });
    open.push(router, client);
    await client.unary("SayHello", { name: "x" });
    api.trace.disable();
    api.propagation.disable();
    expect(started.map((span) => span.name)).toEqual(["grpc.client/test.v1.TestService/SayHello", "grpc.server/test.v1.TestService/SayHello"]);
    expect(started[1]?.parentTrace).toBe("a".repeat(32));
  });
});

describe("10–11. bidi handlers", () => {
  const chat = async (client: GRPCClient) => {
    const call = client.bidi<Hello, Reply>("Chat");
    const events: string[] = [];
    const done = new Promise<void>((resolve) => {
      call.on("data", (reply: Reply) => events.push(reply.message));
      call.on("status", (status: grpc.StatusObject) => {
        events.push(`status ${status.code}`);
        resolve();
      });
    });
    call.write({ name: "a" });
    await Bun.sleep(20);
    call.write({ name: "b" });
    call.end();
    await Promise.race([done, Bun.sleep(2000)]);
    return events;
  };

  test("10. an event-style handler is not ended before the client half-closes", async () => {
    const { client } = await serve({
      ...noop,
      SayHello: () => ({ message: "x" }),
      Chat: (_ctx: GrpcContext, call: grpc.ServerDuplexStream<Hello, Reply>) => {
        call.on("data", (request: Hello) => call.write({ message: `echo ${request.name}` }));
      },
    });
    expect(await chat(client)).toEqual(["echo a", "echo b", "status 0"]);
  });

  test("11. for await over the call completes the call", async () => {
    const { client } = await serve({
      ...noop,
      SayHello: () => ({ message: "x" }),
      Chat: async (_ctx: GrpcContext, call: grpc.ServerDuplexStream<Hello, Reply>) => {
        for await (const request of call) call.write({ message: `loop ${(request as Hello).name}` });
      },
    });
    expect(await chat(client)).toEqual(["loop a", "loop b", "status 0"]);
  });
});

describe("12. the client accepts lower-camel method names", () => {
  test("sayHello and SayHello", async () => {
    const { client } = await serve({ SayHello: (_ctx: GrpcContext, request: Hello) => ({ message: request.name }), ...noop });
    expect(await client.unary<Hello, Reply>("sayHello", { name: "lower" })).toEqual({ message: "lower" });
    expect(await client.unary<Hello, Reply>("SayHello", { name: "proto" })).toEqual({ message: "proto" });
  });
});

describe("13–14. handler typing", () => {
  test("inline handlers get a typed ctx; typed route helpers are accepted", async () => {
    const methods: GRPCServiceConfig["methods"] = {
      // ctx is contextually a GrpcContext (no annotation needed)
      SayHello: (ctx, request: Hello) => ({ message: `${ctx.grpc?.method} ${request.name}` }),
      StreamGreetings: grpcUnary<Hello, Reply>(() => ({ message: "typed" })),
    };
    expect(Object.keys(methods)).toEqual(["SayHello", "StreamGreetings"]);
    const { client } = await serve({ ...noop, SayHello: methods.SayHello! });
    expect(await client.unary<Hello, Reply>("SayHello", { name: "ctx" })).toEqual({ message: "SayHello ctx" });
  });
});

describe("15. reflection version", () => {
  test("only the requested protocol version is added", () => {
    const added: string[] = [];
    const server: Pick<grpc.Server, "addService"> = {
      addService: (service: grpc.ServiceDefinition) => {
        added.push(Object.values(service)[0]?.path.split("/")[1] ?? "");
      },
    };
    addReflectionToServer(server, createReflectionService(PROTO), { version: "v1" });
    expect(added).toEqual(["grpc.reflection.v1.ServerReflection"]);
  });
});

describe("16. propagation is per server", () => {
  test("a server without propagation does not see another server's setting", async () => {
    const seen: string[] = [];
    const router = new GRPCRouter();
    const record = (name: string) => () => {
      seen.push(`${name} ${getPropagationContext() ? "context" : "none"}`);
      return { message: name };
    };
    router.grpc("a", { ...target, methods: { SayHello: record("a"), ...noop } });
    router.grpc("b", { ...target, methods: { SayHello: record("b"), ...noop } });
    const runtime = createTestRuntime();
    const b = await router.listen(runtime, "b", { address: "127.0.0.1:0" });
    const a = await router.listen(runtime, "a", { address: "127.0.0.1:0", propagation: { metadata: true } });
    const clientA = createGRPCClient({ ...target, address: `127.0.0.1:${a.port}` });
    const clientB = createGRPCClient({ ...target, address: `127.0.0.1:${b.port}` });
    open.push(router, clientA, clientB);
    await clientB.unary("SayHello", { name: "x" });
    await clientA.unary("SayHello", { name: "x" });
    expect(seen).toEqual(["b none", "a context"]);
  });
});

describe("1. health ships no .proto file", () => {
  test("the health module loads its definition from code", async () => {
    const source = await Bun.file(join(import.meta.dir, "../src/health.ts")).text();
    expect(source).not.toContain(".proto\"");
    expect(await Bun.file(join(import.meta.dir, "../src/health.proto")).exists()).toBe(false);
  });
});
