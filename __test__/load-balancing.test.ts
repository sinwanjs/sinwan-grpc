import { describe, expect, test, beforeEach, afterEach } from "bun:test";
import {
  GRPCRouter,
  grpcUnary,
  grpcServerStream,
  grpcClientStream,
  grpcBidi,
  type GRPCServiceConfig,
  type GRPCMethodConfig,
} from "../src/server";
import { GRPCClient } from "../src/client";
import {
  resolveLoadBalancingOptions,
  formatLoadBalancingTarget,
} from "../src/load-balancing";
import { createTestRuntime } from "./helpers";
import type { Runtime } from "sinwan-engine";

const PROTO_PATH = new URL("./test.proto", import.meta.url).pathname;

function makeServiceConfig(): GRPCServiceConfig {
  const methods: Record<string, GRPCMethodConfig> = {
    SayHello: grpcUnary((_ctx, req: { name: string }) => ({
      message: `Hello, ${req.name}!`,
    })) as GRPCMethodConfig,
    StreamGreetings: grpcServerStream(function* () { yield { message: "hi" }; }) as GRPCMethodConfig,
    CollectGreetings: grpcClientStream(() => ({ count: 0 })) as GRPCMethodConfig,
    Chat: grpcBidi(function* () { yield { message: "ok" }; }) as GRPCMethodConfig,
  };
  return {
    proto: PROTO_PATH,
    package: "test.v1",
    service: "TestService",
    methods,
  };
}

// ─── Unit tests ────────────────────────────────────────────

describe("resolveLoadBalancingOptions", () => {
  test("returns empty for undefined config", () => {
    expect(resolveLoadBalancingOptions(undefined)).toEqual({});
  });

  test("returns empty for config without policy", () => {
    expect(resolveLoadBalancingOptions({})).toEqual({});
  });

  for (const policy of ["pick_first", "round_robin"] as const) {
    test(`${policy} goes in the service config`, () => {
      const opts = resolveLoadBalancingOptions({ policy });
      expect(JSON.parse(opts["grpc.service_config"] ?? "{}")).toEqual({
        loadBalancingConfig: [{ [policy]: {} }],
      });
    });
  }
});

describe("formatLoadBalancingTarget", () => {
  test("returns a single address as-is", () => {
    expect(formatLoadBalancingTarget(["localhost:50051"])).toBe("localhost:50051");
  });

  test("formats several IPv4 addresses as an ipv4: target", () => {
    expect(formatLoadBalancingTarget(["10.0.0.1:50051", "10.0.0.2:50052"])).toBe(
      "ipv4:10.0.0.1:50051,10.0.0.2:50052",
    );
  });

  test("formats several IPv6 addresses as an ipv6: target", () => {
    expect(formatLoadBalancingTarget(["[::1]:50051", "[::1]:50052"])).toBe("ipv6:[::1]:50051,[::1]:50052");
  });

  test("refuses several host names and an empty list", () => {
    expect(() => formatLoadBalancingTarget(["localhost:50051", "localhost:50052"])).toThrow("DNS");
    expect(() => formatLoadBalancingTarget([])).toThrow("at least one");
  });
});

// ─── Integration tests ─────────────────────────────────────

describe("load balancing integration", () => {
  let runtime: Runtime;
  let router: GRPCRouter;
  let handle: { port: number; stop: () => Promise<void> } | undefined;

  beforeEach(() => {
    runtime = createTestRuntime();
    router = new GRPCRouter();
  });

  afterEach(async () => {
    if (handle) await handle.stop();
    await router.stop();
  });

  test("client with pick_first policy works", async () => {
    router.grpc("test", makeServiceConfig());
    handle = await router.listen(runtime, { port: 0 });

    const client = new GRPCClient({
      proto: PROTO_PATH,
      package: "test.v1",
      service: "TestService",
      address: `localhost:${handle.port}`,
      options: resolveLoadBalancingOptions({ policy: "pick_first" }),
    });

    const response = await client.unary<{ name: string }, { message: string }>(
      "SayHello",
      { name: "LB" },
    );

    expect(response.message).toBe("Hello, LB!");
    client.close();
  });
});
