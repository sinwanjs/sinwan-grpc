/**
 * SinwanJS gRPC — Load Balancing Policies
 *
 * Client-side load balancing for grpc-js: the policy goes in the channel's
 * service config (`grpc.service_config` → `loadBalancingConfig`), and several
 * addresses are one `ipv4:`/`ipv6:` target.
 */

/** Policies grpc-js implements. */
export type GRPCLoadBalancingPolicy = "pick_first" | "round_robin";

export interface GRPCLoadBalancingConfig {
  /** Load balancing policy. Default (grpc-js): "pick_first". */
  policy?: GRPCLoadBalancingPolicy;
}

/**
 * Convert a GRPCLoadBalancingConfig into grpc-js channel options: a
 * `grpc.service_config` whose `loadBalancingConfig` selects the policy.
 * Pass the result as the client's `options`.
 */
export function resolveLoadBalancingOptions(
  config?: GRPCLoadBalancingConfig,
): Record<string, string> {
  if (!config || !config.policy) return {};
  return {
    "grpc.service_config": JSON.stringify({
      loadBalancingConfig: [{ [config.policy]: {} }],
    }),
  };
}

const IPV4_ADDRESS = /^\d{1,3}(\.\d{1,3}){3}:\d+$/;
const IPV6_ADDRESS = /^\[[0-9a-fA-F:.]+\]:\d+$/;

/**
 * Build one client target for several server addresses:
 * `["10.0.0.1:50051", "10.0.0.2:50051"]` → `"ipv4:10.0.0.1:50051,10.0.0.2:50051"`
 * (`ipv6:` for `[::1]:50051` forms). A single address is returned as is.
 *
 * Throws for several host names: a DNS target names one host. Point one
 * DNS name at several records instead (and use `round_robin`).
 */
export function formatLoadBalancingTarget(addresses: string[]): string {
  const [first] = addresses;
  if (first === undefined) {
    throw new Error(
      "[sinwan-grpc] formatLoadBalancingTarget needs at least one address.",
    );
  }
  if (addresses.length === 1) return first;
  if (addresses.every((address) => IPV4_ADDRESS.test(address))) {
    return `ipv4:${addresses.join(",")}`;
  }
  if (addresses.every((address) => IPV6_ADDRESS.test(address))) {
    return `ipv6:${addresses.join(",")}`;
  }
  throw new Error(
    "[sinwan-grpc] Several addresses must all be IPv4 (a.b.c.d:port) or all IPv6 ([::1]:port). A DNS target names one host: use one DNS name with several records.",
  );
}
