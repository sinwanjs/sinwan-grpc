/**
 * SinwanJS gRPC — Compression
 *
 * First-class compression configuration for both server and client.
 * Maps to grpc-js channel/server options (grpc.default_compression_algorithm).
 */

import * as grpc from "@grpc/grpc-js";

export type GRPCCompressionAlgorithm = "identity" | "deflate" | "gzip";

export interface GRPCCompressionConfig {
  /**
   * Compression algorithm. Default: "identity" (no compression). Every
   * message is compressed once an algorithm is set (grpc-js has no
   * minimum-size option).
   */
  algorithm?: GRPCCompressionAlgorithm;
}

const ALGORITHM_MAP: Record<GRPCCompressionAlgorithm, number> = {
  identity: grpc.compressionAlgorithms.identity,
  deflate: grpc.compressionAlgorithms.deflate,
  gzip: grpc.compressionAlgorithms.gzip,
};

/**
 * Convert a GRPCCompressionConfig into grpc-js server/channel options.
 */
export function resolveCompressionOptions(
  config?: GRPCCompressionConfig,
): Record<string, unknown> {
  if (!config || !config.algorithm || config.algorithm === "identity") {
    return {};
  }

  return {
    "grpc.default_compression_algorithm": ALGORITHM_MAP[config.algorithm],
  };
}

/**
 * Get the numeric CompressionAlgorithms value for a named algorithm.
 */
export function getCompressionAlgorithmValue(
  algorithm: GRPCCompressionAlgorithm,
): number {
  return ALGORITHM_MAP[algorithm];
}
