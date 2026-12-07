/**
 * SinwanJS gRPC — Server Reflection
 *
 * Integrates @grpc/reflection to provide gRPC server reflection
 * (grpc.reflection.v1alpha.ServerReflection), enabling clients like
 * grpcurl to discover services and proto definitions at runtime.
 */

import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import { ReflectionService } from "@grpc/reflection";

export interface GRPCReflectionOptions {
  /** Serve only this reflection protocol version. Default: both. */
  version?: "v1" | "v1alpha";
}

/**
 * Create a ReflectionService from one or more proto file paths.
 * Loads the proto definitions and wraps them in a ReflectionService.
 */
export function createReflectionService(
  protoPaths: string | string[],
  loaderOptions?: protoLoader.Options,
): ReflectionService {
  const paths = Array.isArray(protoPaths) ? protoPaths : [protoPaths];
  const packageDefinition = protoLoader.loadSync(paths, {
    keepCase: false,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
    ...loaderOptions,
  });

  return new ReflectionService(packageDefinition);
}

/**
 * Add reflection service to a grpc server.
 */
export function addReflectionToServer(
  server: Pick<grpc.Server, "addService">,
  reflectionService: ReflectionService,
  options: GRPCReflectionOptions = {},
): void {
  const version = options.version;
  if (!version) {
    reflectionService.addToServer(server);
    return;
  }
  // Keep only the services of the requested protocol version.
  reflectionService.addToServer({
    addService: (service, implementation) => {
      const path = Object.values(service)[0]?.path ?? "";
      if (path.startsWith(`/grpc.reflection.${version}.`)) {
        server.addService(service, implementation);
      }
    },
  });
}
