/**
 * Standard Schema integration. We accept any spec-compliant schema (Zod,
 * Valibot, ArkType, …) for validating job payloads, without a hard runtime
 * dependency — `@standard-schema/spec` is a types-only optional peer.
 */
import type { StandardSchemaV1 } from '@standard-schema/spec'
import { ValidationError } from './errors.ts'

export type { StandardSchemaV1 }

/** The output (parsed) type of a Standard Schema. */
export type InferInput<S extends StandardSchemaV1> = StandardSchemaV1.InferInput<S>
export type InferOutput<S extends StandardSchemaV1> = StandardSchemaV1.InferOutput<S>

/**
 * Validate `input` against `schema`, returning the parsed value or throwing a
 * {@link ValidationError}. Validation must be synchronous (job enqueue/process
 * paths are hot); an async schema is a programming error and throws.
 */
export function validate<S extends StandardSchemaV1>(schema: S, input: unknown): InferOutput<S> {
  const result = schema['~standard'].validate(input)
  if (result instanceof Promise) {
    throw new ValidationError(
      'Asynchronous schema validation is not supported; use a synchronous schema',
    )
  }
  if (result.issues) {
    throw new ValidationError(
      `Validation failed: ${result.issues.map((i) => i.message).join('; ')}`,
      result.issues.map((i) => ({
        message: i.message,
        path: i.path?.map((p) => (typeof p === 'object' ? p.key : p)),
      })),
    )
  }
  return result.value as InferOutput<S>
}
