import { expect, test } from 'bun:test'
import type { StandardSchemaV1 } from '@standard-schema/spec'
import { ValidationError } from './errors.ts'
import { validate } from './standard-schema.ts'

/** A hand-rolled spec-compliant string schema — no real Zod dependency. */
function stringSchema(): StandardSchemaV1<string, string> {
  return {
    '~standard': {
      version: 1,
      vendor: 'test',
      validate(value) {
        return typeof value === 'string'
          ? { value }
          : { issues: [{ message: 'expected string', path: [] }] }
      },
    },
  }
}

/** An object schema reporting a path on failure. */
function nameObjectSchema(): StandardSchemaV1<{ name: string }, { name: string }> {
  return {
    '~standard': {
      version: 1,
      vendor: 'test',
      validate(value) {
        if (
          typeof value === 'object' &&
          value !== null &&
          typeof (value as any).name === 'string'
        ) {
          return { value: value as { name: string } }
        }
        return { issues: [{ message: 'name is required', path: ['name'] }] }
      },
    },
  }
}

function asyncSchema(): StandardSchemaV1<string, string> {
  return {
    '~standard': {
      version: 1,
      vendor: 'test',
      validate: async (value) => ({ value: value as string }),
    },
  }
}

test('returns the parsed value on success', () => {
  expect(validate(stringSchema(), 'hello')).toBe('hello')
})

test('throws ValidationError with issues on failure', () => {
  try {
    validate(stringSchema(), 42)
    throw new Error('should have thrown')
  } catch (e) {
    expect(e).toBeInstanceOf(ValidationError)
    expect((e as ValidationError).issues[0]?.message).toBe('expected string')
  }
})

test('surfaces issue paths', () => {
  try {
    validate(nameObjectSchema(), {})
  } catch (e) {
    expect((e as ValidationError).issues[0]?.path).toEqual(['name'])
  }
})

test('rejects asynchronous schemas', () => {
  expect(() => validate(asyncSchema(), 'x')).toThrow(ValidationError)
})
