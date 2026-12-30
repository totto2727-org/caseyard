import { Effect, Predicate, Ref, Schema } from 'effect'
import type { Scope } from 'effect'

import { invokeDriver } from './driver.ts'
import type { DriverCommand, DriverHost, DriverInvocation } from './driver.ts'
import type { DriverError } from './errors/driver-error.ts'
import type { DriverInstallationError } from './errors/driver-installation-error.ts'
import type { DriverJsonError } from './errors/driver-json-error.ts'
import { DriverProtocolError } from './errors/driver-protocol-error.ts'
import type { ExecutionError } from './errors/execution-error.ts'
import { TerminalError } from './errors/terminal-error.ts'
import { TerminalStatusSchema, TermiosSchema } from './errors/terminal-types.ts'
import type { TerminalObservation, TerminalStatus, TermiosEntry } from './errors/terminal-types.ts'
import { ValidationError } from './errors/validation-error.ts'
import {
  ByteArraySchema,
  TerminalSocketPathSchema,
  decodeTerminalChannel,
  decodeTerminalDimension,
  decodeTerminalSignal,
  decodeTerminalTimeout,
  validateNonEmptyUint8Array,
  validateUint8Array,
} from './schema.ts'
import type { TerminalChannelSchema, TerminalSignalSchema } from './schema.ts'

export type { TerminalObservation, TerminalOutput, TerminalStatus } from './errors/terminal-types.ts'

const defaultRows = 40
const defaultColumns = 120
const defaultTimeoutSeconds = 50
const cleanupTimeout = '30 seconds'

export type TerminalChannel = Schema.Schema.Type<typeof TerminalChannelSchema>
export type TerminalSignal = Schema.Schema.Type<typeof TerminalSignalSchema>

export interface TerminalOptions {
  rows?: number
  columns?: number
  /** Finite pipe input plus EOF. Omit to attach stdin to the terminal. */
  input?: Uint8Array
  /** Seconds, positive and at most 60. Defaults to 50. */
  timeout?: number
}

export type TerminalOperationError =
  | DriverInstallationError
  | DriverJsonError
  | DriverProtocolError
  | ExecutionError
  | TerminalError
  | ValidationError

export interface TerminalSession {
  observe: () => Effect.Effect<TerminalObservation, TerminalOperationError>
  expect: (
    channel: TerminalChannel,
    bytes: Uint8Array,
    timeout?: number,
  ) => Effect.Effect<TerminalObservation, TerminalOperationError>
  send: (bytes: Uint8Array) => Effect.Effect<TerminalObservation, TerminalOperationError>
  resize: (rows: number, columns: number) => Effect.Effect<TerminalObservation, TerminalOperationError>
  signal: (name: TerminalSignal) => Effect.Effect<TerminalObservation, TerminalOperationError>
  wait: (timeout?: number) => Effect.Effect<TerminalObservation, TerminalOperationError>
}

const isStartedTerminal = Schema.is(Schema.Struct({ path: TerminalSocketPathSchema }))
const isRawTerminalOutput = Schema.is(
  Schema.Struct({
    stdout: ByteArraySchema,
    terminal: ByteArraySchema,
  }),
)
const isRawTerminalObservation = Schema.is(
  Schema.Struct({
    currentTermios: TermiosSchema,
    initialTermios: TermiosSchema,
    status: TerminalStatusSchema,
    stdout: ByteArraySchema,
    terminal: ByteArraySchema,
    termiosRestored: Schema.Boolean,
    unreadInput: ByteArraySchema,
  }),
)

const freezeTermiosItem = (item: TermiosEntry): TermiosEntry =>
  Predicate.isNumber(item) ? item : Object.freeze([...item])

const freezeTermios = (value: TerminalObservation['initialTermios']): TerminalObservation['initialTermios'] =>
  Object.freeze(value.map((item) => freezeTermiosItem(item)))

const validateTerminalStatus = (status: TerminalStatus): Effect.Effect<TerminalStatus, TerminalError> => {
  if (status.kind === 'running' && ('code' in status || 'signal' in status)) {
    return Effect.fail(new TerminalError({ message: 'Invalid terminal process status' }))
  }
  if (status.kind === 'exited' && 'signal' in status) {
    return Effect.fail(new TerminalError({ message: 'Invalid terminal process status' }))
  }
  if (status.kind === 'signaled' && 'code' in status) {
    return Effect.fail(new TerminalError({ message: 'Invalid terminal process status' }))
  }
  return Effect.succeed(status)
}

const decodeObservation = (value: unknown): Effect.Effect<TerminalObservation, DriverProtocolError | TerminalError> =>
  Effect.gen(function* () {
    if (!isRawTerminalObservation(value)) {
      return yield* new TerminalError({ message: 'Invalid terminal observation' })
    }
    const status = yield* validateTerminalStatus(value.status)
    return Object.freeze({
      currentTermios: freezeTermios(value.currentTermios),
      initialTermios: freezeTermios(value.initialTermios),
      status: Object.freeze(status),
      stdout: Uint8Array.from(value.stdout),
      terminal: Uint8Array.from(value.terminal),
      termiosRestored: value.termiosRestored,
      unreadInput: Uint8Array.from(value.unreadInput),
    })
  })

const decodeDriverErrorObservation = (failure: DriverError): Effect.Effect<TerminalError, DriverProtocolError> =>
  Effect.gen(function* () {
    if (Predicate.isNullish(failure.observation)) {
      return new TerminalError({ message: failure.message })
    }
    if (!Predicate.isObject(failure.observation)) {
      return yield* new DriverProtocolError({ message: 'Invalid driver response' })
    }
    if ('status' in failure.observation) {
      const captured = yield* decodeObservation(failure.observation).pipe(
        Effect.catchTag('TerminalError', () => Effect.succeed(undefined)),
      )
      return new TerminalError({
        message: failure.message,
        ...(Predicate.isNullish(captured) ? undefined : { observation: captured }),
      })
    }
    if (!isRawTerminalOutput(failure.observation)) {
      return yield* new DriverProtocolError({ message: 'Invalid driver byte array' })
    }
    return new TerminalError({
      message: failure.message,
      observation: {
        stdout: Uint8Array.from(failure.observation.stdout),
        terminal: Uint8Array.from(failure.observation.terminal),
      },
    })
  })

const invokeTerminalDriver = (
  host: DriverHost,
  mode: 'start' | 'request',
  invocation: DriverInvocation,
): Effect.Effect<unknown, TerminalOperationError> =>
  invokeDriver(host, mode, invocation).pipe(
    Effect.catchTag('DriverError', (failure) =>
      decodeDriverErrorObservation(failure).pipe(Effect.flatMap(Effect.fail)),
    ),
  )

const validateGeometry = (rows: number, columns: number): Effect.Effect<void, ValidationError> =>
  Effect.all([
    decodeTerminalDimension(rows, 'Terminal rows and columns must be integers in 1..65535'),
    decodeTerminalDimension(columns, 'Terminal rows and columns must be integers in 1..65535'),
  ]).pipe(Effect.asVoid)

const validateTimeout = (seconds: number): Effect.Effect<number, ValidationError> =>
  decodeTerminalTimeout(seconds, 'Terminal timeout must be in (0, 60] seconds')

const makeSession = (
  request: (operation: string, fields?: object) => Effect.Effect<TerminalObservation, TerminalOperationError>,
  pipeInput: boolean,
  defaultSeconds: number,
): TerminalSession => {
  const session: TerminalSession = {
    expect: (channel, data, seconds = defaultSeconds) =>
      Effect.gen(function* () {
        const validChannel = yield* decodeTerminalChannel(channel, 'Invalid terminal channel')
        const validBytes = yield* validateNonEmptyUint8Array(data, 'Expected nonempty bytes')
        const validTimeout = yield* validateTimeout(seconds)
        return yield* request('expect', { channel: validChannel, data: [...validBytes], timeout: validTimeout })
      }),
    observe: () => request('observe'),
    resize: (rows, columns) =>
      validateGeometry(rows, columns).pipe(Effect.andThen(request('resize', { columns, rows }))),
    send: (data) =>
      Effect.gen(function* () {
        const validBytes = yield* validateUint8Array(data, 'Terminal input must be bytes')
        if (pipeInput) {
          return yield* new ValidationError({ message: 'Cannot send terminal input when stdin is a pipe' })
        }
        return yield* request('send', { data: [...validBytes] })
      }),
    signal: (name) =>
      decodeTerminalSignal(name, 'Unsupported terminal signal').pipe(
        Effect.flatMap((validSignal) => request('signal', { name: validSignal })),
      ),
    wait: (seconds = defaultSeconds) =>
      validateTimeout(seconds).pipe(Effect.flatMap((validTimeout) => request('wait', { timeout: validTimeout }))),
  }
  return Object.freeze(session)
}

const closeTerminal = (host: DriverHost, path: string): Effect.Effect<void> =>
  invokeTerminalDriver(host, 'request', { cleanup: true, request: { operation: 'close', path } }).pipe(
    Effect.timeout(cleanupTimeout),
    Effect.ignore,
  )

export const openTerminalSession = (
  host: DriverHost,
  command: DriverCommand,
  options?: TerminalOptions,
): Effect.Effect<TerminalSession, TerminalOperationError, Scope.Scope> =>
  Effect.gen(function* () {
    const rows = options?.rows ?? defaultRows
    const columns = options?.columns ?? defaultColumns
    yield* validateGeometry(rows, columns)
    const timeout = yield* validateTimeout(options?.timeout ?? defaultTimeoutSeconds)
    const hasInput = Predicate.isNotNullish(options?.input)
    const validatedInput = hasInput
      ? yield* validateUint8Array(options.input, 'Terminal input must be bytes')
      : undefined
    const requestPayload = {
      argv: [...command.args],
      columns,
      ...(Predicate.isNullish(validatedInput) ? undefined : { input: [...validatedInput] }),
      rows,
      timeout,
    }
    const closedRef = yield* Ref.make(false)
    const path = yield* Effect.acquireRelease(
      Effect.gen(function* () {
        const started = yield* invokeTerminalDriver(host, 'start', { command, request: requestPayload })
        if (!isStartedTerminal(started)) {
          return yield* new TerminalError({ message: 'Invalid terminal session path' })
        }
        return started.path
      }),
      (socketPath) => Ref.set(closedRef, true).pipe(Effect.andThen(closeTerminal(host, socketPath))),
    )
    const sendRequest = (
      operation: string,
      fields?: object,
    ): Effect.Effect<TerminalObservation, TerminalOperationError> =>
      Effect.gen(function* () {
        if (yield* Ref.get(closedRef)) {
          return yield* new TerminalError({ message: 'Terminal session is closed' })
        }
        const response = yield* invokeTerminalDriver(host, 'request', { request: { operation, path, ...fields } })
        return yield* decodeObservation(response)
      })
    return makeSession(sendRequest, hasInput, timeout)
  })
