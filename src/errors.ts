export const errorCodes = [
  'INVALID_CONFIG',
  'INVALID_ROW',
  'INVALID_TIME',
  'INVALID_EXPRESSION',
  'UNKNOWN_FEATURE',
  'UNKNOWN_SOURCE',
  'CONFLICT',
  'INVALID_CHECKPOINT',
  'INVALID_REQUEST',
  'INTEGRATION_ERROR',
] as const;

export type ErrorCode = (typeof errorCodes)[number];

export class ChrononError extends Error {
  readonly code: ErrorCode;

  constructor(code: ErrorCode, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'ChrononError';
    this.code = code;
  }
}

export function check(condition: unknown, code: ErrorCode, message: string): asserts condition {
  if (!condition) throw new ChrononError(code, message);
}

export function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
