// src/streaming/event-source.d.ts
export interface EventSourceInit {
  headers?: Record<string, string>;
  readTimeoutMillis?: number;
  initialRetryDelayMillis?: number;
  initialRetryDelayMillis?: number;
  maxBackoffMillis?: number;
  retryResetIntervalMillis?: number;
  jitterRatio?: number;
  errorFilter?: (err: unknown) => boolean;
}

export class EventSource {
  constructor(url: string, init?: EventSourceInit);

  addEventListener(
    type: string,
    listener: (event: { data: string }) => void,
  ): void;

  removeEventListener(
    type: string,
    listener: (event: { data: string }) => void,
  ): void;

  close(): void;
}
