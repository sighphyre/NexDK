import { ApiClientFeatures } from "./domain-types";

export interface DataSource {
    pull(accept: (snapshot: ApiClientFeatures) => Promise<void>): Promise<RefreshOutcome>;
}

export interface DataSink {
    accept(snapshot: ApiClientFeatures): Promise<void>;
}

export interface HydrationDriver {
    start(): Promise<void>;
    stop(): Promise<void>;
    pause(): Promise<void>;
}

export type DriverState = "never-started" | "running" | "paused" | "stopped";

export type SuccessResult = {
    outcome: "success";
    snapshot: ApiClientFeatures;
    etag: string;
};

export type NotModified = {
    outcome: "not-modified";
};

export type RateLimited = {
    outcome: "rate-limited";
};

export type ConfigFailureResult = {
    outcome: "config-failure";
    error: Error;
};

export type FailureResult = {
    outcome: "source-failure";
    error: Error;
};

export type RefreshResult = SuccessResult | FailureResult | ConfigFailureResult | RateLimited | NotModified;

export type RefreshOutcome = "success" | "source-failure" | "config-failure" | "rate-limited" | "not-modified";

