export type RefreshOutcome = "success" | "source-failure" | "config-failure" | "rate-limited" | "not-modified";


export type RefreshResult = SuccessResult | FailureResult | ConfigFailureResult | RateLimited | NotModified;

type FailureResult = {
    outcome: "source-failure"
    error: Error;
}

type ConfigFailureResult = {
    outcome: "config-failure"
    error: Error;
}

type RateLimited = {
    outcome: "rate-limited"
}

type NotModified = {
    outcome: "not-modified"
}


type SuccessResult = {
    outcome: "success"
    snapshot: Snapshot;
    etag: string;
}

export interface HydrationDriver {
    start(): Promise<void>;
    stop(): Promise<void>;
}

export interface Feature {
    name: string;
    enabled: boolean
}

export interface Segment {
    id: number;
    constraints: any
}

export type Snapshot = {
    features: Feature[];
    segments: Segment[];
    version: number;
}

export interface DataSource {
    pull(push: (snapshot: Snapshot) => Promise<void>): Promise<RefreshOutcome>;
}

export interface DataSink {
    push(snapshot: Snapshot): Promise<void>;
}



/// http stuff, move me

export interface RefreshPolicy {
    nextUpdate(): Date;
    updateNeeded(now: Date): boolean;
    onResult(result: RefreshOutcome): void;
}