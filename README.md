This is an exploration on the architecture of Unleash SDKs. It's not intended to be production ready or feature complete, only a way to test ideas around how to effectively design our SDKs in a way that covers the current and future use cases (that we're aware of) without introducing a ton of technical debt

You can run the examples by using

``` shell
npx ts-node examples/{example-name}.ts
```

# Architectural Design

This set of components serves to layout the design for the data fetching components in an SDK. These are designed to be as composable as possible.

## Components

### DataSource → ApiDataSource

- **Interface** (`src/types/base-types.ts`): exposes a `pull(accept)` contract that retrieves the latest `ApiClientFeatures` snapshot and passes it to the provided callback.
- **Primary implementation** (`src/data/api.ts`): `ApiDataSource` talks to the Unleash `/client/features` endpoint, maintains an `ETag`, and signals cache hints such as `fetch-mode` via an optional `FetchModeController`.
- **Common collaborators**: pairs well with `LeftPrioritySource` for race-winning hydration and with `FileBackup` to provide an offline bootstrap source.

### DataSink → Engine

- **Interface** (`src/types/base-types.ts`): a push target that accepts full snapshots via `accept(snapshot)`.
- **Primary implementation** (`src/engine/engine.ts`): `Engine` normalizes the snapshot into lookup maps (`FeatureSet`) so downstream SDK calls such as `isEnabled` and `getVariant` can stay synchronous.
- **Other sinks**: `FanOutDataSink` composes multiple sinks, while `FileBackup` doubles as a sink to persist snapshots to disk for later recovery.

### HydrationDriver → StreamingDriver / PollingDriver

- **Interface** (`src/types/base-types.ts`): lifecycle contract (`start`, `pause`, `stop`) for long-running processes that keep the sink hydrated.
- **StreamingDriver** (`src/streaming/streaming-driver.ts`): bootstraps from a `DataSource`, subscribes to a `DeltaEventStream`, then applies incremental updates through a `DeltaReducingSink` to keep the sink current.
- **PollingDriver** (`src/polling/poll-driver.ts`): hydrates once from a startup source and then repeatedly calls a `PollingEngine` that coordinates a `DataSource`, `DataSink`, and `RefreshPolicy` on a timer.
- **Mode coordination**: `ModeCoordinatorDriver` (`src/streaming/coordinator.ts`) listens to `FetchModeController` hints so an SDK can switch between the two drivers without recreating them.

### RefreshPolicy → PollingRefreshPolicy

- **Interface** (`src/polling/refresh-policy.ts`): decides when the polling engine should fetch next (`updateNeeded`) and reacts to outcomes (`onResult`).
- **Primary implementation**: `PollingRefreshPolicy` represents a straightforward fixed interval cadence, while wrappers such as `BackoffRefreshPolicy` and `JitterRefreshPolicy` add resiliency and thundering-herd avoidance.

### DeltaEventStream → SseDeltaEventStream

- **Interface** (`src/streaming/streaming-driver.ts`): abstracts the ability to `subscribe` to deltas with callbacks for new data, errors, and completion.
- **Primary implementation** (`src/streaming/sse-delta-stream.ts`): `SseDeltaEventStream` wraps the shared EventSource polyfill, parses SSE payloads into `FeatureDelta` objects, and forwards server `fetch-mode` events when available.

## StreamingDriver Component

The streaming driver performs an initial hydration via a `DataSource`, then listens to delta events and reduces them to snapshots that are pushed into sinks such as the in-memory `Engine`.

```mermaid
flowchart LR
    InitialSource[DataSource (ApiDataSource / FileBackup)] -->|pull()| Driver[(StreamingDriver)]
    Driver -->|accept()| Sink[DataSink (Engine / FanOut)]
    Stream[DeltaEventStream (SSE)] -->|delta events| Driver
    Driver --> Reducer[DeltaReducingSink]
    Reducer -->|updated snapshot| Sink
```

Key responsibilities:

- Guard the driver lifecycle so only one subscription exists at a time and ensure `stop` tears it down cleanly.
- Apply deltas sequentially via `DeltaReducingSink.apply`, falling back to a full hydration event when necessary.
- Surface stream errors while keeping the sink consistent by ignoring deltas when the driver is paused.

## PollingDriver Component

The polling driver maintains freshness by executing controlled pulls against one or more `DataSource` instances under the supervision of a `RefreshPolicy`.

```mermaid
flowchart LR
    Startup[Startup DataSource (FileBackup / ApiDataSource)] -->|initial pull| Driver[(PollingDriver)]
    Driver -->|accept()| Sink[DataSink (Engine / FanOut)]
    Driver -->|interval tick| Engine[PollingEngine]
    Engine --> Source[DataSource]
    Engine -->|apply()| Sink
    Policy[RefreshPolicy (Polling / Backoff / Jitter)] -->|updateNeeded / onResult| Engine
```

Key responsibilities:

- Perform a guaranteed one-time hydration before timer-based polling begins so the sink always has usable data.
- Rely on `RefreshPolicy` to determine when work is necessary, respecting throttling, backoff, or jitter concerns.
- Serialize pulls via `PollingEngine.inflight` so slow sources cannot trigger overlapping requests, while still reporting the `RefreshOutcome` back to the policy wrapper.
