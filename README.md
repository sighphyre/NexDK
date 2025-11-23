This is an exploration on the architecture of Unleash SDKs. It's not intended to be production ready or feature complete, only a way to test ideas around how to effectively design our SDKs in a way that covers the current and future use cases (that we're aware of) without introducing a ton of technical debt

You can run the examples by using

``` shell
npx ts-node examples/{example-name}.ts
```

```mermaid
  graph TD;
      A-->B;
      A-->C;
      B-->D;
      C-->D;
```
# Architectural Design

This set of components serves to layout the design for the data fetching components in an SDK. These are designed to be as composable as possible.

## Why

This solves a ton of problems that are present in our existing SDKs

-

## Drivers

Drivers are responsible for driving forward a fetching strategy. All drivers must implement the `HydrationDriver` interface. In practice there are only base drivers - a `PollingDriver` and a `StreamingDriver`. These kinda do what they say on the tin, the `PollingDriver` nudges forward a polling plan while `StreamingDriver`. Drivers are not intended to be implemented by the end user but they may be composed from other drivers. We do this in a few places in the examples provided to solve some problems.

A driver implements the following methods:

- **start**: Kicks the driver off, allowing it to start pushing forward the data hydration strategy. For polling this starts the poll loop, while for streaming this connects the event source to the relevant data sources
- **stop**: Terminates a driver, after a driver is terminated, it cannot be restarted
- **pause**: Suspends a driver, allowing it to resume progress at a later point. For streaming this may disconnect all streaming sources and terminate the streaming connection. Polling simply goes into a dormant state

The `PollingDriver` and `StreamingDriver` consume different components to achieve their jobs

## Polling Driver Components

### Hydration Engine

The `PollingDrivers` sole purpose in life is to construct a `HydrationEngine` and call that in a tight loop - effectively every 100ms or so. This gives us scheduling that is robust to serverless sleep states. The `HydrationEngine` uses a `RefreshPolicy` to determine when to call a `DataSource`. The `HydrationEngine` is an internal class and cannot be overridden by an end user.

### DataSources

A `DataSource` is anything that's capable of returning a data-structure matching what's returned from Unleash's `api/client/features` endpoint. The most obvious `DataSources` are a HTTP handling component that calls `api/client/features` and a file reading component that loads features from disk. Bootstrapping is also treated by this repository as a `DataSource`. `DataSources` are intended to be created by end users and are arbitrarily composable. It's worth reading the examples in this repository to see some of the ways in which these are used. An example that we use to achieve Unleash's standard bootstrapping flow is by composing bootstrapping, file reading and API reading `DataSources` to achieve a initial hydration.

`DataSources` implement a single method: `pull`. Pull is an asynchronous method that yields a set of Client Features and forwards them onto a `DataSink`. This method also returns the fetching result, a simple string representing what the result of that fetch request was. One of the following strings: "success" | "source-failure" | "config-failure" | "rate-limited" | "not-modified".

### DataSinks

`DataSinks` are anything that's capable of receiving a data-structure matching what's returned from Unleash's `api/client/features` endpoint. The most obvious `DataSinks` are the component that writes feature backups to file and a component that closes over in memory state for isEnabled evaluation. `DataSinks` are likewise extremely composable, many of the examples in this repo compose a parent `DataSink` from the backup file and an `Engine` (an entity mimicking Yggdrasil).

`DataSinks` implement a single method: `push`. Push is an asynchronous method that accepts a set of ClientFeatures for whatever purposes the sink needs. A file persistence sink will write that file to disk, whereas a logging sink may choose to format the features and print them to console, an OnChange sink may simply monitor flags for changes and signal some other component.

### RefreshPolicy


