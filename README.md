This is an exploration on the architecture of Unleash SDKs. It's not intended to be production ready or feature complete, only a way to test ideas around how to effectively design our SDKs in a way that covers the current and future use cases (that we're aware of) without introducing a ton of technical debt

You can run the examples by using

``` shell
npx ts-node examples/{example-name}.ts
```

# Architectural Design

This set of components serves to layout the design for the data fetching components in an SDK. These are designed to be as composable as possible.

## Components
