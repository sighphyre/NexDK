import { FeatureDelta, DeltaEventStream } from "./streaming-driver";
import { EventSource } from "./event-source";

export interface SseDeltaEventStreamingOptions {
    url: string;
    appName: string;
    instanceId: string;
    headers: Record<string, string>;
    connectionId?: string;
}

export class SseDeltaEventStream implements DeltaEventStream {
    private eventSource: EventSource;

    constructor({ url, appName, instanceId, headers, connectionId }: SseDeltaEventStreamingOptions) {

        const esInit = {
            headers: {
                "Authorization": headers["Authorization"],
            },
            readTimeoutMillis: 60_000,
            initialRetryDelayMillis: 2_000,
            maxBackoffMillis: 30_000,
            retryResetIntervalMillis: 60_000,
            jitterRatio: 0.5,
            errorFilter: () => true,
        };

        this.eventSource = new EventSource(url, esInit);
    }

    subscribe(
        onDelta: (delta: FeatureDelta) => void,
        onError: (err: unknown) => void,
        onEnd: () => void,
    ): () => void {
        const es = this.eventSource;

        const handleFlagsFromStream = async (event: { data: string }) => {
            try {
                const raw = JSON.parse(event.data) as FeatureDelta;
                onDelta(raw);
            } catch (err) {
                onError(err);
            }
        };

        const handleError = (error: unknown) => {
            onError(error);
        };

        const handleEnd = (error: unknown) => {
            onError(error);
            onEnd();
        };

        es.addEventListener("unleash-connected", handleFlagsFromStream as any);
        es.addEventListener("unleash-updated", handleFlagsFromStream as any);
        es.addEventListener("error", handleError as any);
        es.addEventListener("end", handleEnd as any);

        // Return unsubscribe
        return () => {
            es.removeEventListener("unleash-connected", handleFlagsFromStream as any);
            es.removeEventListener("unleash-updated", handleFlagsFromStream as any);
            es.removeEventListener("error", handleError as any);
            es.removeEventListener("end", handleEnd as any);
        };
    }
}