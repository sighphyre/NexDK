import { FeatureDelta, DeltaEventStream } from "./streaming-driver";
import { EventSource } from "./event-source";
import { FetchModeController } from "../mode-control/coordinator";

export interface SseDeltaEventStreamingOptions {
    url: string;
    appName: string;
    instanceId: string;
    headers: Record<string, string>;
    connectionId?: string;

}

export class SseDeltaEventStream implements DeltaEventStream {
    private eventSource: EventSource;

    constructor({ url, appName, instanceId, headers, connectionId }: SseDeltaEventStreamingOptions, private fetchModeController?: FetchModeController) {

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

        const handleModeChange = (event: { data: string }) => {
            this.fetchModeController?.setServerMode(event.data as "polling" | "streaming");
        }

        es.addEventListener("unleash-connected", handleFlagsFromStream);
        es.addEventListener("unleash-updated", handleFlagsFromStream);
        es.addEventListener("error", handleError);
        es.addEventListener("end", handleEnd);
        es.addEventListener("fetch-mode", handleModeChange);

        return () => {
            es.removeEventListener("unleash-connected", handleFlagsFromStream);
            es.removeEventListener("unleash-updated", handleFlagsFromStream);
            es.removeEventListener("error", handleError);
            es.removeEventListener("end", handleEnd);
            es.removeEventListener("fetch-mode", handleModeChange);
        };
    }
}