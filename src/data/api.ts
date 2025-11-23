import { FetchModeController } from "../streaming/coordinator";
import { DataSource, RefreshOutcome } from "../types/base-types";
import { ApiClientFeatures } from "../types/domain-types";


export class ApiDataSource implements DataSource {
    private etag?: string;

    constructor(
        readonly url: string,
        readonly apiKey: string,
        private fetchController?: FetchModeController
    ) { }

    async pull(push: (snapshot: ApiClientFeatures) => Promise<void>): Promise<RefreshOutcome> {
        const headers: Record<string, string> = {
            "Authorization": this.apiKey,
            "Accept": "application/json",
        };
        if (this.etag) {
            headers["If-None-Match"] = this.etag;
        }

        const response = await fetch(this.url, { headers });

        if (response.status === 200) {
            const data = await response.json();
            const newEtag = response.headers.get("ETag");
            const fetchModeHint = response.headers.get('fetch-mode') as 'streaming' |
                'polling' |
                null;

            if (this.fetchController && fetchModeHint) {
                this.fetchController.setServerMode(fetchModeHint);
            }

            if (newEtag) {
                this.etag = newEtag;
            }
            const snapshot: ApiClientFeatures = {
                features: data.features,
                segments: data.segments ?? [],
                version: data.version,
            };
            await push(snapshot);
            return "success";
        } else if (response.status === 304) {
            return "not-modified";
        } else if (response.status === 429) {
            return "rate-limited";
        } else if (response.status >= 400 && response.status < 500) {
            return "config-failure";
        } else {
            return "source-failure";
        }
    }
}
