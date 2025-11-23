// For this project, we don't actually care if these are correct, only that they loosely match the data shape from Unleash

export interface Feature {
    name: string;
    enabled: boolean
}

export interface Segment {
    id: number;
    constraints: any
}

export type ApiClientFeatures = {
    features: Feature[];
    segments: Segment[];
    version: number;
}


