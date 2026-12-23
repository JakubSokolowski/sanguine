export type AssertionDetail = string | Record<string, unknown>;
export interface FetchResponseLike {
    readonly ok: boolean;
    readonly status: number;
    readonly body?: {
        cancel?: () => Promise<unknown>;
    } | null;
}
export type FetchLike = (input: string, init: {
    method: string;
    headers: Record<string, string>;
    body: string;
    signal?: AbortSignal;
}) => Promise<FetchResponseLike>;
export interface SdkOptions {
    channelPath?: string | null;
    bridgeUrl?: string | null;
    bridgeTimeoutMs?: number;
    urandomPath?: string | null;
    createChannel?: boolean;
    fetchImpl?: FetchLike;
}
export interface DrawFloatOptions {
    min?: number;
    max?: number;
    allowNan?: boolean;
    allowInfinity?: boolean;
    allowNegativeZero?: boolean;
}
export interface DrawStringOptions {
    minLength?: number;
    maxLength?: number;
    alphabet?: string;
    allowEdgeCases?: boolean;
}
export interface DrawAmountOptions {
    min?: number;
    max?: number;
    decimals?: number;
    allowStrings?: boolean;
    allowEdgeCases?: boolean;
}
export interface DrawArrayOptions {
    minLength?: number;
    maxLength?: number;
}
export interface SwarmFeaturesOptions {
    minActive?: number;
    defaultProbability?: number;
    allOnProbability?: number;
    probabilities?: Readonly<Record<string, number>>;
    telemetryId?: string;
}
export type WorkloadEngine = "legacy" | "swarm" | "libhegel";
export interface HegelTestCaseLike {
    draw<T>(generator: unknown): T;
    assume(condition: boolean): void;
}
export interface HegelGeneratorsLike {
    integers(options?: {
        minValue?: number;
        maxValue?: number;
    }): unknown;
    booleans(): unknown;
    sampledFrom<T>(elements: readonly T[]): unknown;
    text?(options?: {
        minSize?: number;
        maxSize?: number;
    }): unknown;
}
export interface HegelModuleLike {
    engineVersion?: () => string;
    Database: {
        disabled: unknown;
    };
    Phase: {
        Generate: unknown;
    };
    Verbosity: {
        Quiet: unknown;
    };
    test(fn: (tc: HegelTestCaseLike) => void, settings?: Record<string, unknown>): void;
    testAsync(fn: (tc: HegelTestCaseLike) => Promise<void>, settings?: Record<string, unknown>): Promise<void>;
    stateful: {
        run<S>(tc: HegelTestCaseLike, machine: Record<string, unknown>, state: S, options?: {
            stepCount?: number;
        }): void;
        runAsync<S>(tc: HegelTestCaseLike, machine: Record<string, unknown>, state: S, options?: {
            stepCount?: number;
        }): Promise<void>;
    };
}
export interface WorkloadRuleContext {
    readonly tc?: HegelTestCaseLike;
    assume(condition: boolean): void;
    drawBool(trueProbability?: number): boolean;
    drawInt(min: number, max: number): number;
    drawChoice<T>(items: readonly T[]): T;
    drawString(options?: DrawStringOptions): string;
    drawAmount(options?: DrawAmountOptions): number | string;
}
export interface WorkloadRule<S> {
    apply: (ctx: WorkloadRuleContext, state: S) => void | Promise<void>;
    when?: (state: S) => boolean;
    weight?: number;
    probability?: number;
}
export interface WorkloadInvariant<S> {
    check: (ctx: WorkloadRuleContext, state: S) => void | Promise<void>;
    alwaysCheck?: boolean;
    pauseFaults?: boolean;
}
export interface PrepareWorkloadOptions {
    engine?: WorkloadEngine;
    defaultEngine?: WorkloadEngine;
    hegel?: HegelModuleLike;
    generators?: HegelGeneratorsLike;
}
export interface PreparedWorkload {
    readonly engine: WorkloadEngine;
    readonly hegelVersion: string | null;
    readonly hegel?: HegelModuleLike;
    readonly generators?: HegelGeneratorsLike;
}
export interface RunWorkloadOptions<S> {
    engine?: WorkloadEngine;
    defaultEngine?: WorkloadEngine;
    prepared?: PreparedWorkload;
    hegel?: HegelModuleLike;
    generators?: HegelGeneratorsLike;
    initialState: () => S;
    rules: Readonly<Record<string, WorkloadRule<S> | ((ctx: WorkloadRuleContext, state: S) => void | Promise<void>)>>;
    invariants?: Readonly<Record<string, WorkloadInvariant<S> | ((ctx: WorkloadRuleContext, state: S) => void | Promise<void>)>>;
    legacy?: () => Promise<void> | void;
    stepCount?: number;
    maxEpisodes?: number;
    rethrowInvariantErrors?: boolean;
}
export interface SavescumSdk {
    isActive(): boolean;
    flush(): Promise<void>;
    close(): void;
    randomU32(): number;
    randomInt(maxExclusive: number): number;
    randomChoice<T>(items: readonly T[]): T;
    drawBool(trueProbability?: number): boolean;
    drawInt(min: number, max: number): number;
    drawFloat(options?: DrawFloatOptions): number;
    drawAmount(options?: DrawAmountOptions & {
        allowStrings?: false;
    }): number;
    drawAmount(options: DrawAmountOptions & {
        allowStrings: true;
    }): number | string;
    drawAmount(options?: DrawAmountOptions): number | string;
    drawString(options?: DrawStringOptions): string;
    drawChoice<T>(items: readonly T[]): T;
    drawWeighted<T>(entries: ReadonlyArray<readonly [weight: number, value: T]>): T;
    drawArray<T>(drawItem: () => T, options?: DrawArrayOptions): T[];
    swarmProfile(featureCount: number, minActive?: number): boolean[];
    swarmFeatures<T extends string>(features: readonly T[], options?: SwarmFeaturesOptions): Record<T, boolean>;
    reportSwarmFeatures(enabled: readonly string[], omitted: readonly string[], telemetryId?: string): void;
    workloadEngine(defaultEngine?: WorkloadEngine): WorkloadEngine;
    prepareWorkload(options?: PrepareWorkloadOptions): Promise<PreparedWorkload>;
    runWorkload<S>(options: RunWorkloadOptions<S>): Promise<void>;
    setupComplete(): void;
    always(id: string, ok: boolean, detail?: AssertionDetail): void;
    alwaysLte(id: string, left: number, right: number, detail?: AssertionDetail): void;
    alwaysGte(id: string, left: number, right: number, detail?: AssertionDetail): void;
    sometimes(id: string, ok: boolean): void;
    reachable(id: string): void;
    explore(id: string, key: string): void;
    maximize(id: string, value: number): void;
    minimize(id: string, value: number): void;
    cov(edge: string): void;
}
export declare function createSdk(options?: SdkOptions): SavescumSdk;
export declare function isActive(): boolean;
export declare function flush(): Promise<void>;
export declare function close(): void;
export declare function randomU32(): number;
export declare function randomInt(maxExclusive: number): number;
export declare function randomChoice<T>(items: readonly T[]): T;
export declare function drawBool(trueProbability?: number): boolean;
export declare function drawInt(min: number, max: number): number;
export declare function drawFloat(options?: DrawFloatOptions): number;
export declare function drawAmount(options?: DrawAmountOptions & {
    allowStrings?: false;
}): number;
export declare function drawAmount(options: DrawAmountOptions & {
    allowStrings: true;
}): number | string;
export declare function drawString(options?: DrawStringOptions): string;
export declare function drawChoice<T>(items: readonly T[]): T;
export declare function drawWeighted<T>(entries: ReadonlyArray<readonly [weight: number, value: T]>): T;
export declare function drawArray<T>(drawItem: () => T, options?: DrawArrayOptions): T[];
export declare function swarmProfile(featureCount: number, minActive?: number): boolean[];
export declare function swarmFeatures<T extends string>(features: readonly T[], options?: SwarmFeaturesOptions): Record<T, boolean>;
export declare function reportSwarmFeatures(enabled: readonly string[], omitted: readonly string[], telemetryId?: string): void;
export declare function workloadEngine(defaultEngine?: WorkloadEngine): WorkloadEngine;
export declare function prepareWorkload(options?: PrepareWorkloadOptions): Promise<PreparedWorkload>;
export declare function runWorkload<S>(options: RunWorkloadOptions<S>): Promise<void>;
export declare function setupComplete(): void;
export declare function always(id: string, ok: boolean, detail?: AssertionDetail): void;
export declare function alwaysLte(id: string, left: number, right: number, detail?: AssertionDetail): void;
export declare function alwaysGte(id: string, left: number, right: number, detail?: AssertionDetail): void;
export declare function sometimes(id: string, ok: boolean): void;
export declare function reachable(id: string): void;
export declare function explore(id: string, key: string): void;
export declare function maximize(id: string, value: number): void;
export declare function minimize(id: string, value: number): void;
export declare function cov(edge: string): void;
