import type {IClientPublishOptions} from "mqtt";

export interface MqttPublishOptions {
    clientOptions: IClientPublishOptions;
    baseTopic: string;
    skipLog: boolean;
    skipReceive: boolean;
    meta: {isEntityState?: boolean};
}

export type RetainedMessages = {[s: string]: {topic: string; payload: string; options: MqttPublishOptions}};

export interface Transport {
    readonly retainedMessages: RetainedMessages;
    readonly info: {
        version: number | undefined;
        server: string;
    };
    readonly stats: {
        connected: boolean;
        queued: number;
    };

    connect(): Promise<void>;
    disconnect(): Promise<void>;
    publish(topic: string, payload: string, options?: Partial<MqttPublishOptions>): Promise<void>;
    subscribe(topic: string): Promise<void>;
    unsubscribe(topic: string): Promise<void>;
    receive(topic: string, message: Buffer | string): void;
    isConnected(): boolean;
}
