import type EventBus from "./eventBus";
import type {MqttPublishOptions, RetainedMessages, Transport} from "./transport";
import HomeAssistantDirectTransport from "./transport/homeAssistantDirect";
import MqttTransport from "./transport/mqtt";
import * as settings from "./util/settings";

export type {MqttPublishOptions} from "./transport";

export default class Mqtt implements Transport {
    private transport: Transport;

    constructor(private readonly eventBus: EventBus) {
        this.transport = this.createTransport();
    }

    get client(): MqttTransport["client"] {
        return (this.transport as MqttTransport).client;
    }

    set client(client: MqttTransport["client"]) {
        if (this.transport instanceof MqttTransport) {
            this.transport.client = client;
        }
    }

    get retainedMessages(): RetainedMessages {
        return this.transport.retainedMessages;
    }

    get info(): Transport["info"] {
        return this.transport.info;
    }

    get stats(): Transport["stats"] {
        return this.transport.stats;
    }

    private createTransport(): Transport {
        const publishFromTransport = (topic: string, payload: string, options: Partial<MqttPublishOptions> = {}): Promise<void> =>
            this.publish(topic, payload, options);

        return settings.get().mqtt.server
            ? new MqttTransport(this.eventBus, publishFromTransport)
            : new HomeAssistantDirectTransport(this.eventBus, publishFromTransport);
    }

    private ensureTransportMatchesSettings(): void {
        const useMqtt = !!settings.get().mqtt.server;

        if ((useMqtt && this.transport instanceof MqttTransport) || (!useMqtt && this.transport instanceof HomeAssistantDirectTransport)) {
            return;
        }

        const retainedMessages = this.transport.retainedMessages;
        this.transport = this.createTransport();
        Object.assign(this.transport.retainedMessages, retainedMessages);
    }

    async connect(): Promise<void> {
        this.ensureTransportMatchesSettings();
        await this.transport.connect();
    }

    async disconnect(): Promise<void> {
        await this.transport.disconnect();
    }

    async publish(topic: string, payload: string, options: Partial<MqttPublishOptions> = {}): Promise<void> {
        await this.transport.publish(topic, payload, options);
    }

    async subscribe(topic: string): Promise<void> {
        await this.transport.subscribe(topic);
    }

    async unsubscribe(topic: string): Promise<void> {
        await this.transport.unsubscribe(topic);
    }

    receive(topic: string, message: Buffer | string): void {
        this.transport.receive(topic, message);
    }

    onMessage(topic: string, message: Buffer): void {
        this.receive(topic, message);
    }

    isConnected(): boolean {
        return this.transport.isConnected();
    }
}
