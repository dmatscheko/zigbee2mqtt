import bind from "bind-decorator";
import type {Zigbee2MQTTAPI} from "../types/api";
import logger from "../util/logger";
import * as settings from "../util/settings";
import type {MqttPublishOptions, RetainedMessages, Transport} from "./index";

const NS = "z2m:homeassistant_direct";

export default class HomeAssistantDirectTransport implements Transport {
    private connected = false;
    private defaultPublishOptions: MqttPublishOptions;
    private publishFromTransport: Transport["publish"];
    public retainedMessages: RetainedMessages = {};

    get info(): Transport["info"] {
        return {
            version: undefined,
            server: "direct://homeassistant",
        };
    }

    get stats(): Transport["stats"] {
        return {
            connected: this.connected,
            queued: 0,
        };
    }

    constructor(
        private readonly eventBus: EventBus,
        publishFromTransport?: Transport["publish"],
    ) {
        this.publishFromTransport = publishFromTransport ?? this.publish.bind(this);
        this.defaultPublishOptions = {
            clientOptions: {},
            baseTopic: settings.get().mqtt.base_topic,
            skipLog: false,
            skipReceive: true,
            meta: {},
        };
    }

    async connect(): Promise<void> {
        logger.info("Using Home Assistant Direct topic bus");
        this.connected = true;
        await this.onConnect();
    }

    async disconnect(): Promise<void> {
        const stateData: Zigbee2MQTTAPI["bridge/state"] = {state: "offline"};

        if (this.connected) {
            await this.publishFromTransport("bridge/state", JSON.stringify(stateData), {clientOptions: {retain: true}});
        }

        logger.info("Disconnecting Home Assistant Direct topic bus");
        this.connected = false;
    }

    async subscribe(_topic: string): Promise<void> {}

    async unsubscribe(_topic: string): Promise<void> {}

    @bind private async onConnect(): Promise<void> {
        const stateData: Zigbee2MQTTAPI["bridge/state"] = {state: "online"};

        await this.publishFromTransport("bridge/state", JSON.stringify(stateData), {clientOptions: {retain: true, qos: 1}});
        await this.subscribe(`${settings.get().mqtt.base_topic}/#`);
    }

    public receive(topic: string, message: Buffer | string): void {
        const payload = Buffer.isBuffer(message) ? message.toString() : message;

        logger.debug(() => `Received Home Assistant Direct message on '${topic}' with data '${payload}'`, NS);
        this.eventBus.emitMQTTMessage({topic, message: payload});
    }

    isConnected(): boolean {
        return this.connected;
    }

    publish(topic: string, payload: string, options: Partial<MqttPublishOptions> = {}): Promise<void> {
        if (topic.includes("+") || topic.includes("#")) {
            logger.error(`Topic '${topic}' includes wildcard characters, skipping publish.`);
            return Promise.resolve();
        }

        const finalOptions = {...this.defaultPublishOptions, ...options};
        topic = `${finalOptions.baseTopic}/${topic}`;

        if (finalOptions.clientOptions.retain) {
            if (payload) {
                this.retainedMessages[topic] = {payload, options: finalOptions, topic: topic.substring(finalOptions.baseTopic.length + 1)};
            } else {
                delete this.retainedMessages[topic];
            }
        }

        this.eventBus.emitMQTTMessagePublished({topic, payload, options: finalOptions});

        if (!this.isConnected()) {
            if (!finalOptions.skipLog) {
                logger.error("Home Assistant Direct topic bus is not connected!");
                logger.error(`Cannot send message: topic: '${topic}', payload: '${payload}`);
            }
            return Promise.resolve();
        }

        if (!finalOptions.skipLog) {
            logger.info(() => `Home Assistant Direct publish: topic '${topic}', payload '${payload}'`, NS);
        }

        return Promise.resolve();
    }
}
