import assert from "node:assert";
import type {IncomingMessage, Server} from "node:http";
import {createServer} from "node:http";
import type {Socket} from "node:net";
import bind from "bind-decorator";
import stringify from "json-stable-stringify-without-jsonify";
import WebSocket from "ws";

import type {Zigbee2MQTTDevice, Zigbee2MQTTGroup} from "../types/api";
import logger from "../util/logger";
import * as settings from "../util/settings";
import utils from "../util/utils";
import Extension from "./extension";

const API_VERSION = 1;
const NETWORK_ID = "main";
const EVENT_TYPES = [
    "device_added",
    "device_removed",
    "device_updated",
    "entity_added",
    "entity_removed",
    "state_changed",
    "availability_changed",
    "bridge_event",
    "log",
] as const;

type DirectEventType = (typeof EVENT_TYPES)[number];
type JsonRpcID = string | number | null;
type PendingRequest = {
    resolve: (value: KeyValue) => void;
    reject: (error: DirectAPIError) => void;
    timer: NodeJS.Timeout;
};

class DirectAPIError extends Error {
    constructor(
        message: string,
        public readonly code = -32000,
        public readonly data?: KeyValue,
    ) {
        super(message);
    }
}

export class HomeAssistantDirect extends Extension {
    private server: Server | undefined;
    private wss!: WebSocket.Server;
    private subscriptions = new Map<WebSocket, Set<string> | undefined>();
    private pendingRequests = new Map<string, PendingRequest>();
    private requestSequence = 0;

    constructor(
        zigbee: Zigbee,
        mqtt: Mqtt,
        state: State,
        publishEntityState: PublishEntityState,
        eventBus: EventBus,
        enableDisableExtension: (enable: boolean, name: string) => Promise<void>,
        restartCallback: () => Promise<void>,
        addExtension: (extension: Extension) => Promise<void>,
    ) {
        super(zigbee, mqtt, state, publishEntityState, eventBus, enableDisableExtension, restartCallback, addExtension);

        assert(settings.get().homeassistant_direct.enabled, `HomeAssistantDirect extension created with setting 'enabled: false'`);
    }

    override start(): Promise<void> {
        const {host, port, path} = settings.get().homeassistant_direct;

        this.server = createServer((_request, response) => {
            response.writeHead(404);
            response.end();
        });
        this.server.on("upgrade", this.onUpgrade);

        if (host) {
            this.server.listen(port, host);
        } else {
            this.server.listen(port);
        }
        this.wss = new WebSocket.Server({noServer: true, path});
        this.wss.on("connection", this.onWebSocketConnection);

        this.eventBus.onMQTTMessagePublished(this, this.onMQTTPublishMessage);
        this.eventBus.onPublishEntityState(this, this.onPublishEntityState);
        this.eventBus.onDeviceJoined(this, (data) => {
            this.emitEvent("device_added", {network_id: NETWORK_ID, friendly_name: data.device.name, ieee_address: data.device.ieeeAddr});
        });
        this.eventBus.onDeviceLeave(this, (data) => {
            this.emitEvent("device_removed", {network_id: NETWORK_ID, friendly_name: data.name, ieee_address: data.ieeeAddr});
        });
        this.eventBus.onDeviceAnnounce(this, (data) => {
            this.emitEvent("device_updated", {network_id: NETWORK_ID, friendly_name: data.device.name, ieee_address: data.device.ieeeAddr});
        });
        this.eventBus.onDeviceInterview(this, (data) => {
            this.emitEvent("device_updated", {
                network_id: NETWORK_ID,
                friendly_name: data.device.name,
                ieee_address: data.device.ieeeAddr,
                status: data.status,
            });
        });
        this.eventBus.onEntityRenamed(this, (data) => {
            this.emitEvent("device_updated", {network_id: NETWORK_ID, from: data.from, to: data.to});
        });
        this.eventBus.onEntityRemoved(this, (data) => {
            this.emitEvent("entity_removed", {network_id: NETWORK_ID, name: data.name});
        });
        this.eventBus.onExposesChanged(this, (data) => {
            this.emitEvent("entity_added", {network_id: NETWORK_ID, friendly_name: data.device.name, ieee_address: data.device.ieeeAddr});
        });

        logger.info(`Home Assistant Direct API listening on ${host ?? "0.0.0.0"}:${port}${path}`);
        return Promise.resolve();
    }

    override async stop(): Promise<void> {
        await super.stop();

        for (const client of this.wss?.clients ?? []) {
            client.close(1001, "Zigbee2MQTT stopping");
        }

        this.wss?.close();
        await new Promise((resolve) => (this.server ? this.server.close(resolve) : resolve(undefined)));

        for (const pending of this.pendingRequests.values()) {
            clearTimeout(pending.timer);
            pending.reject(new DirectAPIError("Home Assistant Direct API stopped"));
        }

        this.pendingRequests.clear();
    }

    @bind private onUpgrade(request: IncomingMessage, socket: Socket, head: Buffer): void {
        const directSettings = settings.get().homeassistant_direct;
        const requestUrl = new URL(request.url ?? "/", "http://localhost");

        if (requestUrl.pathname !== directSettings.path || !this.isAuthorized(request, requestUrl)) {
            socket.destroy();
            return;
        }

        this.wss.handleUpgrade(request, socket, head, (ws) => {
            this.wss.emit("connection", ws, request);
        });
    }

    private isAuthorized(request: IncomingMessage, requestUrl: URL): boolean {
        const token = settings.get().homeassistant_direct.auth_token;

        if (!token) {
            return true;
        }

        return requestUrl.searchParams.get("token") === token || request.headers.authorization === `Bearer ${token}`;
    }

    @bind private onWebSocketConnection(ws: WebSocket): void {
        ws.on("error", (error) => logger.error(`Home Assistant Direct WebSocket error: ${error.message}`));
        ws.on("close", () => this.subscriptions.delete(ws));
        ws.on("message", (data: Buffer, isBinary: boolean) => {
            if (!isBinary && data) {
                this.onMessage(ws, data.toString()).catch((error) => {
                    logger.error(`Home Assistant Direct request failed: ${(error as Error).message}`);
                });
            }
        });
    }

    private async onMessage(ws: WebSocket, data: string): Promise<void> {
        let request: KeyValue;

        try {
            request = JSON.parse(data);
        } catch {
            this.sendError(ws, null, -32700, "Parse error");
            return;
        }

        const id = this.getRequestID(request);

        if (typeof request.method !== "string") {
            this.sendError(ws, id, -32600, "Invalid Request");
            return;
        }

        try {
            const result = await this.handleMethod(ws, request.method, this.getParams(request));

            if (request.id !== undefined) {
                this.send(ws, {jsonrpc: "2.0", id, result});
            }
        } catch (error) {
            if (error instanceof DirectAPIError) {
                this.sendError(ws, id, error.code, error.message, error.data);
            } else {
                this.sendError(ws, id, -32000, (error as Error).message);
            }
        }
    }

    private getRequestID(request: KeyValue): JsonRpcID {
        return typeof request.id === "string" || typeof request.id === "number" || request.id === null ? request.id : null;
    }

    private getParams(request: KeyValue): KeyValue {
        return typeof request.params === "object" && request.params !== null && !Array.isArray(request.params) ? request.params : {};
    }

    private async handleMethod(ws: WebSocket, method: string, params: KeyValue): Promise<KeyValue> {
        switch (method) {
            case "hello":
                return await this.hello();
            case "list_networks":
                return this.listNetworks();
            case "list_devices":
                return {network_id: NETWORK_ID, devices: this.listDevices()};
            case "list_entities":
                return {network_id: NETWORK_ID, entities: this.listEntities()};
            case "subscribe_events":
                return this.subscribeEvents(ws, params);
            case "send_command":
                return this.sendCommand(params);
            case "permit_join":
                return await this.requestBridge("bridge/request/permit_join", "bridge/response/permit_join", this.pick(params, ["time", "device"]));
            case "remove_device":
                return await this.requestBridge(
                    "bridge/request/device/remove",
                    "bridge/response/device/remove",
                    this.pick(params, ["id", "block", "force"]),
                );
            case "rename_device":
                return await this.requestBridge(
                    "bridge/request/device/rename",
                    "bridge/response/device/rename",
                    this.pick(params, ["from", "to", "last", "homeassistant_rename"]),
                );
            case "configure_device":
                return await this.requestBridge("bridge/request/device/configure", "bridge/response/device/configure", this.pick(params, ["id"]));
            case "ota_check":
                return await this.requestBridge(
                    "bridge/request/device/ota_update/check",
                    "bridge/response/device/ota_update/check",
                    this.pick(params, ["id"]),
                );
            case "ota_update":
                return await this.requestBridge(
                    "bridge/request/device/ota_update/update",
                    "bridge/response/device/ota_update/update",
                    this.pick(params, ["id", "image"]),
                );
            case "backup":
                return await this.requestBridge("bridge/request/backup", "bridge/response/backup", {});
            case "health":
                return this.health();
            default:
                throw new DirectAPIError(`Method not found: ${method}`, -32601);
        }
    }

    private async hello(): Promise<KeyValue> {
        const version = await utils.getZigbee2MQTTVersion(false);

        return {
            api_version: API_VERSION,
            server: "Zigbee2MQTT",
            version: version.version,
            commit: version.commitHash,
            network_id: NETWORK_ID,
            transport: this.mqtt.info,
            methods: [
                "hello",
                "list_networks",
                "list_devices",
                "list_entities",
                "subscribe_events",
                "send_command",
                "permit_join",
                "remove_device",
                "rename_device",
                "configure_device",
                "ota_check",
                "ota_update",
                "backup",
                "health",
            ],
            events: EVENT_TYPES,
        };
    }

    private listNetworks(): KeyValue {
        const info = this.getRetained<KeyValue>("bridge/info");

        return {
            networks: [
                {
                    id: NETWORK_ID,
                    name: NETWORK_ID,
                    coordinator: info?.coordinator,
                    network: info?.network,
                    permit_join: info?.permit_join,
                    permit_join_end: info?.permit_join_end,
                },
            ],
        };
    }

    private listDevices(): Zigbee2MQTTDevice[] {
        return this.getRetained<Zigbee2MQTTDevice[]>("bridge/devices") ?? [];
    }

    private listGroups(): Zigbee2MQTTGroup[] {
        return this.getRetained<Zigbee2MQTTGroup[]>("bridge/groups") ?? [];
    }

    private listEntities(): KeyValue[] {
        const entities: KeyValue[] = [];

        for (const device of this.listDevices()) {
            const state = this.zigbee.resolveEntity(device.friendly_name);
            const statePayload = state ? this.state.get(state) : {};

            for (const expose of device.definition?.exposes ?? []) {
                entities.push(...this.flattenExpose(device, expose as KeyValue, statePayload));
            }
        }

        for (const group of this.listGroups()) {
            entities.push({
                network_id: NETWORK_ID,
                type: "group",
                id: `group:${group.id}`,
                device_friendly_name: group.friendly_name,
                name: group.friendly_name,
                members: group.members,
            });
        }

        return entities;
    }

    private flattenExpose(device: Zigbee2MQTTDevice, expose: KeyValue, statePayload: KeyValue, parent?: string): KeyValue[] {
        const entities: KeyValue[] = [];
        const property = typeof expose.property === "string" ? expose.property : undefined;
        const name = typeof expose.name === "string" ? expose.name : property;
        const idParts = [device.ieee_address, parent, property ?? name ?? expose.type].filter(Boolean);

        if (property) {
            entities.push({
                network_id: NETWORK_ID,
                id: idParts.join(":"),
                device_ieee_address: device.ieee_address,
                device_friendly_name: device.friendly_name,
                endpoint: expose.endpoint,
                type: expose.type,
                name,
                label: expose.label,
                property,
                access: expose.access,
                category: expose.category,
                device_class: expose.device_class,
                unit: expose.unit,
                values: expose.values,
                state: statePayload[property],
                command: typeof expose.access === "number" ? (expose.access & 2) === 2 : false,
            });
        }

        if (Array.isArray(expose.features)) {
            for (const feature of expose.features) {
                entities.push(...this.flattenExpose(device, feature as KeyValue, statePayload, property ?? name ?? parent));
            }
        }

        return entities;
    }

    private subscribeEvents(ws: WebSocket, params: KeyValue): KeyValue {
        const events = Array.isArray(params.events) ? params.events.filter((event): event is string => typeof event === "string") : undefined;

        this.subscriptions.set(ws, events ? new Set(events) : undefined);
        return {events: events ?? EVENT_TYPES};
    }

    private sendCommand(params: KeyValue): KeyValue {
        const device = this.assertStringParam(params, "device");
        const endpoint = typeof params.endpoint === "string" ? `/${params.endpoint}` : "";

        if (typeof params.command !== "object" || params.command === null || Array.isArray(params.command)) {
            throw new DirectAPIError("send_command requires object param 'command'", -32602);
        }

        const topic = `${settings.get().mqtt.base_topic}/${device}${endpoint}/set`;
        this.mqtt.receive(topic, stringify(params.command));

        return {accepted: true, topic: topic.substring(settings.get().mqtt.base_topic.length + 1)};
    }

    private health(): KeyValue {
        return {
            network_id: NETWORK_ID,
            transport: this.mqtt.stats,
            devices: this.listDevices().length,
            groups: this.listGroups().length,
        };
    }

    private async requestBridge(requestTopic: string, responseTopic: string, payload: KeyValue, timeout = 30000): Promise<KeyValue> {
        const transaction = `ha-direct-${Date.now()}-${++this.requestSequence}`;
        const requestPayload = {...payload, transaction};
        const responseFullTopic = `${settings.get().mqtt.base_topic}/${responseTopic}`;
        const pendingKey = `${responseFullTopic}:${transaction}`;

        const response = new Promise<KeyValue>((resolve, reject) => {
            const timer = setTimeout(() => {
                this.pendingRequests.delete(pendingKey);
                reject(new DirectAPIError(`Timed out waiting for ${responseTopic}`));
            }, timeout);

            this.pendingRequests.set(pendingKey, {resolve, reject, timer});
        });

        this.mqtt.receive(`${settings.get().mqtt.base_topic}/${requestTopic}`, stringify(requestPayload));
        return await response;
    }

    @bind private onMQTTPublishMessage(data: eventdata.MQTTMessagePublished): void {
        this.resolvePendingRequest(data);

        if (data.topic.endsWith("/availability")) {
            this.emitEvent("availability_changed", {
                network_id: NETWORK_ID,
                topic: data.topic.substring(settings.get().mqtt.base_topic.length + 1),
                payload: utils.parseJSON(data.payload, data.payload),
            });
        } else if (data.topic === `${settings.get().mqtt.base_topic}/bridge/event`) {
            const payload = utils.parseJSON(data.payload, data.payload) as KeyValue;
            this.emitEvent("bridge_event", payload);
        } else if (data.topic === `${settings.get().mqtt.base_topic}/bridge/logging`) {
            const payload = utils.parseJSON(data.payload, data.payload);
            this.emitEvent("log", typeof payload === "object" && payload !== null ? payload : {message: payload});
        }
    }

    private resolvePendingRequest(data: eventdata.MQTTMessagePublished): void {
        const payload = utils.parseJSON(data.payload, data.payload) as KeyValue;

        if (typeof payload !== "object" || payload === null || typeof payload.transaction !== "string") {
            return;
        }

        const pendingKey = `${data.topic}:${payload.transaction}`;
        const pending = this.pendingRequests.get(pendingKey);

        if (!pending) {
            return;
        }

        clearTimeout(pending.timer);
        this.pendingRequests.delete(pendingKey);

        if (payload.status === "error") {
            pending.reject(new DirectAPIError(typeof payload.error === "string" ? payload.error : "Request failed"));
        } else {
            pending.resolve((payload.data ?? payload) as KeyValue);
        }
    }

    @bind private onPublishEntityState(data: eventdata.PublishEntityState): void {
        this.emitEvent("state_changed", {
            network_id: NETWORK_ID,
            friendly_name: data.entity.name,
            state: data.message,
            reason: data.stateChangeReason,
        });
    }

    private emitEvent(type: DirectEventType, data: KeyValue): void {
        for (const [client, events] of this.subscriptions) {
            if (client.readyState === WebSocket.OPEN && (!events || events.has(type))) {
                this.send(client, {jsonrpc: "2.0", method: "event", params: {type, data}});
            }
        }
    }

    private getRetained<T>(topic: string): T | undefined {
        const retained = this.mqtt.retainedMessages[`${settings.get().mqtt.base_topic}/${topic}`];

        if (!retained) {
            return undefined;
        }

        return utils.parseJSON(retained.payload, retained.payload) as T;
    }

    private pick(params: KeyValue, keys: string[]): KeyValue {
        const result: KeyValue = {};

        for (const key of keys) {
            if (params[key] !== undefined) {
                result[key] = params[key];
            }
        }

        return result;
    }

    private assertStringParam(params: KeyValue, key: string): string {
        if (typeof params[key] !== "string") {
            throw new DirectAPIError(`Expected string param '${key}'`, -32602);
        }

        return params[key];
    }

    private sendError(ws: WebSocket, id: JsonRpcID, code: number, message: string, data?: KeyValue): void {
        this.send(ws, {jsonrpc: "2.0", id, error: {code, message, data}});
    }

    private send(ws: WebSocket, payload: KeyValue): void {
        if (ws.readyState === WebSocket.OPEN) {
            ws.send(stringify(payload));
        }
    }
}

export default HomeAssistantDirect;
