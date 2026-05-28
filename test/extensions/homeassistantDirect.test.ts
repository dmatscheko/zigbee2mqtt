// biome-ignore assist/source/organizeImports: import mocks first
import {afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi} from "vitest";
import * as data from "../mocks/data";
import {mockMQTTConnectAsync} from "../mocks/mqtt";
import {type EventHandler, flushPromises} from "../mocks/utils";
import {devices, events as mockZHEvents} from "../mocks/zigbeeHerdsman";

import type {Mock} from "vitest";
import ws from "ws";
import {Controller} from "../../lib/controller";
import * as settings from "../../lib/util/settings";

const mockHTTPEvents: Record<string, EventHandler> = {};
const mockHTTP = {
    listen: vi.fn(),
    on: (event: string, handler: EventHandler): void => {
        mockHTTPEvents[event] = handler;
    },
    close: vi.fn<(cb: (err?: Error) => void) => void>((cb) => cb()),
};

const mockWSClientEvents: Record<string, EventHandler> = {};
const mockWSClient = {
    on: (event: string, handler: EventHandler): void => {
        mockWSClientEvents[event] = handler;
    },
    send: vi.fn<(data: string) => void>(),
    close: vi.fn<(code?: number, data?: string | Buffer) => void>(),
    readyState: "close",
};
const mockWSEvents: Record<string, EventHandler> = {};
const mockWSClients: (typeof mockWSClient)[] = [];
const mockWS = {
    clients: mockWSClients,
    on: (event: string, handler: EventHandler): void => {
        mockWSEvents[event] = handler;
    },
    handleUpgrade: vi.fn().mockImplementation((_request, _socket, _head, cb) => {
        cb(mockWSClient);
    }),
    // biome-ignore lint/suspicious/noExplicitAny: ignore
    emit: vi.fn<(eventName: string, ...args: any[]) => void>(),
    close: vi.fn<() => void>(),
};

vi.mock("node:http", () => ({
    createServer: vi.fn().mockImplementation(() => mockHTTP),
    Agent: vi.fn(),
}));

vi.mock("ws", () => ({
    default: {
        OPEN: "open",
        Server: vi.fn().mockImplementation(() => mockWS),
    },
}));

const mocksClear: Mock[] = [
    mockHTTP.close,
    mockHTTP.listen,
    mockWS.close,
    mockWS.handleUpgrade,
    mockWS.emit,
    mockWSClient.send,
    mockWSClient.close,
    mockMQTTConnectAsync,
];

describe("Extension: HomeAssistantDirect", () => {
    let controller: Controller;

    beforeAll(() => {
        vi.useFakeTimers();
    });

    beforeEach(() => {
        data.writeDefaultConfiguration();
        settings.reRead();
        settings.set(["mqtt"], {base_topic: "zigbee2mqtt"});
        settings.set(["homeassistant_direct"], {enabled: true, port: 8099, path: "/api/homeassistant/direct"});
        controller = new Controller(vi.fn(), vi.fn());

        for (const mock of mocksClear) mock.mockClear();

        mockWSClients.splice(0);
        mockWSClient.readyState = "close";
    });

    afterEach(async () => {
        await controller?.stop();
        await flushPromises();
    });

    afterAll(() => {
        vi.useRealTimers();
    });

    it("starts without an MQTT broker and exposes JSON-RPC discovery", async () => {
        await controller.start();
        await flushPromises();

        expect(mockMQTTConnectAsync).toHaveBeenCalledTimes(0);
        expect(mockHTTP.listen).toHaveBeenCalledWith(8099);
        expect(ws.Server).toHaveBeenCalledWith({noServer: true, path: "/api/homeassistant/direct"});

        mockWSClient.readyState = "open";
        mockWSClients.push(mockWSClient);
        mockWSEvents.connection(mockWSClient);

        mockWSClientEvents.message(JSON.stringify({jsonrpc: "2.0", id: 1, method: "hello"}), false);
        await flushPromises();
        expect(JSON.parse(mockWSClient.send.mock.calls.at(-1)![0])).toMatchObject({
            jsonrpc: "2.0",
            id: 1,
            result: {
                api_version: 1,
                network_id: "main",
                transport: {server: "direct://homeassistant"},
            },
        });

        mockWSClientEvents.message(JSON.stringify({jsonrpc: "2.0", id: 2, method: "list_devices"}), false);
        await flushPromises();
        expect(JSON.parse(mockWSClient.send.mock.calls.at(-1)![0]).result.devices).toEqual(
            expect.arrayContaining([expect.objectContaining({friendly_name: "bulb", ieee_address: devices.bulb.ieeeAddr})]),
        );
    });

    it("subscribes to direct events and accepts device commands", async () => {
        await controller.start();
        await flushPromises();

        mockWSClient.readyState = "open";
        mockWSClients.push(mockWSClient);
        mockWSEvents.connection(mockWSClient);

        mockWSClientEvents.message(
            JSON.stringify({jsonrpc: "2.0", id: 1, method: "subscribe_events", params: {events: ["device_added", "state_changed"]}}),
            false,
        );
        await flushPromises();
        expect(JSON.parse(mockWSClient.send.mock.calls.at(-1)![0]).result).toStrictEqual({events: ["device_added", "state_changed"]});

        mockWSClient.send.mockClear();
        await mockZHEvents.deviceJoined({device: devices.bulb});
        await flushPromises();
        expect(JSON.parse(mockWSClient.send.mock.calls[0][0])).toMatchObject({
            jsonrpc: "2.0",
            method: "event",
            params: {type: "device_added", data: {network_id: "main", friendly_name: "bulb", ieee_address: devices.bulb.ieeeAddr}},
        });

        mockWSClientEvents.message(
            JSON.stringify({jsonrpc: "2.0", id: 2, method: "send_command", params: {device: "bulb", command: {state: "OFF"}}}),
            false,
        );
        await flushPromises();
        const commandResponse = mockWSClient.send.mock.calls.map((call) => JSON.parse(call[0])).find((message) => message.id === 2);
        expect(commandResponse).toMatchObject({
            jsonrpc: "2.0",
            id: 2,
            result: {accepted: true, topic: "bulb/set"},
        });
    });
});
