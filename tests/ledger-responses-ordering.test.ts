import { test } from "node:test";
import assert from "node:assert/strict";
import type { ServerResponse } from "node:http";
import { pipePluginResponsesWithStrip } from "../src/plugin.ts";

function stream(events: Record<string, unknown>[]): ReadableStream<Uint8Array> {
    const encoder = new TextEncoder();
    return new ReadableStream({
        start(controller) {
            for (const event of events) controller.enqueue(encoder.encode(`data: ${JSON.stringify(event)}\n\n`));
            controller.close();
        },
    });
}

async function forward(events: Record<string, unknown>[], retry?: Record<string, unknown>[]) {
    const chunks: string[] = [];
    let retries = 0;
    const res = {
        write(chunk: Buffer | string) { chunks.push(String(chunk)); return true; },
        end() {}, once() {}, destroyed: false, writableEnded: false,
    } as unknown as ServerResponse;
    await pipePluginResponsesWithStrip(stream(events), res, undefined, undefined, retry ? async () => {
        retries++;
        return stream(retry);
    } : undefined);
    const frames = chunks.join("").split("\n").filter((line) => line.startsWith("data:") && line !== "data: [DONE]")
        .map((line) => JSON.parse(line.slice(5)) as Record<string, unknown>);
    return { frames, retries };
}

function numbered(types: Array<[string, Record<string, unknown>]>): Record<string, unknown>[] {
    return types.map(([type, fields], sequence_number) => ({ type, sequence_number, ...fields }));
}

function message(itemId: string, text: string, content?: Array<Record<string, unknown>>) {
    return { id: itemId, type: "message", role: "assistant", status: "completed", content: content ?? [{ type: "output_text", text }] };
}

function multipart() {
    const item_id = "msg_1", output_index = 0;
    return numbered([
        ["response.created", { response: { id: "resp_1", status: "in_progress", output: [] } }],
        ["response.output_item.added", { output_index, item: { ...message(item_id, ""), status: "in_progress", content: [] } }],
        ["response.content_part.added", { item_id, output_index, content_index: 0, part: { type: "output_text", text: "" } }],
        ["response.output_text.delta", { item_id, output_index, content_index: 0, delta: "alpha <" }],
        ["response.output_text.done", { item_id, output_index, content_index: 0, text: "alpha <" }],
        ["response.content_part.done", { item_id, output_index, content_index: 0, part: { type: "output_text", text: "alpha <" } }],
        ["response.content_part.added", { item_id, output_index, content_index: 1, part: { type: "output_text", text: "" } }],
        ["response.output_text.delta", { item_id, output_index, content_index: 1, delta: "beta" }],
        ["response.output_text.done", { item_id, output_index, content_index: 1, text: "beta" }],
        ["response.content_part.done", { item_id, output_index, content_index: 1, part: { type: "output_text", text: "beta" } }],
        ["response.output_item.done", { output_index, item: message(item_id, "", [{ type: "output_text", text: "alpha <" }, { type: "output_text", text: "beta" }]) }],
        ["response.completed", { response: { id: "resp_1", status: "completed", output: [message(item_id, "", [{ type: "output_text", text: "alpha <" }, { type: "output_text", text: "beta" }])] } }],
    ]);
}

function firstReasoning() {
    const item = { id: "rs_first", type: "reasoning", summary: [{ type: "summary_text", text: "thinking" }] };
    return numbered([
        ["response.created", { response: { id: "resp_first", status: "in_progress", output: [] } }],
        ["response.output_item.added", { output_index: 0, item: { ...item, summary: [] } }],
        ["response.reasoning_summary_text.delta", { item_id: item.id, output_index: 0, summary_index: 0, delta: "thinking" }],
        ["response.output_item.done", { output_index: 0, item }],
        ["response.completed", { response: { id: "resp_first", status: "completed", output: [item] } }],
    ]);
}

function retryTool() {
    const item = { id: "fc_retry", type: "function_call", call_id: "call_retry", name: "fixture", arguments: "{\"count\":7}" };
    return numbered([
        ["response.created", { response: { id: "resp_retry", status: "in_progress", output: [] } }],
        ["response.output_item.added", { output_index: 0, item: { ...item, arguments: "" } }],
        ["response.function_call_arguments.delta", { item_id: item.id, output_index: 0, delta: item.arguments }],
        ["response.function_call_arguments.done", { item_id: item.id, output_index: 0, arguments: item.arguments }],
        ["response.output_item.done", { output_index: 0, item }],
        ["response.completed", { response: { id: "resp_retry", status: "completed", output: [item] } }],
    ]);
}

test("Responses preserves multipart content, done order and sequence after a filter tail", async () => {
    const { frames } = await forward(multipart());
    const deltas = frames.filter((frame) => frame.type === "response.output_text.delta");
    assert.deepEqual([0, 1].map((index) => deltas.filter((frame) => frame.content_index === index).map((frame) => frame.delta).join("")), ["alpha <", "beta"]);
    const firstDone = frames.findIndex((frame) => frame.type === "response.content_part.done" && frame.content_index === 0);
    const nextAdded = frames.findIndex((frame) => frame.type === "response.content_part.added" && frame.content_index === 1);
    assert.ok(firstDone >= 0 && firstDone < nextAdded);
    const sequence = frames.map((frame) => frame.sequence_number as number);
    assert.ok(sequence.every((n, index) => Number.isInteger(n) && (index === 0 || n >= sequence[index - 1]!)));
});

test("interleaved items do not overtake an undecided earlier suffix", async () => {
    const a = "msg_a", b = "msg_b";
    const events = numbered([
        ["response.created", { response: { id: "resp_1", status: "in_progress", output: [] } }],
        ...[a, b].map((id, output_index): [string, Record<string, unknown>] => ["response.output_item.added", { output_index, item: { ...message(id, ""), status: "in_progress", content: [] } }]),
        ["response.output_text.delta", { item_id: a, output_index: 0, content_index: 0, delta: "alpha <" }],
        ["response.output_text.delta", { item_id: b, output_index: 1, content_index: 0, delta: "beta" }],
        ["response.output_text.delta", { item_id: a, output_index: 0, content_index: 0, delta: "!" }],
        ["response.output_text.done", { item_id: a, output_index: 0, content_index: 0, text: "alpha <!" }],
        ["response.output_item.done", { output_index: 0, item: message(a, "alpha <!") }],
        ["response.output_text.done", { item_id: b, output_index: 1, content_index: 0, text: "beta" }],
        ["response.output_item.done", { output_index: 1, item: message(b, "beta") }],
        ["response.completed", { response: { id: "resp_1", status: "completed", output: [message(a, "alpha <!"), message(b, "beta")] } }],
    ]);
    const { frames } = await forward(events);
    assert.equal(frames.filter((f) => f.type === "response.output_text.delta").map((f) => f.delta).join(""), "alpha <beta!");
    assert.equal(frames.some((f) => f.type === "error"), false);
    const sequence = frames.map((f) => f.sequence_number as number);
    assert.ok(sequence.every((n, i) => Number.isInteger(n) && (i === 0 || n >= sequence[i - 1]!)));
});

test("replayed interleaved parts can themselves defer a split ACP tag", async () => {
    const a = "msg_a", b = "msg_b";
    const bParts = [{ type: "output_text", text: "beta <acp" }, { type: "output_text", text: ' tokens="247" type="text">m00155</acp> !' }];
    const aItem = message(a, "alpha <"), bItem = message(b, "", bParts);
    const events = numbered([
        ["response.created", { response: { id: "resp_1", status: "in_progress", output: [] } }],
        ...[a, b].map((id, output_index): [string, Record<string, unknown>] => ["response.output_item.added", { output_index, item: { ...message(id, ""), status: "in_progress", content: [] } }]),
        ["response.output_text.delta", { item_id: a, output_index: 0, content_index: 0, delta: "alpha <" }],
        ["response.output_text.delta", { item_id: b, output_index: 1, content_index: 0, delta: bParts[0]!.text }],
        ["response.output_text.done", { item_id: b, output_index: 1, content_index: 0, text: bParts[0]!.text }],
        ["response.content_part.done", { item_id: b, output_index: 1, content_index: 0, part: bParts[0] }],
        ["response.output_text.delta", { item_id: b, output_index: 1, content_index: 1, delta: bParts[1]!.text }],
        ["response.output_text.done", { item_id: b, output_index: 1, content_index: 1, text: bParts[1]!.text }],
        ["response.content_part.done", { item_id: b, output_index: 1, content_index: 1, part: bParts[1] }],
        ["response.output_item.done", { output_index: 1, item: bItem }],
        ["response.output_text.done", { item_id: a, output_index: 0, content_index: 0, text: "alpha <" }],
        ["response.output_item.done", { output_index: 0, item: aItem }],
        ["response.completed", { response: { id: "resp_1", status: "completed", output: [aItem, bItem] } }],
    ]);
    const { frames } = await forward(events);
    assert.equal(frames.some((f) => f.type === "error"), false);
    assert.equal(frames.filter((f) => f.type === "response.output_text.delta").map((f) => f.delta).join(""), "alpha <beta  !");
    assert.equal(JSON.stringify(frames).includes("<acp"), false);
    const sequence = frames.map((f) => f.sequence_number as number);
    assert.ok(sequence.every((n, i) => Number.isInteger(n) && (i === 0 || n >= sequence[i - 1]!)));
});

test("empty retry appends a tool lifecycle without aliasing its ID or arguments", async () => {
    const { frames, retries } = await forward(firstReasoning(), retryTool());
    assert.equal(retries, 1);
    const added = frames.filter((frame) => frame.type === "response.output_item.added");
    assert.equal(added.length, 2);
    assert.equal(added[1]!.output_index, 1);
    const args = frames.find((frame) => frame.type === "response.function_call_arguments.done")!;
    assert.equal(args.item_id, "fc_retry");
    assert.equal(args.arguments, "{\"count\":7}");
    assert.equal(args.output_index, 1);
    const retryItem = added[1]!.item;
    assert.ok(retryItem && typeof retryItem === "object" && "id" in retryItem);
    assert.equal(retryItem.id, "fc_retry");
    const terminal = frames.find((frame) => frame.type === "response.completed")!.response as { id: string; output: Array<{ id: string }> };
    assert.equal(terminal.id, "resp_first");
    assert.deepEqual(terminal.output.map((item) => item.id), ["rs_first", "fc_retry"]);
    const sequence = frames.map((frame) => frame.sequence_number as number);
    assert.ok(sequence.every((n, index) => Number.isInteger(n) && (index === 0 || n >= sequence[index - 1]!)));
});

test("upstream regression is reported before filtering can hide its sequence", async () => {
    const events = multipart();
    events[3]!.sequence_number = 50;
    events[4]!.sequence_number = 49;
    const { frames, retries } = await forward(events);
    const failure = frames.find((frame) => frame.type === "error");
    assert.deepEqual(failure?.error, { code: "invalid_stream_sequence", message: "upstream sequence_number 49 regressed below 50" });
    assert.equal(retries, 0);
    assert.equal(frames.some((frame) => frame.type === "response.completed"), false);
});

test("an undecided multipart suffix reports truncation without leaking or retrying", async () => {
    const { frames, retries } = await forward(multipart().slice(0, 6), retryTool());
    assert.equal(retries, 0);
    assert.equal(frames.some((frame) => frame.type === "response.completed"), false);
    assert.deepEqual(frames.filter((frame) => frame.type === "response.output_text.delta").map((frame) => frame.delta).join(""), "alpha ");
    assert.deepEqual(frames.find((frame) => frame.type === "error")?.error, {
        code: "incomplete_multipart_stream", message: "upstream ended while multipart text was undecided",
    });
});

test("the multipart byte limit fails explicitly without emitting queued prose", async () => {
    const events = multipart().slice(0, 7);
    events.push({ type: "response.output_text.delta", sequence_number: 7, item_id: "msg_1", output_index: 0, content_index: 1, delta: "x".repeat(1024 * 1024) });
    const { frames, retries } = await forward(events, retryTool());
    assert.equal(retries, 0);
    assert.deepEqual(frames.find((frame) => frame.type === "error")?.error, {
        code: "multipart_filter_limit", message: "multipart filter buffer limit exceeded",
    });
    assert.equal(frames.some((frame) => frame.type === "response.completed"), false);
    assert.equal(frames.filter((frame) => frame.type === "response.output_text.delta").map((frame) => frame.delta).join(""), "alpha ");
});
