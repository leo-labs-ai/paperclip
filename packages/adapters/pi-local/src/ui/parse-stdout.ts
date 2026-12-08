import type { TranscriptEntry } from "@paperclipai/adapter-utils";

function safeJsonParse(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function asRecord(value: unknown): Record<string, unknown> | null {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return null;
  return value as Record<string, unknown>;
}

function asString(value: unknown, fallback = ""): string {
  return typeof value === "string" ? value : fallback;
}

function extractTextContent(content: string | Array<{ type: string; text?: string; thinking?: string }>): { text: string; thinking: string } {
  if (typeof content === "string") return { text: content, thinking: "" };
  if (!Array.isArray(content)) return { text: "", thinking: "" };
  
  let text = "";
  let thinking = "";
  
  for (const c of content) {
    if (c.type === "text" && c.text) {
      text += c.text;
    }
    if (c.type === "thinking" && c.thinking) {
      thinking += c.thinking;
    }
  }
  
  return { text, thinking };
}

type PiTranscriptState = {
  textBlocks: Map<string, string>;
  pendingTools: Map<string, string>;
  finishedTools: Set<string>;
};

function createState(): PiTranscriptState {
  return { textBlocks: new Map(), pendingTools: new Map(), finishedTools: new Set() };
}

export function createPiStdoutParser() {
  let state = createState();
  return {
    parseLine: (line: string, ts: string) => parseLine(line, ts, state),
    reset: () => { state = createState(); },
  };
}

// Pi repeats streamed blocks at message, turn, and agent boundaries. Snapshots
// also supply text that was never streamed (or whose final delta was omitted).
function appendSnapshot(
  state: PiTranscriptState,
  index: number | string,
  kind: "assistant" | "thinking",
  fullText: string,
  ts: string,
): TranscriptEntry[] {
  const key = kind + ":" + index;
  const seen = state.textBlocks.get(key) ?? state.textBlocks.get(kind + ":legacy") ?? "";
  if (!fullText.startsWith(seen) || fullText === seen) return [];
  state.textBlocks.set(key, fullText);
  return [{ kind, ts, text: fullText.slice(seen.length), delta: true }];
}

function assistantSnapshot(state: PiTranscriptState, message: Record<string, unknown>, ts: string): TranscriptEntry[] {
  if (message.role !== "assistant") return [];
  if (typeof message.content === "string") return appendSnapshot(state, 0, "assistant", message.content, ts);
  if (!Array.isArray(message.content)) return [];
  return message.content.flatMap((part, index) => {
    const block = asRecord(part);
    if (block?.type === "text") return appendSnapshot(state, index, "assistant", asString(block.text), ts);
    if (block?.type === "thinking") return appendSnapshot(state, index, "thinking", asString(block.thinking), ts);
    return [];
  });
}

export function parsePiStdoutLine(line: string, ts: string): TranscriptEntry[] {
  return parseLine(line, ts, createState());
}

function parseLine(line: string, ts: string, state: PiTranscriptState): TranscriptEntry[] {
  const parsed = asRecord(safeJsonParse(line));
  if (!parsed) {
    // Non-JSON line, treat as raw stdout
    const trimmed = line.trim();
    if (!trimmed) return [];
    return [{ kind: "stdout", ts, text: trimmed }];
  }

  const type = asString(parsed.type);

  // RPC protocol messages and adapter-generated progress metadata are
  // internal implementation details, not transcript entries.
  if (
    type === "session" ||
    type === "response" ||
    type === "extension_ui_request" ||
    type === "extension_ui_response" ||
    type === "extension_error" ||
    type === "paperclip_progress"
  ) {
    return [];
  }

  // Agent lifecycle
  if (type === "agent_start") {
    return [{ kind: "system", ts, text: "🚀 Pi agent started" }];
  }

  if (type === "agent_end") {
    const entries: TranscriptEntry[] = [];
    
    // Extract final message from messages array if available
    const messages = parsed.messages as Array<Record<string, unknown>> | undefined;
    if (messages && messages.length > 0) {
      const lastMessage = messages[messages.length - 1];
      if (lastMessage?.role === "assistant") {
        entries.push(...assistantSnapshot(state, lastMessage, ts));
        
        // Extract usage
        const usage = asRecord(lastMessage.usage);
        if (usage) {
          const inputTokens = (usage.inputTokens ?? usage.input ?? 0) as number;
          const outputTokens = (usage.outputTokens ?? usage.output ?? 0) as number;
          const cachedTokens = (usage.cacheRead ?? usage.cachedInputTokens ?? 0) as number;
          const costRecord = asRecord(usage.cost);
          const costUsd = (costRecord?.total ?? usage.costUsd ?? 0) as number;
          
          if (inputTokens > 0 || outputTokens > 0) {
            entries.push({
              kind: "result",
              ts,
              text: "Run completed",
              inputTokens,
              outputTokens,
              cachedTokens,
              costUsd,
              subtype: "end",
              isError: false,
              errors: [],
            });
          }
        }
      }
    }
    
    if (entries.length === 0) {
      entries.push({ kind: "system", ts, text: "✅ Pi agent finished" });
    }
    
    return entries;
  }

  // Turn lifecycle
  if (type === "turn_start") {
    state.textBlocks.clear();
    state.pendingTools.clear();
    state.finishedTools.clear();
    return [];
  }

  if (type === "turn_end") {
    const message = asRecord(parsed.message);
    const toolResults = parsed.toolResults as Array<Record<string, unknown>> | undefined;
    
    const entries = message ? assistantSnapshot(state, message, ts) : [];

    // Process tool results - match with pending tool calls
    if (toolResults) {
      for (const tr of toolResults) {
        const toolCallId = asString(tr.toolCallId, `tool-${Date.now()}`);
        if (state.finishedTools.has(toolCallId)) continue;
        state.finishedTools.add(toolCallId);
        const content = tr.content;
        const isError = tr.isError === true;
        
        // Extract text from Pi's content array format
        let contentStr: string;
        if (typeof content === "string") {
          contentStr = content;
        } else if (Array.isArray(content)) {
          const extracted = extractTextContent(content as Array<{ type: string; text?: string }>);
          contentStr = extracted.text || JSON.stringify(content);
        } else {
          contentStr = JSON.stringify(content);
        }
        
        // Get tool name from pending calls if available
        const toolName = asString(tr.toolName, state.pendingTools.get(toolCallId) ?? "tool");
        
        entries.push({
          kind: "tool_result",
          ts,
          toolUseId: toolCallId,
          toolName,
          content: contentStr,
          isError,
        });
        
        // Clean up pending call
        state.pendingTools.delete(toolCallId);
      }
    }
    
    return entries;
  }

  if (type === "message_start") {
    if (asRecord(parsed.message)?.role === "assistant") state.textBlocks.clear();
    return [];
  }

  if (type === "message_update") {
    const update = asRecord(parsed.assistantMessageEvent);
    if (!update) return [];
    const eventType = asString(update.type);
    if (!/^(thinking|text)_(delta|end)$/.test(eventType)) return [];
    const kind = eventType.startsWith("thinking_") ? "thinking" : "assistant";
    const index = typeof update.contentIndex === "number" ? update.contentIndex : "legacy";
    if (eventType.endsWith("_end")) return appendSnapshot(state, index, kind, asString(update.content), ts);
    const text = asString(update.delta);
    if (!text) return [];
    const key = kind + ":" + index;
    state.textBlocks.set(key, (state.textBlocks.get(key) ?? "") + text);
    return [{ kind, ts, text, delta: true }];
  }

  if (type === "message_end") {
    const message = asRecord(parsed.message);
    return message ? assistantSnapshot(state, message, ts) : [];
  }

  // Tool execution
  if (type === "tool_execution_start") {
    const toolCallId = asString(parsed.toolCallId, `tool-${Date.now()}`);
    const toolName = asString(parsed.toolName, "tool");
    const args = parsed.args;
    
    // Track this tool call for later matching
    state.pendingTools.set(toolCallId, toolName);
    
    return [{
      kind: "tool_call",
      ts,
      name: toolName,
      input: args,
      toolUseId: toolCallId,
    }];
  }

  if (type === "tool_execution_update") {
    return [];
  }

  if (type === "tool_execution_end") {
    const toolCallId = asString(parsed.toolCallId, `tool-${Date.now()}`);
    if (state.finishedTools.has(toolCallId)) return [];
    state.finishedTools.add(toolCallId);
    const toolName = asString(parsed.toolName, state.pendingTools.get(toolCallId) ?? "tool");
    const result = parsed.result;
    const isError = parsed.isError === true;
    
    // Extract text from Pi's content array format
    let contentStr: string;
    if (typeof result === "string") {
      contentStr = result;
    } else if (Array.isArray(result)) {
      const extracted = extractTextContent(result as Array<{ type: string; text?: string }>);
      contentStr = extracted.text || JSON.stringify(result);
    } else if (result && typeof result === "object") {
      const resultObj = result as Record<string, unknown>;
      if (Array.isArray(resultObj.content)) {
        const extracted = extractTextContent(resultObj.content as Array<{ type: string; text?: string }>);
        contentStr = extracted.text || JSON.stringify(result);
      } else {
        contentStr = JSON.stringify(result);
      }
    } else {
      contentStr = String(result);
    }
    
    // Clean up pending call
    state.pendingTools.delete(toolCallId);
    
    return [{
      kind: "tool_result",
      ts,
      toolUseId: toolCallId,
      toolName,
      content: contentStr,
      isError,
    }];
  }

  // Fallback for unknown event types
  return [{ kind: "stdout", ts, text: line }];
}
