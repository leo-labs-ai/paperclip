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
  pendingTools: Map<string, string>;
  finishedTools: Set<string>;
  anonymousTools: Map<string, { id: string; finished: boolean }[]>;
  nextAnonymousTool: number;
};

function createState(): PiTranscriptState {
  return { pendingTools: new Map(), finishedTools: new Set(), anonymousTools: new Map(), nextAnonymousTool: 1 };
}

function clearTurnTools(state: PiTranscriptState) {
  state.pendingTools.clear();
  state.finishedTools.clear();
  state.anonymousTools.clear();
}

function trackAnonymousTool(state: PiTranscriptState, name: string, finished: boolean) {
  const tool = { id: `pi:anonymous:${state.nextAnonymousTool++}`, finished };
  const tools = state.anonymousTools.get(name) ?? [];
  tools.push(tool);
  state.anonymousTools.set(name, tools);
  return tool;
}

export function createPiStdoutParser() {
  let state = createState();
  return {
    parseLine: (line: string, ts: string) => parseLine(line, ts, state),
    reset: () => { state = createState(); },
  };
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
        const content = lastMessage.content as string | Array<{ type: string; text?: string; thinking?: string }>;
        const { text, thinking } = extractTextContent(content);

        if (thinking) {
          entries.push({ kind: "thinking", ts, text: thinking });
        }
        if (text) {
          entries.push({ kind: "assistant", ts, text });
        }
        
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
    clearTurnTools(state);
    return [];
  }

  if (type === "turn_end") {
    const message = asRecord(parsed.message);
    const toolResults = parsed.toolResults as Array<Record<string, unknown>> | undefined;
    
    const entries: TranscriptEntry[] = [];

    if (message) {
      const content = message.content as string | Array<{ type: string; text?: string; thinking?: string }>;
      const { text, thinking } = extractTextContent(content);

      if (thinking) {
        entries.push({ kind: "thinking", ts, text: thinking });
      }
      if (text) {
        entries.push({ kind: "assistant", ts, text });
      }
    }

    // Process tool results - match with pending tool calls
    if (toolResults) {
      for (const tr of toolResults) {
        const providerId = asString(tr.toolCallId);
        const toolName = asString(tr.toolName, state.pendingTools.get(providerId) ?? "tool");
        const anonymousTool = providerId ? undefined : state.anonymousTools.get(toolName)?.shift();
        if (state.finishedTools.has(providerId) || anonymousTool?.finished) continue;
        const toolCallId = providerId || anonymousTool?.id || `pi:anonymous:${state.nextAnonymousTool++}`;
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
        
        entries.push({
          kind: "tool_result",
          ts,
          toolUseId: toolCallId,
          toolName,
          content: contentStr,
          isError,
        });
      }
    }

    clearTurnTools(state);
    return entries;
  }

  // Message streaming
  if (type === "message_start") {
    return [];
  }

  if (type === "message_update") {
    const assistantEvent = asRecord(parsed.assistantMessageEvent);
    if (assistantEvent) {
      const msgType = asString(assistantEvent.type);

      // Handle thinking deltas
      if (msgType === "thinking_delta") {
        const delta = asString(assistantEvent.delta);
        if (delta) {
          return [{ kind: "thinking", ts, text: delta, delta: true }];
        }
      }

      // Handle text deltas
      if (msgType === "text_delta") {
        const delta = asString(assistantEvent.delta);
        if (delta) {
          return [{ kind: "assistant", ts, text: delta, delta: true }];
        }
      }

      // Handle thinking end - emit full thinking block
      if (msgType === "thinking_end") {
        const content = asString(assistantEvent.content);
        if (content) {
          return [{ kind: "thinking", ts, text: content }];
        }
      }

      // Handle text end - emit full text block
      if (msgType === "text_end") {
        const content = asString(assistantEvent.content);
        if (content) {
          return [{ kind: "assistant", ts, text: content }];
        }
      }
    }
    return [];
  }

  if (type === "message_end") {
    const message = asRecord(parsed.message);
    if (message) {
      const content = message.content as string | Array<{ type: string; text?: string; thinking?: string }>;
      const { text, thinking } = extractTextContent(content);

      const entries: TranscriptEntry[] = [];

      // Emit final thinking block if present
      if (thinking) {
        entries.push({ kind: "thinking", ts, text: thinking });
      }

      // Emit final text block if present
      if (text) {
        entries.push({ kind: "assistant", ts, text });
      }

      return entries;
    }
    return [];
  }

  // Tool execution
  if (type === "tool_execution_start") {
    const toolName = asString(parsed.toolName, "tool");
    const providerId = asString(parsed.toolCallId);
    const toolCallId = providerId || trackAnonymousTool(state, toolName, false).id;
    const args = parsed.args;
    
    if (state.pendingTools.has(toolCallId) || state.finishedTools.has(toolCallId)) return [];
    if (providerId) state.pendingTools.set(providerId, toolName);
    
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
    const providerId = asString(parsed.toolCallId);
    if (state.finishedTools.has(providerId)) return [];
    const toolName = asString(parsed.toolName, state.pendingTools.get(providerId) ?? "tool");
    let toolCallId = providerId;
    if (providerId) {
      state.finishedTools.add(providerId);
      state.pendingTools.delete(providerId);
    } else {
      const pending = state.anonymousTools.get(toolName)?.filter((tool) => !tool.finished) ?? [];
      // Parallel same-name calls can finish out of order. Pi's turn summary
      // lists results in call order, so wait for it when the ID is ambiguous.
      if (pending.length > 1) return [];
      const tool = pending[0] ?? trackAnonymousTool(state, toolName, true);
      tool.finished = true;
      toolCallId = tool.id;
    }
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
