export const title = "echobot OpenAI-compatible SSE Reducer Lifecycle";

export const state = (v) => {
  if (v.phase === "Terminated") return v.outcome;
  if (v.finishReason !== "None") return "Finish reason recorded";
  if (Array.isArray(v.items) && v.items.length === 0) return "Streaming (empty)";
  return "Streaming (items open)";
};

export const group = (v) => (v.phase === "Terminated" ? "Terminal" : "Streaming");

export const colors = {
  Streaming: "teal",
  Terminal: "purple",
};

export const step = (action, from, to) => {
  switch (action) {
    case "AppendThinking":
    case "AppendMessage":
    case "AppendRefusal":
    case "OpenTool":
      return "an item opens";
    case "RecordFinish":
      return "a finish reason is recorded";
    case "ReportExtraChoice":
      return null;
    case "ProviderFailure":
    case "LimitExceeded":
      return "provider error, malformed frame, or limit exceeded";
    case "IdleAfterTermination":
      return null;
    case "EndStream":
      if (from.finishReason === "Normal") return "stream ends [normal finish reason]";
      if (from.finishReason === "Interrupted") return "stream ends [interrupted or cancelled finish reason]";
      if (from.finishReason === "Error") return "stream ends [error finish reason]";
      return "stream ends without a finish reason";
    default:
      return action;
  }
};
