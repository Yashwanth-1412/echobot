export const title = "echobot Canonical Session / Turn / Item / Approval Lifecycle";

export const state = (v) => {
  if (v.sessionStatus === "Closed") return "Closed";
  if (v.sessionStatus === "Idle") {
    return v.turnStatus === "None" ? "Idle (New)" : `Idle (${v.turnStatus})`;
  }
  if (v.sessionStatus === "AwaitingApproval") {
    return v.itemStatus === "InProgress"
      ? "Awaiting Approval (Item Active)"
      : "Awaiting Approval";
  }
  return v.itemStatus === "InProgress" ? "Running (Item Active)" : "Running";
};

export const group = (v) => {
  if (v.sessionStatus === "Closed") return "Terminal";
  if (v.sessionStatus === "Idle") return "Ready";
  if (v.sessionStatus === "AwaitingApproval") return "Paused";
  return "Active";
};

export const colors = {
  Ready: "blue",
  Active: "teal",
  Paused: "orange",
  Terminal: "purple",
};

export const step = (action, from, to) => {
  switch (action) {
    case "StartTurn": return "start turn";
    case "StartItem": return "start item";
    case "CompleteItem": return "complete item";
    case "SteerTurn": return null;
    case "RequestApproval": return "request approval";
    case "ResolveApproval": return "resolve approval";
    case "CompleteTurn": return "complete turn";
    case "InterruptTurn": return "interrupt turn";
    case "FailTurn": return "fail turn";
    case "TakeSnapshot": return null;
    case "DuplicateEvent": return null;
    case "CloseSession": return "close session";
    case "Done": return null;
    default: return action;
  }
};
