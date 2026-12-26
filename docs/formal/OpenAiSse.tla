---- MODULE OpenAiSse ----
EXTENDS Naturals, FiniteSets

CONSTANTS MaxToolCalls

VARIABLES
    phase,
    outcome,
    finishReason,
    items,
    refused,
    hasError

vars == <<phase, outcome, finishReason, items, refused, hasError>>

ToolItems(S) == {it \in S : it.kind = "Tool"}
ToolCount(S) == Cardinality(ToolItems(S))
HasKind(S, kind) == \E it \in S : it.kind = kind
HasInvalidTool(S) == \E it \in S : it.kind = "Tool" /\ ~it.valid

ItemStatus(it, status) ==
    IF status = "Completed"
    THEN IF it.kind = "Tool" /\ ~it.valid THEN "Failed" ELSE "Completed"
    ELSE status

Init ==
    /\ phase = "Streaming"
    /\ outcome = "None"
    /\ finishReason = "None"
    /\ items = {}
    /\ refused = FALSE
    /\ hasError = FALSE

AppendThinking ==
    /\ phase = "Streaming"
    /\ ~HasKind(items, "Thinking")
    /\ items' = items \cup {[id |-> 1, kind |-> "Thinking", valid |-> TRUE, status |-> "Open"]}
    /\ UNCHANGED <<phase, outcome, finishReason, refused, hasError>>

AppendMessage ==
    /\ phase = "Streaming"
    /\ ~HasKind(items, "Message")
    /\ items' = items \cup {[id |-> 2, kind |-> "Message", valid |-> TRUE, status |-> "Open"]}
    /\ UNCHANGED <<phase, outcome, finishReason, refused, hasError>>

AppendRefusal ==
    /\ phase = "Streaming"
    /\ ~refused
    /\ refused' = TRUE
    /\ IF HasKind(items, "Message")
       THEN items' = items
       ELSE items' = items \cup {[id |-> 2, kind |-> "Message", valid |-> TRUE, status |-> "Open"]}
    /\ UNCHANGED <<phase, outcome, finishReason, hasError>>

OpenTool(valid) ==
    /\ phase = "Streaming"
    /\ ToolCount(items) < MaxToolCalls
    /\ items' = items \cup
        {[id |-> 3 + ToolCount(items), kind |-> "Tool", valid |-> valid, status |-> "Open"]}
    /\ UNCHANGED <<phase, outcome, finishReason, refused, hasError>>

RecordFinish(kind) ==
    /\ phase = "Streaming"
    /\ finishReason = "None"
    /\ kind \in {"Normal", "Interrupted", "Error"}
    /\ finishReason' = kind
    /\ UNCHANGED <<phase, outcome, items, refused, hasError>>

ReportExtraChoice ==
    /\ phase = "Streaming"
    /\ ~hasError
    /\ hasError' = TRUE
    /\ UNCHANGED <<phase, outcome, finishReason, items, refused>>

TerminatedItems(status) ==
    {[it EXCEPT !.status = ItemStatus(it, status)] : it \in items}

ErrorAfter(status) ==
    CASE status = "Failed" -> TRUE
      [] status = "Completed" -> hasError \/ HasInvalidTool(items)
      [] OTHER -> hasError

TerminateAction(status) ==
    /\ phase' = "Terminated"
    /\ outcome' = status
    /\ finishReason' = "None"
    /\ items' = TerminatedItems(status)
    /\ hasError' = ErrorAfter(status)
    /\ UNCHANGED <<refused>>

ProviderFailure ==
    /\ phase = "Streaming"
    /\ TerminateAction("Failed")

LimitExceeded ==
    /\ phase = "Streaming"
    /\ TerminateAction("Failed")

EndStream ==
    \/ (phase = "Streaming" /\ finishReason = "None" /\ TerminateAction("Failed"))
    \/ (phase = "Streaming" /\ finishReason = "Normal" /\ TerminateAction("Completed"))
    \/ (phase = "Streaming" /\ finishReason = "Interrupted" /\ TerminateAction("Interrupted"))
    \/ (phase = "Streaming" /\ finishReason = "Error" /\ TerminateAction("Failed"))

IdleAfterTermination ==
    /\ phase = "Terminated"
    /\ UNCHANGED vars

Next ==
    \/ AppendThinking
    \/ AppendMessage
    \/ AppendRefusal
    \/ (\E valid \in BOOLEAN : OpenTool(valid))
    \/ (\E kind \in {"Normal", "Interrupted", "Error"} : RecordFinish(kind))
    \/ ReportExtraChoice
    \/ ProviderFailure
    \/ LimitExceeded
    \/ EndStream
    \/ IdleAfterTermination

PhaseOutcomeCoherent ==
    /\ (phase = "Streaming" => outcome = "None" /\ finishReason \in {"None", "Normal", "Interrupted", "Error"})
    /\ (phase = "Terminated" => outcome \in {"Completed", "Interrupted", "Failed"} /\ finishReason = "None")

AllItemsOpenWhileStreaming ==
    phase = "Streaming" => \A it \in items : it.status = "Open"

ItemsResolvedAtTermination ==
    phase = "Terminated" =>
        /\ \A it \in items :
            IF outcome = "Completed"
            THEN it.status = ItemStatus(it, "Completed")
            ELSE it.status = outcome

ItemIdsUnique ==
    \A a, b \in items : a.id = b.id => a = b

ToolCallsWithinBound ==
    ToolCount(items) <= MaxToolCalls

FailedTurnHasError ==
    phase = "Terminated" /\ outcome = "Failed" => hasError

InvalidToolFailsItem ==
    phase = "Terminated" /\ outcome = "Completed" =>
        \A it \in items :
            (it.kind = "Tool" /\ ~it.valid) => it.status = "Failed"

InvalidToolReportsError ==
    phase = "Terminated" /\ outcome = "Completed" /\ HasInvalidTool(items) => hasError

====
