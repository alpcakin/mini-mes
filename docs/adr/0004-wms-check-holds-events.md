# 4. Hold events while the WMS cannot check a cell lot

- Status: accepted
- Date: 2026-12-18

## Context

When a cell lot goes into a module, the processor asks the warehouse system (WMS) over gRPC if the lot is approved. The WMS can be slow or down. Then the processor has three choices:

1. Accept the lot without a check (fail open).
2. Reject the event (fail closed).
3. Wait and try again (hold).

## Decision

The processor holds the event: it waits and tries again, like it does when the database is down. Four parts keep the effect small:

- **Deadline:** each call has a time limit of 500 ms.
- **Retry:** a temporary error (`Unavailable`, `DeadlineExceeded`) is tried again up to 3 times, with a short wait.
- **Circuit breaker:** after 5 failures in a row, the client does not call the WMS for 10 seconds. Then one trial call decides if the breaker closes again.
- **Cache:** the client keeps each answer for 5 minutes. When the WMS is down, an older answer is used.

The check runs inside the database transaction, after the duplicate check. So a repeated event does not call the WMS.

## Why

- Accepting a blocked lot can put a bad cell into a pack. A recall then costs much more than a delay.
- Rejecting a good lot only because the WMS is down would send a valid event to the dead-letter topic.

## Consequences

- While the WMS is down, the events of the work orders on the same Kafka partition wait. Events of other partitions continue. The line itself does not stop, because the stations send events through MQTT and Kafka.
- The breaker state is a metric (`mes_wms_breaker_state`), with an alert when it is open.
- A lot that the WMS blocks after the cache stored "approved" can pass for up to 5 minutes.
