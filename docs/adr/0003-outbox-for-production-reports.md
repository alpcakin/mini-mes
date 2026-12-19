# 3. Send production reports through an outbox in the processor

- Status: accepted
- Date: 2026-12-18

## Context

The order system (ERP) must know the result of each pack: finished or scrap. The MES learns the result when the processor applies the last event of the pack. If the processor called the ERP directly in that moment, two problems would occur:

- If the ERP is down, the processor must wait, and the line data stops.
- If the database transaction fails after the call, the ERP has a report for a change that the MES does not have.

## Decision

We use the outbox pattern. The processor writes the report into the `outbox` table, in the same transaction as the event. A second task in the processor reads the unsent rows every two seconds and sends them to the ERP. It marks a row as sent only after the ERP accepted it.

The sender locks the rows with `SELECT ... FOR UPDATE SKIP LOCKED`. Two or more processors can run, and each row goes to one sender only. The report ID comes from the event ID, so the ERP can ignore a report that it already has.

The sender runs in `processor`, not in `api`, because the processor writes the rows and is the only writer of production data.

## Consequences

- No report is lost while the ERP is down. The reports wait in the table, and the metric `mes_outbox_unsent_reports` shows how many.
- A crash between the send and the commit sends a report again. The ERP must be idempotent (it must count a repeated report once). Our `erp-sim` is.
- The order of the reports is not guaranteed between two senders. The ERP does not need it.
- The sender holds a transaction open while it calls the ERP. The batch is small and each call has a time limit of 3 seconds, so this is acceptable here.
