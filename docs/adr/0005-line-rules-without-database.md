# 5. Keep the line rules in a package without the database

- Status: accepted
- Date: 2026-12-18

## Context

The rules of the line are the most important logic of the MES: the station order, rework, scrap, the cell lot of a module and the modules of a pack. They must be easy to read and to test.

## Decision

The package `internal/line` holds the rules as one function: `Next(product, event, recipe, part)` returns the new state of the product, or an error that wraps `line.ErrRule`. It does not use the database or the network.

The store loads the product with `SELECT ... FOR UPDATE`, calls `Next` and saves the result in the same transaction.

Faults count for the whole product, not for each station: the first fault sends the product to rework at the same station, the second fault makes it scrap.

## Consequences

- The rule tests run in milliseconds and without Docker. The simulator test also checks each simulated event against the same rules.
- The store tests only need to check that the result is saved correctly.
- A new rule needs data in `Next`'s inputs. If a rule needs more data from the database, the store must load it first.
