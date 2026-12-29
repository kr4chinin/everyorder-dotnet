# EveryOrder

Runs your real EF Core code on a real Postgres in every order that matters, and prints the steps that break your rule.

```text
BROKEN: one balance paid for two orders (again in 3 of 3 replays)
  1. a: SELECT c."Id", c."Balance", c."LeaseUntil" FROM "Cards" AS c WHERE c."Id" = @id LIMIT 2
  2. b: SELECT c."Id", c."Balance", c."LeaseUntil" FROM "Cards" AS c WHERE c."Id" = @id LIMIT 2
  3. b: UPDATE "Cards" SET "Balance" = @p0 WHERE "Id" = @p1; INSERT INTO "Orders" ...
  4. b: COMMIT
  5. a: UPDATE "Cards" SET "Balance" = @p0 WHERE "Id" = @p1; INSERT INTO "Orders" ...
  6. a: COMMIT
result: a=paid | b=paid
```

A load test finds such a bug if it gets lucky. Here each query, `COMMIT`, `ROLLBACK`, external call and clock jump is a step, and the search tries the orders one by one. The code between two steps runs together with the first of them. Row locks, unique conflicts, snapshots and deadlocks are decided by Postgres itself.

It can also crash a process between steps, lose the answer of an external call, let a call land after its caller gave up, and deliver a message again.

> [!WARNING]
> This is a preview. The API will change.

## Install

It needs .NET 10, EF Core 10 and a test Postgres. There is no NuGet package yet, so reference the project:

```shell
git clone --branch v0.1.0-preview.1 https://github.com/kr4chinin/everyorder-dotnet
dotnet add <your tests> reference everyorder-dotnet/src/EveryOrder
```

## Write a check

```csharp
// Once, after the schema is created.
var steps = await StepInterceptor.CreateAsync(connection);

ShopContext Open() => new(new DbContextOptionsBuilder<ShopContext>()
    .UseNpgsql(connection).UseEveryOrder(steps).Options);

var report = await Explorer.SearchAsync(connection, new SearchOptions { Crashes = 1 }, async world =>
{
    // Runs before each order, so it must create fresh data.
    var card = await CreateCardAsync(balance: 100);

    // Each participant opens its own DbContext and calls your real handler.
    world.Request("checkout", async () => { await using var db = Open(); return await new PayHandler(db).Handle(card); });
    world.Consumer("pay-message", async delivery => { await using var db = Open(); return await new PayHandler(db).Handle(card); });

    // Runs after each order. Null means the rule holds. Read the data through an ordinary context.
    return async () => await CountOrdersAsync(card) <= 1 ? null : "one balance paid for two orders";
});

report.EnsureHolds();
```

| In the scenario | What it does |
| --- | --- |
| `world.Request` | A request. After a crash nobody retries it. |
| `world.Consumer` | A message handler. The message comes again after an exception or a crash before the ack. |
| `world.CallAsync` | An external call. With `Faults` it can fail, lose its answer or land late. |
| `world.Time` and `world.Clock` | Jumps in time that can happen between any two steps. Pass `world.Clock` to your code as its `TimeProvider`. |
| `World.SqlAsync` | A step for SQL that bypasses EF Core, such as Dapper. |
| `World.StepAsync` | A step for other shared state the engine can't see, such as a cache. |

[KnownAnswerTests.cs](tests/EveryOrder.Tests/KnownAnswerTests.cs) and [SoundnessTests.cs](tests/EveryOrder.Tests/SoundnessTests.cs) have working examples.

## Read the result

- **`HOLDS`**: every order within your limits was tried. With `Reduce`, some were skipped as equivalent. This says nothing about other data or more participants.
- **`NOT FOUND`**: the search reached `MaxTime` or `MaxRuns`, or some orders could not be repeated. `EnsureHolds()` fails here too, unless you pass `allowUnfinished: true`.
- **`BROKEN`**: the steps that broke the rule, and how many replays of the same steps broke it again. There are three, or fewer if the time runs out.
- **`NOT CHECKED`**: a participant never took a step of its own. Most likely its `DbContext` is set up without `UseEveryOrder`. The engine can't notice this if other code of the same participant does take steps.

Before you trust `HOLDS`, break the code on purpose, for example by removing a lock. If the check still passes, the scenario proves nothing.

## Limits

- **SQL outside EF Core is not a step** until you wrap it in `World.SqlAsync`. Before that it runs together with the previous step, and the search can skip a real order. `World.Track` tells the engine about a connection you opened yourself, so that a crash closes it.
- **Only async code and no `TransactionScope`.** `SaveChanges()` without `Async` stops the search with an error. So does `using` instead of `await using` for a transaction that is still open at the end.
- **Each participant needs its own connection.** If the pool runs out, the search stops with an error.
- **Timeouts are not explored.** An order in which `lock_timeout`, `statement_timeout` or a command timeout fires can be missed.
- **Shared memory** must change only inside `CallAsync` or `StepAsync`. Otherwise the search can skip a real order.
- **One query at a time** in each participant.
- **A slow setup or rule** can outlive `MaxTime` for as long as its code ignores `world.TimeUp`. Pass this token to its queries.
- **`now()` in SQL** follows the real clock, not `world.Clock`. Code that sleeps on `world.Clock` inside a participant is not supported, only code that reads the time. A jump never comes between a step and a clock read right after it. If that matters, put `World.StepAsync("read clock", "clock")` before the read.
- **The queue is a model.** `Consumer` redelivers messages, but no broker runs.
- **Deadlocks** cost at least a second each, because by default Postgres waits that long before it breaks one. On a busy machine it can pick another victim, and then the search ends as `NOT FOUND`.
- **Use a separate test database.** Runs create data and don't clean it up.

The search tries every order, so it grows fast. Two participants with five steps each finish in seconds, a third one can take minutes. Each crash or fault you allow makes it several times longer.

### Going faster

`Reduce = true` skips orders that differ only by swapping steps that share no tables. This is experimental. The engine works out from the SQL text and the database schema which tables a query touches. It treats SQL it doesn't understand as touching everything, but a mistake there could hide an order. Use it to look for bugs. Before you rely on `HOLDS`, run the search once more without it.

## Has it found anything?

We tried it on a private .NET codebase:

- **Known bugs:** we picked eight that had already been fixed and ran the code from before the fixes. It found all eight, three times out of three. The preview was run again on six of them, with the same result.
- **New bugs:** in four services that nobody had prepared, it found three. All three happen without the engine too, in ordinary tests.
- **Not finished:** many searches with crashes ran out of time, so they prove nothing about that code.

## Similar tools

- [Interleave](https://github.com/victorFaust/Interleave) also searches the orders of EF Core queries on Postgres. The idea of taking steps from EF Core interceptors comes from it. It has no crashes, external calls, redelivery or time.
- [tla-cs](https://github.com/debuffjp/tla-cs) and [Coyote](https://github.com/microsoft/coyote) control C# code in memory, with the database replaced by a stand-in.
- Two unrelated projects have the same name: [square-diff/everyorder](https://github.com/square-diff/everyorder) for JavaScript and [UdiDaMan/everyorder](https://github.com/UdiDaMan/everyorder) for TypeScript.

## Run the tests

```shell
dotnet test
```

They start Postgres in Docker. To use your own server, set `EVERYORDER_TEST_DB` to a connection string.

## License

[MIT](LICENSE)
