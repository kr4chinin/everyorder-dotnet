using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace EveryOrder.Tests;

/// <summary>Each test is an order the engine once skipped, miscounted or could not finish.</summary>
[Collection(ShopCollection.Name)]
public sealed class SoundnessTests(Shop shop)
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Commit_frees_the_parent_row_locked_by_a_foreign_key(bool reduce)
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Reduce = reduce }, async world =>
        {
            var id = await shop.IdAsync();
            await using (var db = shop.Open(controlled: false)) await db.Database.ExecuteSqlAsync($"INSERT INTO parents VALUES ({id})");
            world.Request("child", async () =>
            {
                await using var db = shop.Open();
                await using var transaction = await db.Database.BeginTransactionAsync();
                await db.Database.ExecuteSqlAsync($"INSERT INTO children VALUES ({id}, {id})");
                await transaction.CommitAsync();
                return "ok";
            });
            world.Request("lock", async () =>
            {
                await using var db = shop.Open();
                var free = true;
                try { await db.Database.ExecuteSqlAsync($"SELECT 1 FROM parents WHERE id = {id} FOR UPDATE NOWAIT"); }
                catch (PostgresException e) when (e.SqlState == PostgresErrorCodes.LockNotAvailable) { free = false; }
                var children = (await db.Database.SqlQuery<int>($"SELECT id AS \"Value\" FROM children WHERE parent_id = {id}").ToListAsync()).Count;
                return $"free={free} children={children}";
            });
            return () => Task.FromResult(world.Results["lock"] == "free=False children=1" ? "the child appeared after the lock failed" : null);
        });

        Assert.Equal(3, report.Break?.Reproduced);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_sequence_named_in_a_parameter_is_shared(bool reduce)
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Reduce = reduce }, world =>
        {
            async Task<long> Next(string table)
            {
                await using var db = shop.Open();
                var sql = $"SELECT nextval({{0}}::regclass) + 0 * (SELECT count(*) FROM \"{table}\") AS \"Value\"";
                return (await db.Database.SqlQueryRaw<long>(sql, "receipt_numbers").ToListAsync())[0];
            }
            long first = 0, middle = 0, last = 0;
            world.Request("a", async () => { first = await Next("Cards"); last = await Next("Cards"); return "ok"; });
            world.Request("b", async () => { middle = await Next("Orders"); return "ok"; });
            return Task.FromResult<Rule>(() => Task.FromResult(first < middle && middle < last ? "b got a number between two of a" : null));
        });

        Assert.Equal(3, report.Break?.Reproduced);
    }

    [Theory]
    [InlineData("a,b")]
    [InlineData("a!fail")]
    [InlineData("1:a")]
    public async Task Any_participant_name_is_safe(string odd)
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Reduce = false }, world =>
        {
            var order = new List<string>();
            foreach (var name in new[] { "a", "b", odd, "c" })
                world.Request(name, async () => { await World.StepAsync("go", "x"); order.Add(name); return "ok"; });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.True(report.Holds);
        Assert.Equal(24, report.FullRuns);
    }

    [Fact]
    public async Task An_order_that_could_not_be_repeated_is_not_counted()
    {
        var first = true;
        var report = await Explorer.SearchAsync(shop.Connection, new() { Faults = 1 }, world =>
        {
            var calls = first;
            first = false;
            world.Request("a", async () => { if (calls) await world.CallAsync("x", () => Task.FromResult(0)); return "ok"; });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.False(report.Holds);
        Assert.True(report.Diverged > 0);
    }

    [Fact]
    public async Task A_replay_that_took_other_steps_confirms_nothing()
    {
        var run = 0;
        var report = await Explorer.SearchAsync(shop.Connection, new(), world =>
        {
            var name = run++ == 0 ? "original" : "different";
            world.Request("a", async () => { await World.StepAsync(name, "x"); return "ok"; });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>("broken by " + name));
        });

        Assert.Null(report.Break);
        Assert.Equal(1, report.Flaky);
        Assert.False(report.Holds);
    }

    [Fact]
    public async Task A_consumer_without_the_interceptor_is_not_a_pass()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new(), async world =>
        {
            var card = await shop.CardAsync();
            world.Consumer("pay", async _ => { await shop.OrdersAsync(card); return "ok"; });
            return () => Task.FromResult<string?>(null);
        });

        Assert.Equal(["pay"], report.WithoutSteps);
        Assert.False(report.Holds);
    }

    [Fact]
    public async Task A_crash_returns_its_connection_even_before_the_first_query()
    {
        var small = new NpgsqlConnectionStringBuilder(shop.Connection) { MaxPoolSize = 2, Timeout = 2, ApplicationName = "small" }.ConnectionString;
        var report = await Explorer.SearchAsync(shop.Connection, new() { Crashes = 1 }, world =>
        {
            world.Consumer("a", async _ =>
            {
                await using var db = shop.Open(connection: small);
                await using var transaction = await db.Database.BeginTransactionAsync();
                await World.StepAsync("one", "x");
                await World.StepAsync("two", "x");
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.True(report.Holds, report.ToString());
        await using var first = new NpgsqlConnection(small);
        await using var second = new NpgsqlConnection(small);
        await first.OpenAsync();
        await second.OpenAsync();
    }

    [Fact]
    public async Task A_crash_frees_a_session_lock()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Crashes = 1, StepTimeout = TimeSpan.FromSeconds(5) }, world =>
        {
            async Task<string> Work()
            {
                await using var db = shop.Open();
                await db.Database.OpenConnectionAsync();
                await db.Database.ExecuteSqlRawAsync("SELECT pg_advisory_lock(42)");
                await db.Database.ExecuteSqlRawAsync("SELECT pg_advisory_unlock(42)");
                return "ok";
            }
            world.Request("a", Work);
            world.Request("b", Work);
            return Task.FromResult<Rule>(() => Task.FromResult(world.Results.Values.All(r => r is "ok" or "crashed") ? null : "stuck"));
        });

        Assert.True(report.Holds, report.ToString());
        Assert.True(report.CrashRuns > 0);
    }

    [Fact]
    public async Task Synchronous_queries_are_refused()
    {
        var error = await Assert.ThrowsAsync<EngineException>(() => Explorer.SearchAsync(shop.Connection, new(), world =>
        {
            world.Request("a", async () => { await using var db = shop.Open(); return db.Cards.Count().ToString(); });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        }));

        Assert.Contains("synchronous", error.Message);
    }

    [Fact]
    public async Task Time_runs_out_in_the_middle_of_an_endless_order()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(300) }, world =>
        {
            world.Request("a", async () => { while (true) await World.StepAsync("poll", "x"); });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.False(report.Holds);
        Assert.True(report.Elapsed < TimeSpan.FromSeconds(5));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Raw_sql_can_wait_for_a_lock(bool rawTransaction)
    {
        var report = await Explorer.SearchAsync(shop.Connection, new(), async world =>
        {
            var card = await shop.CardAsync();
            world.Request("ef", () => shop.PayAsync(card, locked: true));
            world.Request("raw", async () =>
            {
                await using var connection = new NpgsqlConnection(shop.Connection);
                await connection.OpenAsync();
                await using var transaction = rawTransaction ? await connection.BeginTransactionAsync() : null;
                await using var command = new NpgsqlCommand("""UPDATE "Cards" SET "Balance" = "Balance" - 100 WHERE "Id" = $1 AND "Balance" >= 100""", connection) { Parameters = { new() { Value = card } } };
                var paid = await World.SqlAsync(connection, "raw payment", () => command.ExecuteNonQueryAsync());
                if (transaction is not null) await World.SqlAsync(connection, "raw commit", async () => { await transaction.CommitAsync(); return 0; });
                return paid == 1 ? "paid" : "refused";
            });
            return () => Task.FromResult(world.Results.Values.Count(r => r == "paid") == 1 ? null : "not exactly one payment");
        });

        Assert.True(report.Holds, report.ToString());
        Assert.Equal(2, report.Outcomes.Count);
    }

    public enum Freed { Savepoint, Error, BatchError, DisposeAfterError }

    [Theory]
    [InlineData(Freed.Savepoint, true)]
    [InlineData(Freed.Savepoint, false)]
    [InlineData(Freed.Error, true)]
    [InlineData(Freed.Error, false)]
    [InlineData(Freed.BatchError, true)]
    [InlineData(Freed.BatchError, false)]
    [InlineData(Freed.DisposeAfterError, true)]
    [InlineData(Freed.DisposeAfterError, false)]
    public async Task Locks_can_be_freed_before_the_rollback(Freed how, bool reduce)
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Reduce = reduce }, async world =>
        {
            var card = await shop.CardAsync();
            var taken = Guid.NewGuid();
            await using (var db = shop.Open(controlled: false)) { db.Add(new Order { Id = taken }); await db.SaveChangesAsync(); }
            world.Request("a", async () =>
            {
                await using var db = shop.Open();
                await using var transaction = await db.Database.BeginTransactionAsync();
                await transaction.CreateSavepointAsync("before");
                await db.Cards.Where(c => c.Id == card).ExecuteUpdateAsync(c => c.SetProperty(x => x.Balance, 1));
                try
                {
                    if (how == Freed.Savepoint)
                    {
                        await db.Orders.AnyAsync(o => o.Id == taken);
                        await transaction.RollbackToSavepointAsync("before");
                    }
                    else if (how == Freed.BatchError)
                    {
                        db.Database.AutoSavepointsEnabled = false;
                        db.AddRange(new Order { Id = Guid.NewGuid() }, new Order { Id = taken }, new Order { Id = Guid.NewGuid() });
                        await db.SaveChangesAsync();
                    }
                    else await db.Database.ExecuteSqlAsync($"""INSERT INTO "Orders" VALUES ({taken}, {taken})""");
                }
                catch (Exception e) when (e is PostgresException or DbUpdateException) { }
                if (how != Freed.DisposeAfterError) await transaction.RollbackAsync();
                return "ok";
            });
            world.Request("b", async () =>
            {
                async Task<bool> Free()
                {
                    await using var db = shop.Open();
                    return (await db.Cards.FromSql($"""SELECT * FROM "Cards" WHERE "Id" = {card} FOR UPDATE SKIP LOCKED""").ToListAsync()).Count == 1;
                }
                return $"{await Free()},{await Free()}";
            });
            return () => Task.FromResult(world.Results["b"] == "False,True" ? "the lock was freed between two looks" : null);
        });

        Assert.Equal(3, report.Break?.Reproduced);
    }

    [Theory]
    [InlineData("INSERT INTO cats DEFAULT VALUES", "INSERT INTO dogs DEFAULT VALUES")]
    [InlineData("INSERT INTO invoices DEFAULT VALUES", "INSERT INTO receipts DEFAULT VALUES")]
    [InlineData("INSERT INTO cats DEFAULT VALUES", "INSERT INTO late_names DEFAULT VALUES")]
    public async Task Two_tables_can_share_a_sequence(string twice, string once)
    {
        foreach (var reduce in new[] { true, false })
        {
            var report = await Explorer.SearchAsync(shop.Connection, new() { Reduce = reduce }, world =>
            {
                async Task<long> Insert(string sql)
                {
                    await using var db = shop.Open();
                    return (await db.Database.SqlQueryRaw<long>(sql + " RETURNING id AS \"Value\"").ToListAsync())[0];
                }
                long first = 0, middle = 0, last = 0;
                world.Request("a", async () => { first = await Insert(twice); last = await Insert(twice); return "ok"; });
                world.Request("b", async () => { middle = await Insert(once); return "ok"; });
                return Task.FromResult<Rule>(() => Task.FromResult(first < middle && middle < last ? "b got an id between two of a" : null));
            });

            Assert.Equal(3, report.Break?.Reproduced);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_second_transaction_on_one_connection_has_its_own_snapshot(bool reduce)
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Reduce = reduce }, async world =>
        {
            var card = await shop.CardAsync();
            world.Request("a", async () =>
            {
                await using var db = shop.Open();
                await db.Database.OpenConnectionAsync();
                await using (var first = await db.Database.BeginTransactionAsync())
                {
                    await db.Orders.CountAsync();
                    await first.CommitAsync();
                }
                await using var second = await db.Database.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead);
                await db.Orders.CountAsync();
                await db.Cards.Where(c => c.Id == card).ExecuteUpdateAsync(c => c.SetProperty(x => x.Balance, 1));
                await second.CommitAsync();
                return "ok";
            });
            world.Request("b", async () =>
            {
                await using var db = shop.Open();
                await db.Cards.Where(c => c.Id == card).ExecuteUpdateAsync(c => c.SetProperty(x => x.Balance, 2));
                return "ok";
            });
            return () => Task.FromResult(world.Results["a"] == "ok" ? null : "the snapshot was too old");
        });

        Assert.Equal(3, report.Break?.Reproduced);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_aborted_transaction_is_noticed_behind_another_context(bool reduce)
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Reduce = reduce }, async world =>
        {
            var card = await shop.CardAsync();
            var taken = Guid.NewGuid();
            await using (var db = shop.Open(controlled: false)) { db.Add(new Order { Id = taken }); await db.SaveChangesAsync(); }
            world.Request("a", async () =>
            {
                await using var db = shop.Open();
                await using var transaction = await db.Database.BeginTransactionAsync();
                await db.Cards.Where(c => c.Id == card).ExecuteUpdateAsync(c => c.SetProperty(x => x.Balance, 1));
                try { await db.Database.ExecuteSqlAsync($"""INSERT INTO "Orders" VALUES ({taken}, {taken})"""); }
                catch (PostgresException) { }
                await using (var other = shop.Open()) await other.Orders.CountAsync();
                await transaction.RollbackAsync();
                return "ok";
            });
            world.Request("b", async () =>
            {
                async Task<bool> Free()
                {
                    await using var db = shop.Open();
                    return (await db.Cards.FromSql($"""SELECT * FROM "Cards" WHERE "Id" = {card} FOR UPDATE SKIP LOCKED""").ToListAsync()).Count == 1;
                }
                return $"{await Free()},{await Free()}";
            });
            return () => Task.FromResult(world.Results["b"] == "False,True" ? "the lock was freed between two looks" : null);
        });

        Assert.Equal(3, report.Break?.Reproduced);
    }

    [Fact]
    public async Task Stopping_leaves_the_queries_of_others_alone()
    {
        var one = new NpgsqlConnectionStringBuilder(shop.Connection) { MaxPoolSize = 1, ApplicationName = "one" }.ConnectionString;
        Task<int>? other = null;
        await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(300) }, world =>
        {
            world.Request("a", async () =>
            {
                await using (var db = shop.Open(connection: one)) await db.Cards.CountAsync();
                other = Task.Run(async () =>
                {
                    // The pool has one connection, so this is the session that the participant has just returned.
                    await using var connection = new NpgsqlConnection(one);
                    await connection.OpenAsync();
                    await using var command = new NpgsqlCommand("SELECT pg_sleep(3)", connection);
                    return await command.ExecuteNonQueryAsync();
                });
                await Task.Delay(2500);
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        await other!;
    }

    [Fact]
    public async Task A_transaction_from_outside_is_followed()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new(), async world =>
        {
            var card = await shop.CardAsync();
            async Task<string> Pay()
            {
                await using var connection = new NpgsqlConnection(shop.Connection);
                await connection.OpenAsync();
                await using var transaction = await connection.BeginTransactionAsync();
                await using var db = shop.Open(existing: connection);
                await db.Database.UseTransactionAsync(transaction);
                var paid = await db.Cards.Where(c => c.Id == card && c.Balance >= 100).ExecuteUpdateAsync(c => c.SetProperty(x => x.Balance, x => x.Balance - 100));
                await db.Database.CommitTransactionAsync();
                return paid == 1 ? "paid" : "refused";
            }
            world.Request("a", Pay);
            world.Request("b", Pay);
            return () => Task.FromResult(world.Results.Values.Count(r => r == "paid") == 1 ? null : "not exactly one payment");
        });

        Assert.True(report.Holds, report.ToString());
        Assert.Equal(2, report.Outcomes.Count);
    }

    [Fact]
    public async Task TransactionScope_is_refused()
    {
        var error = await Assert.ThrowsAsync<EngineException>(() => Explorer.SearchAsync(shop.Connection, new(), world =>
        {
            world.Request("a", async () =>
            {
                using var scope = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled);
                await using var db = shop.Open();
                return (await db.Cards.CountAsync()).ToString();
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        }));

        Assert.Contains("TransactionScope", error.Message);
    }

    [Fact]
    public async Task A_crash_frees_a_session_lock_taken_by_raw_sql()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Crashes = 1 }, world =>
        {
            world.Request("a", async () =>
            {
                await using var connection = new NpgsqlConnection(shop.Connection);
                await connection.OpenAsync();
                foreach (var function in new[] { "pg_advisory_lock", "pg_advisory_unlock" })
                {
                    await using var command = new NpgsqlCommand($"SELECT {function}(77)", connection);
                    await World.SqlAsync(connection, function, () => command.ExecuteNonQueryAsync());
                }
                return "ok";
            });
            return Task.FromResult<Rule>(async () =>
            {
                await using var connection = new NpgsqlConnection(shop.Connection);
                await connection.OpenAsync();
                await using var command = new NpgsqlCommand("SELECT pg_try_advisory_xact_lock(77)", connection);
                return (bool)(await command.ExecuteScalarAsync())! ? null : "still locked";
            });
        });

        Assert.True(report.Holds, report.ToString());
        Assert.True(report.CrashRuns > 0);
    }

    [Fact]
    public async Task A_crash_frees_a_session_lock_taken_inside_a_function()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Crashes = 1 }, world =>
        {
            world.Request("a", async () =>
            {
                await using var db = shop.Open();
                await db.Database.OpenConnectionAsync();
                await db.Database.ExecuteSqlRawAsync("SELECT reserve(537)");
                await db.Database.ExecuteSqlRawAsync("SELECT pg_advisory_unlock(537)");
                return "ok";
            });
            return Task.FromResult<Rule>(async () =>
            {
                await using var connection = new NpgsqlConnection(shop.Connection);
                await connection.OpenAsync();
                await using var command = new NpgsqlCommand("SELECT pg_try_advisory_xact_lock(537)", connection);
                return (bool)(await command.ExecuteScalarAsync())! ? null : "still locked";
            });
        });

        Assert.True(report.Holds, report.ToString());
        Assert.True(report.CrashRuns > 0);
    }

    [Fact]
    public async Task Time_can_pass_before_the_first_query()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new(), async world =>
        {
            var card = await shop.CardAsync();
            var start = world.Clock.GetUtcNow();
            world.Time("clock", TimeSpan.FromMinutes(2));
            world.Request("a", async () =>
            {
                var late = world.Clock.GetUtcNow() > start;
                await using var db = shop.Open();
                await db.Cards.AnyAsync(c => c.Id == card);
                return late ? "late" : "in time";
            });
            return () => Task.FromResult(world.Results["a"] == "late" ? "the request started after the jump" : null);
        });

        Assert.Equal(3, report.Break?.Reproduced);
    }

    [Fact]
    public async Task A_crash_returns_a_tracked_raw_connection()
    {
        var small = new NpgsqlConnectionStringBuilder(shop.Connection) { MaxPoolSize = 1, Timeout = 2, ApplicationName = "tracked" }.ConnectionString;
        var report = await Explorer.SearchAsync(shop.Connection, new() { Crashes = 1 }, world =>
        {
            world.Request("a", async () =>
            {
                await using var connection = new NpgsqlConnection(small);
                await connection.OpenAsync();
                World.Track(connection);
                await World.StepAsync("one", "x");
                await World.StepAsync("two", "x");
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.True(report.Holds, report.ToString());
        await using var again = new NpgsqlConnection(small);
        await again.OpenAsync();
    }

    [Fact]
    public async Task Crashed_code_does_not_see_a_cancellation()
    {
        var resumed = false;
        var report = await Explorer.SearchAsync(shop.Connection, new() { Crashes = 1 }, world =>
        {
            var crashed = false;
            var cancel = new CancellationTokenSource();
            world.Request("a", async () =>
            {
                try
                {
                    await using var db = shop.Open();
                    await db.Cards.CountAsync(cancel.Token);
                    await db.Orders.CountAsync(cancel.Token);
                }
                finally { resumed |= crashed; }
                return "ok";
            });
            return Task.FromResult<Rule>(async () =>
            {
                crashed = world.Results["a"] == "crashed";
                await cancel.CancelAsync();
                await Task.Delay(50);
                return null;
            });
        });

        Assert.True(report.CrashRuns > 0);
        Assert.False(resumed);
    }

    [Fact]
    public async Task A_long_query_is_stopped_with_the_search()
    {
        var running = 0;
        var report = await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(300) }, world =>
        {
            world.Request("a", async () =>
            {
                Interlocked.Increment(ref running);
                try { await using var db = shop.Open(); await db.Database.ExecuteSqlRawAsync("SELECT pg_sleep(20)"); }
                finally { Interlocked.Decrement(ref running); }
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.False(report.Holds);
        Assert.Equal(0, running);
        Assert.True(report.Elapsed < TimeSpan.FromSeconds(8));
    }

    [Fact]
    public async Task Different_steps_with_one_name_are_different()
    {
        var run = 0;
        var report = await Explorer.SearchAsync(shop.Connection, new(), world =>
        {
            var first = run++ == 0;
            world.Request("a", async () =>
            {
                if (first) await world.CallAsync("pay", () => Task.FromResult(0), canFail: false);
                else await World.StepAsync("call pay", "external");
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(first ? "charged twice" : "cache mismatch"));
        });

        Assert.Null(report.Break);
        Assert.False(report.Holds);
    }

    [Fact]
    public async Task Replays_stop_when_the_time_is_up()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(500) }, world =>
        {
            world.Request("a", async () =>
            {
                await World.StepAsync("one", "x");
                await Task.Delay(300);
                await World.StepAsync("two", "x");
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>("broken"));
        });

        Assert.Equal(0, report.Break!.Replays);
        Assert.Contains("no time left", report.ToString());
        Assert.True(report.Elapsed < TimeSpan.FromSeconds(2));
    }

    [Fact]
    public async Task A_replay_with_a_late_rule_is_not_counted()
    {
        var run = 0;
        var report = await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(500) }, world =>
        {
            var slow = run++ > 0;
            world.Request("a", async () => { await World.StepAsync("one", "x"); return "ok"; });
            return Task.FromResult<Rule>(async () => { if (slow) await Task.Delay(700); return "broken"; });
        });

        Assert.Equal(0, report.Break!.Replays);
    }

    [Fact]
    public async Task Stopping_leaves_a_pooled_context_of_others_alone()
    {
        var pool = shop.Pool(size: 1);
        Task<int>? other = null;
        await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(300) }, world =>
        {
            world.Request("a", async () =>
            {
                await using (var db = await pool.CreateDbContextAsync()) await db.Cards.CountAsync();
                using (ExecutionContext.SuppressFlow())
                    other = Task.Run(async () =>
                    {
                        await using var db = await pool.CreateDbContextAsync(); // The same context and connection objects.
                        return await db.Database.ExecuteSqlRawAsync("SELECT pg_sleep(3)");
                    });
                await Task.Delay(2500);
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        await other!;
    }

    [Fact]
    public async Task A_crash_leaves_a_pooled_context_of_others_alone()
    {
        var pool = shop.Pool(size: 1);
        var report = await Explorer.SearchAsync(shop.Connection, new() { Crashes = 1 }, world =>
        {
            world.Request("a", async () =>
            {
                await using (var db = await pool.CreateDbContextAsync()) await db.Cards.CountAsync();
                await World.StepAsync("after", "x");
                return "ok";
            });
            world.Request("b", async () =>
            {
                await World.StepAsync("before", "x");
                await using var db = await pool.CreateDbContextAsync();
                await using var transaction = await db.Database.BeginTransactionAsync();
                await db.Orders.CountAsync();
                await transaction.CommitAsync();
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult(world.Results.Values.FirstOrDefault(r => r.StartsWith("threw", StringComparison.Ordinal))));
        });

        Assert.True(report.Holds, report.ToString());
        Assert.True(report.CrashRuns > 0);
    }

    [Fact]
    public async Task A_step_that_was_not_offered_again_is_a_divergence()
    {
        var run = 0;
        var report = await Explorer.SearchAsync(shop.Connection, new(), world =>
        {
            var first = run++ == 0;
            world.Request("a", async () => { await World.StepAsync("R", "x"); if (first) await World.StepAsync("P", "x"); return "ok"; });
            world.Request("b", async () => { await World.StepAsync("C", "x"); return "ok"; });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.True(report.Diverged > 0);
        Assert.False(report.Holds);
    }

    [Theory]
    [InlineData("SET LOCAL lock_timeout = '10s'", true)]
    [InlineData("SET LOCAL lock_timeout = '10s'", false)]
    [InlineData("SET LOCAL application_name = 'orders'", true)]
    [InlineData("-- select\nSET LOCAL application_name = 'orders'", true)]
    public async Task Settings_do_not_take_a_snapshot(string setting, bool reduce)
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Reduce = reduce }, async world =>
        {
            var card = await shop.CardAsync();
            world.Request("a", async () =>
            {
                await using var db = shop.Open();
                await using var transaction = await db.Database.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead);
                await db.Database.ExecuteSqlRawAsync(setting);
                await db.Orders.CountAsync();
                await db.Cards.Where(c => c.Id == card).ExecuteUpdateAsync(c => c.SetProperty(x => x.Balance, 1));
                await transaction.CommitAsync();
                return "ok";
            });
            world.Request("b", async () =>
            {
                await using var db = shop.Open();
                await db.Cards.Where(c => c.Id == card).ExecuteUpdateAsync(c => c.SetProperty(x => x.Balance, 2));
                return "ok";
            });
            return () => Task.FromResult(world.Results["a"] == "ok" ? null : "the snapshot was too old");
        });

        Assert.Equal(3, report.Break?.Reproduced);
    }

    [Theory]
    [InlineData(750)]
    [InlineData(Timeout.Infinite)]
    public async Task A_rule_cannot_outlive_the_search(int delay)
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(300) }, world =>
        {
            world.Request("a", async () => { await World.StepAsync("one", "x"); return "ok"; });
            return Task.FromResult<Rule>(async () => { await Task.Delay(delay); return null; });
        });

        Assert.False(report.Holds);
        Assert.True(report.Elapsed < TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task A_blocking_rule_cannot_pass_after_the_time()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(300) }, world =>
        {
            world.Request("a", async () => { await World.StepAsync("one", "x"); return "ok"; });
            return Task.FromResult<Rule>(() => { Thread.Sleep(800); return Task.FromResult<string?>(null); });
        });

        Assert.False(report.Holds);
    }

    [Fact]
    public async Task A_rule_can_stop_when_the_time_is_up()
    {
        var stopped = false;
        await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(300) }, world =>
        {
            world.Request("a", async () => { await World.StepAsync("one", "x"); return "ok"; });
            return Task.FromResult<Rule>(async () =>
            {
                try { await Task.Delay(Timeout.Infinite, world.TimeUp); }
                finally { stopped = true; }
                return null;
            });
        });

        Assert.True(stopped);
    }

    [Fact]
    public async Task There_can_be_no_time_limit()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.MaxValue }, world =>
        {
            world.Request("a", async () => { await World.StepAsync("one", "x"); return "ok"; });
            return Task.FromResult<Rule>(async () => { await Task.Delay(10); return null; });
        });

        Assert.True(report.Holds);
    }

    [Fact]
    public async Task A_crash_that_became_possible_is_a_divergence()
    {
        var run = 0;
        var report = await Explorer.SearchAsync(shop.Connection, new() { Crashes = 1 }, world =>
        {
            var fails = run++ == 0;
            world.Consumer("a", async delivery =>
            {
                if (delivery == 1) await World.StepAsync("X", "x");
                if (delivery == 1 && fails) throw new InvalidOperationException();
                await World.StepAsync("Y", "x");
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.True(report.Diverged > 0);
        Assert.False(report.Holds);
    }

    [Fact]
    public async Task Stopping_leaves_a_returned_raw_session_alone()
    {
        var one = new NpgsqlConnectionStringBuilder(shop.Connection) { MaxPoolSize = 1, ApplicationName = "raw" }.ConnectionString;
        Task<int>? other = null;
        await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(300) }, world =>
        {
            world.Request("a", async () =>
            {
                await using var connection = new NpgsqlConnection(one);
                await connection.OpenAsync();
                connection.StateChange += (_, _) =>
                {
                    // The session is in the pool already, but the engine hears about it later.
                    using (ExecutionContext.SuppressFlow()) other = Task.Run(Sleep);
                    Thread.Sleep(2400);
                };
                await using var command = new NpgsqlCommand("SELECT 1", connection);
                await World.SqlAsync(connection, "raw", () => command.ExecuteNonQueryAsync());
                await connection.CloseAsync();
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        await other!;

        async Task<int> Sleep()
        {
            await using var connection = new NpgsqlConnection(one);
            await connection.OpenAsync();
            await using var command = new NpgsqlCommand("SELECT pg_sleep(3)", connection);
            return await command.ExecuteNonQueryAsync();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_dispose_without_commit_is_a_step(bool reduce)
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Reduce = reduce }, async world =>
        {
            var card = await shop.CardAsync(balance: 0);
            world.Request("a", () => shop.PayAsync(card, locked: true)); // Returns early and never calls rollback.
            world.Request("b", async () =>
            {
                await using var db = shop.Open();
                return (await db.Cards.FromSql($"""SELECT * FROM "Cards" WHERE "Id" = {card} FOR UPDATE SKIP LOCKED""").ToListAsync()).Count == 1 ? "found" : "skipped";
            });
            return () => Task.FromResult(world.Results["b"] == "found" ? null : "b saw the lock of a refused payment");
        });

        Assert.Equal(3, report.Break?.Reproduced);
    }

    [Fact]
    public async Task A_dispose_long_after_the_commit_changes_nothing()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new(), async world =>
        {
            var card = await shop.CardAsync();
            async Task Charge()
            {
                await using var db = shop.Open();
                await using var transaction = await db.Database.BeginTransactionAsync();
                await db.Cards.Where(c => c.Id == card).ExecuteUpdateAsync(c => c.SetProperty(x => x.Balance, 0));
                await transaction.CommitAsync();
                await world.CallAsync("notify", () => Task.FromResult(0));
            }
            world.Request("a", async () =>
            {
                await Charge();
                await using var db = shop.Open();
                db.Add(new Order { Id = Guid.NewGuid(), CardId = card });
                await db.SaveChangesAsync();
                return "ok";
            });
            return async () => world.Results["a"] == "ok" && await shop.OrdersAsync(card) == 1 ? null : world.Results["a"];
        });

        report.EnsureHolds();
    }

    [Fact]
    public async Task A_crash_in_the_middle_of_reading_does_not_wait_for_the_rest()
    {
        const int first = 2_000_000;
        await using (var db = shop.Open(controlled: false))
            await db.Database.ExecuteSqlAsync($"INSERT INTO parents SELECT generate_series({first}, {first + 4999}) ON CONFLICT DO NOTHING");
        var report = await Explorer.SearchAsync(shop.Connection, new() { Crashes = 1, MaxTime = TimeSpan.FromSeconds(20) }, world =>
        {
            world.Request("a", async () =>
            {
                await using var db = shop.Open();
                await using var transaction = await db.Database.BeginTransactionAsync();
                await db.Database.ExecuteSqlAsync($"SELECT 1 FROM parents WHERE id = {first + 4999} FOR UPDATE");
                await transaction.CommitAsync();
                return "ok";
            });
            world.Request("b", async () =>
            {
                await using var db = shop.Open();
                await foreach (var _ in db.Database.SqlQuery<int>($"SELECT id AS \"Value\" FROM parents WHERE id >= {first} ORDER BY id FOR UPDATE").AsAsyncEnumerable())
                {
                    await world.CallAsync("send", () => Task.FromResult(0));
                    break;
                }
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.True(report.CrashRuns > 0, report.ToString());
        Assert.True(report.Holds, report.ToString());
    }

    [Fact]
    public async Task A_transaction_that_ends_unseen_is_an_error()
    {
        var steps = await StepInterceptor.CreateAsync(shop.Connection);
        var error = await Assert.ThrowsAsync<EngineException>(() => Explorer.SearchAsync(shop.Connection, new(), world =>
        {
            world.Request("a", async () =>
            {
                await using var db = new ShopContext(new DbContextOptionsBuilder<ShopContext>().UseNpgsql(shop.Connection).AddInterceptors(steps).Options);
                await using (await db.Database.BeginTransactionAsync()) await db.Cards.CountAsync();
                await db.Cards.CountAsync();
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        }));

        Assert.Contains("UseEveryOrder", error.Message);
    }

    [Fact]
    public async Task A_synchronous_dispose_without_commit_is_refused()
    {
        await Assert.ThrowsAsync<EngineException>(() => Explorer.SearchAsync(shop.Connection, new(), world =>
        {
            world.Request("a", async () =>
            {
                await using var db = shop.Open();
                using var transaction = await db.Database.BeginTransactionAsync();
                return (await db.Cards.CountAsync()).ToString();
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        }));
    }

    [Fact]
    public async Task The_search_takes_no_connection_from_the_pool()
    {
        var two = new NpgsqlConnectionStringBuilder(shop.Connection) { MaxPoolSize = 2, Timeout = 2, ApplicationName = "two" }.ConnectionString;
        var report = await Explorer.SearchAsync(two, new(), async world =>
        {
            var card = await shop.CardAsync();
            var read = 0;
            world.Request("a", async () => { await using var db = shop.Open(connection: two); read = (await db.Cards.SingleAsync(c => c.Id == card)).Balance; return "ok"; });
            world.Request("b", async () =>
            {
                await world.CallAsync("authorize", () => Task.FromResult(0));
                await using var db = shop.Open(connection: two);
                await db.Cards.Where(c => c.Id == card).ExecuteUpdateAsync(c => c.SetProperty(x => x.Balance, 7));
                return "ok";
            });
            return () => Task.FromResult(read == 7 ? "a read the new balance" : null);
        });

        Assert.Equal(3, report.Break?.Reproduced);
    }

    [Fact]
    public async Task Running_out_of_connections_is_an_error()
    {
        var one = new NpgsqlConnectionStringBuilder(shop.Connection) { MaxPoolSize = 1, Timeout = 1, ApplicationName = "small-pool" }.ConnectionString;
        var error = await Assert.ThrowsAsync<EngineException>(() => Explorer.SearchAsync(one, new(), world =>
        {
            async Task<string> Read() { await using var db = shop.Open(connection: one); return (await db.Cards.CountAsync()).ToString(); }
            world.Request("a", Read);
            world.Request("b", Read);
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        }));

        Assert.Contains("Pool Size", error.Message);
    }

    [Fact]
    public async Task Reading_rows_is_stopped_with_the_search()
    {
        const int first = 1_000_000;
        await using (var db = shop.Open(controlled: false))
            await db.Database.ExecuteSqlAsync($"INSERT INTO parents SELECT generate_series({first}, {first + 4999}) ON CONFLICT DO NOTHING");
        await using var holder = new NpgsqlConnection(shop.Connection);
        await holder.OpenAsync();
        await using var transaction = await holder.BeginTransactionAsync();
        await using (var hold = new NpgsqlCommand($"SELECT 1 FROM parents WHERE id = {first + 4999} FOR UPDATE", holder)) await hold.ExecuteNonQueryAsync();

        var rows = 0;
        var report = await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(800) }, world =>
        {
            world.Request("a", async () =>
            {
                await using var db = shop.Open();
                await foreach (var _ in db.Database.SqlQuery<int>($"SELECT id AS \"Value\" FROM parents WHERE id >= {first} ORDER BY id FOR UPDATE").AsAsyncEnumerable()) rows++;
                return "ok";
            });
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.InRange(rows, 1, 4999);
        Assert.False(report.Holds);
        Assert.True(report.Elapsed < TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task The_setup_is_stopped_with_the_search()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { MaxTime = TimeSpan.FromMilliseconds(400) }, async world =>
        {
            await using var db = shop.Open(controlled: false);
            await db.Database.ExecuteSqlRawAsync("SELECT pg_sleep(10)", world.TimeUp);
            return () => Task.FromResult<string?>(null);
        });

        Assert.False(report.Holds);
        Assert.True(report.Elapsed < TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task Every_allowed_crash_is_followed_by_a_delivery()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { Crashes = 5 }, world =>
        {
            world.Consumer("a", async delivery => { await World.StepAsync("work", "x"); return delivery.ToString(); }, maxDeliveries: 1);
            return Task.FromResult<Rule>(() => Task.FromResult<string?>(null));
        });

        Assert.True(report.Holds);
        Assert.Equal(["a=1", "a=2", "a=3", "a=4", "a=5", "a=6"], report.Outcomes.Keys.Order());
    }
}
