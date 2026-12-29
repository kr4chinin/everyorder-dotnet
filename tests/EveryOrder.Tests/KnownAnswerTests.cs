using Microsoft.EntityFrameworkCore;
using Xunit.Abstractions;

namespace EveryOrder.Tests;

/// <summary>
/// Small programs with a known answer. Each one is searched twice: skipping equivalent orders and trying them all.
/// Both searches must see the same results, or the shortcut hides something.
/// </summary>
[Collection(ShopCollection.Name)]
public sealed class KnownAnswerTests(Shop shop, ITestOutputHelper output)
{
    [Fact]
    public Task Two_payments_can_both_read_the_old_balance() => Breaks(new(), async world =>
    {
        var card = await shop.CardAsync();
        world.Request("a", () => shop.PayAsync(card, locked: false));
        world.Request("b", () => shop.PayAsync(card, locked: false));
        return async () => await shop.OrdersAsync(card) <= 1 ? null : "one balance paid for two orders";
    });

    [Fact]
    public Task A_row_lock_fixes_it() => Holds(new(), async world =>
    {
        var card = await shop.CardAsync();
        world.Request("a", () => shop.PayAsync(card, locked: true));
        world.Request("b", () => shop.PayAsync(card, locked: true));
        return async () => await shop.OrdersAsync(card) == 1 ? null : "not exactly one order";
    });

    [Fact]
    public Task Opposite_lock_order_deadlocks() => Breaks(new(), async world =>
    {
        var (x, y) = (await shop.CardAsync(), await shop.CardAsync());
        async Task<string> Touch(Guid first, Guid second)
        {
            await using var db = shop.Open();
            await using var transaction = await db.Database.BeginTransactionAsync();
            await db.Database.ExecuteSqlAsync($"""UPDATE "Cards" SET "Balance" = "Balance" + 1 WHERE "Id" = {first}""");
            await db.Database.ExecuteSqlAsync($"""UPDATE "Cards" SET "Balance" = "Balance" + 1 WHERE "Id" = {second}""");
            await transaction.CommitAsync();
            return "ok";
        }
        world.Request("a", () => Touch(x, y));
        world.Request("b", () => Touch(y, x));
        return () => Task.FromResult(world.Results.Values.All(r => r == "ok") ? null : "deadlock");
    }, compare: false); // Postgres can pick another victim on a busy machine, and then the full search is not complete.

    [Fact]
    public Task A_crash_before_the_ack_pays_twice() => Breaks(new() { Crashes = 1 }, async world =>
    {
        var card = await shop.CardAsync(1000);
        world.Consumer("pay", _ => shop.PayAsync(card, locked: true));
        return async () => await shop.OrdersAsync(card) == 1 ? null : "the redelivered message paid again";
    });

    [Fact]
    public Task A_handler_that_checks_first_survives_crashes() => Holds(new() { Crashes = 2 }, async world =>
    {
        var card = await shop.CardAsync(1000);
        world.Consumer("pay", async _ =>
        {
            await using var db = shop.Open();
            await using var transaction = await db.Database.BeginTransactionAsync();
            await db.Cards.FromSql($"""SELECT * FROM "Cards" WHERE "Id" = {card} FOR UPDATE""").SingleAsync();
            if (await db.Orders.AnyAsync(o => o.CardId == card)) return "already";
            db.Add(new Order { Id = Guid.NewGuid(), CardId = card });
            await db.SaveChangesAsync();
            await transaction.CommitAsync();
            return "paid";
        });
        return async () => await shop.OrdersAsync(card) == 1 ? null : "not exactly one order";
    });

    [Fact]
    public Task A_lost_answer_and_a_blind_retry_charge_twice() => Breaks(new() { Faults = 1, LateCalls = false }, world =>
    {
        var charged = 0;
        world.Consumer("charge", async _ => { await world.CallAsync("bank", () => Task.FromResult(++charged)); return "ok"; });
        return Task.FromResult<Rule>(() => Task.FromResult(charged == 1 ? null : $"charged {charged} times"));
    });

    [Fact]
    public Task A_late_call_lands_after_the_cancel() => Breaks(new() { Faults = 1 }, world =>
    {
        var attached = false;
        world.Request("attach", async () =>
        {
            try { await world.CallAsync("attach", () => Task.FromResult(attached = true)); return "ok"; }
            catch (TimeoutException) { await world.CallAsync("release", () => Task.FromResult(attached = false), canFail: false); return "released"; }
        });
        return Task.FromResult<Rule>(() => Task.FromResult(world.Results["attach"] == "released" && attached ? "still attached after the release" : null));
    });

    [Fact]
    public Task An_expired_lease_has_two_owners() => Breaks(new(), async world =>
    {
        var card = await shop.CardAsync();
        async Task<string> Work()
        {
            await using var db = shop.Open();
            await using (var transaction = await db.Database.BeginTransactionAsync())
            {
                var row = await db.Cards.FromSql($"""SELECT * FROM "Cards" WHERE "Id" = {card} FOR UPDATE""").SingleAsync();
                if (row.LeaseUntil > world.Clock.GetUtcNow()) return "busy";
                row.LeaseUntil = world.Clock.GetUtcNow().AddMinutes(1);
                await db.SaveChangesAsync();
                await transaction.CommitAsync();
            }
            db.Add(new Order { Id = Guid.NewGuid(), CardId = card });
            await db.SaveChangesAsync();
            return "worked";
        }
        world.Time("clock", TimeSpan.FromMinutes(2));
        world.Request("a", Work);
        world.Request("b", Work);
        return async () => await shop.OrdersAsync(card) <= 1 ? null : "both owners of the lease did the work";
    });

    [Fact]
    public Task Sequence_order_is_visible() => Breaks(new(), world =>
    {
        async Task<string> Next()
        {
            await using var db = shop.Open();
            return (await db.Database.SqlQueryRaw<long>("SELECT nextval('receipt_numbers') AS \"Value\"").ToListAsync())[0].ToString("D12");
        }
        var numbers = new string[2];
        world.Request("a", async () => { numbers[0] = await Next(); return "ok"; });
        world.Request("b", async () => { numbers[1] = await Next(); return "ok"; });
        return Task.FromResult<Rule>(() => Task.FromResult(string.CompareOrdinal(numbers[0], numbers[1]) < 0 ? null : "b got its number first"));
    });

    [Fact]
    public async Task Forgetting_the_interceptor_is_not_a_pass()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new(), async world =>
        {
            var card = await shop.CardAsync();
            world.Request("a", () => shop.PayAsync(card, locked: true));
            world.Request("b", async () => { await shop.OrdersAsync(card); return "ok"; });
            return () => Task.FromResult<string?>(null);
        });

        Assert.Equal(["b"], report.WithoutSteps);
        Assert.False(report.Holds);
        Assert.Throws<OrderException>(() => report.EnsureHolds(allowUnfinished: true));
    }

    [Fact]
    public async Task Running_out_of_time_is_not_a_pass()
    {
        var report = await Explorer.SearchAsync(shop.Connection, new() { MaxRuns = 1 }, async world =>
        {
            var card = await shop.CardAsync();
            world.Request("a", () => shop.PayAsync(card, locked: true));
            world.Request("b", () => shop.PayAsync(card, locked: true));
            return () => Task.FromResult<string?>(null);
        });

        Assert.Throws<OrderException>(() => report.EnsureHolds());
        report.EnsureHolds(allowUnfinished: true);
    }

    private async Task Breaks(SearchOptions options, Scenario scenario, bool compare = true)
    {
        var report = await Explorer.SearchAsync(shop.Connection, options, scenario);
        output.WriteLine(report.ToString());
        Assert.Equal(3, report.Break?.Reproduced);
        if (compare) await SameResultsWithoutReduction(options, scenario);
    }

    private async Task Holds(SearchOptions options, Scenario scenario)
    {
        var report = await Explorer.SearchAsync(shop.Connection, options, scenario);
        output.WriteLine(report.ToString());
        report.EnsureHolds();
        await SameResultsWithoutReduction(options, scenario);
    }

    private async Task SameResultsWithoutReduction(SearchOptions options, Scenario scenario)
    {
        async Task<(Report Report, SortedSet<string> Results)> All(bool reduce)
        {
            var results = new SortedSet<string>(StringComparer.Ordinal);
            var report = await Explorer.SearchAsync(shop.Connection, options with { Reduce = reduce, MaxTime = TimeSpan.FromMinutes(4) }, async world =>
            {
                var rule = await scenario(world);
                return async () =>
                {
                    var broken = await rule();
                    results.Add(string.Join(" | ", world.Results.Select(r => $"{r.Key}={r.Value}")) + " => " + (broken ?? "ok"));
                    return null;
                };
            });
            return (report, results);
        }

        var reduced = await All(reduce: true);
        var full = await All(reduce: false);
        output.WriteLine($"orders: {reduced.Report.FullRuns} instead of {full.Report.FullRuns}");
        Assert.True(reduced.Report.Holds, reduced.Report.ToString());
        Assert.True(full.Report.Holds, full.Report.ToString());
        Assert.Equal(full.Results, reduced.Results);
    }
}
