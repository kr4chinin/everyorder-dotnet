namespace EveryOrder.Tests;

/// <summary>A missed table would let the search skip a real order, so unclear SQL must touch everything.</summary>
[Collection(ShopCollection.Name)]
public sealed class CatalogTests(Shop shop)
{
    [Theory]
    [InlineData("SELECT * FROM parents", "public.parents", "")]
    [InlineData("SELECT * FROM public.\"parents\" p", "public.parents", "")]
    [InlineData("SELECT * FROM parents FOR UPDATE", "", "public.parents")]
    [InlineData("INSERT INTO children VALUES (1, 1)", "public.parents", "public.children")]
    [InlineData("DELETE FROM parents", "", "public.parents,public.children,public.renamed,public.audited,*")]
    [InlineData("SELECT nextval('receipt_numbers')", "", "public.receipt_numbers")]
    [InlineData("SELECT pg_advisory_xact_lock(1)", "", "advisory locks")]
    [InlineData("INSERT INTO events_today VALUES (1)", "", "public.events")]
    [InlineData("INSERT INTO audited VALUES (1, 1)", "public.renamed", "public.audited,*")]
    [InlineData("SELECT nextval('receipt_' || @p0) FROM parents", "public.parents", "*")]
    [InlineData("SELECT nextval(@p0) FROM parents", "public.parents", "*")]
    [InlineData("SELECT nextval('receipt_numbers'::regclass) FROM parents", "", "public.parents,public.receipt_numbers")]
    [InlineData("INSERT INTO cats DEFAULT VALUES", "", "public.cats,public.shared_ids")]
    [InlineData("INSERT INTO dogs DEFAULT VALUES", "", "public.dogs,public.shared_ids")]
    [InlineData("INSERT INTO invoices DEFAULT VALUES", "", "public.invoices,public.invoices_id_seq")]
    [InlineData("INSERT INTO receipts DEFAULT VALUES", "", "public.receipts,public.invoices_id_seq")]
    [InlineData("INSERT INTO late_names DEFAULT VALUES", "", "public.late_names,*")]
    [InlineData("DELETE FROM stores", "", "public.stores,public.expenses,public.shared_ids")]
    [InlineData("INSERT INTO checked VALUES (1)", "", "public.checked,*")]
    [InlineData("SELECT pg_notify('a', 'b')", "", "*")]
    public async Task Finds_what_a_query_touches(string sql, string reads, string writes)
    {
        var footprint = (await Catalog.LoadAsync(shop.Connection, default)).Touches(sql);

        foreach (var name in Split(reads)) Assert.Contains(name, footprint.Reads.Union(footprint.Writes));
        foreach (var name in Split(writes)) Assert.Contains(name, footprint.Writes);
        if (!writes.Contains('*')) Assert.DoesNotContain(Catalog.Everything, footprint.Writes);
    }

    private static string[] Split(string names) => names.Split(',', StringSplitOptions.RemoveEmptyEntries);
}
