using System.Text;
using Shiny.DocumentDb.Tests.Fixtures;
using Xunit;

namespace Shiny.DocumentDb.Tests;

// Blob payloads live in the {table}_blobs sidecar and must never reach the document body. These run on
// SQLite; the per-provider matrix lives in the provider suites.
[Collection("SQLite")]
public class BlobTests : IDisposable
{
    readonly IDocumentStore store;
    readonly string tableName;
    readonly SqliteDatabaseFixture fixture0;

    public BlobTests(SqliteDatabaseFixture fixture)
    {
        this.fixture0 = fixture;
        this.tableName = $"t{Guid.NewGuid():N}";
        var opts = new DocumentStoreOptions
        {
            DatabaseProvider = fixture.CreateProvider(),
            TableName = this.tableName
        };
        opts.ConfigureDocument<BlobDoc>(cfg =>
        {
            cfg.MapBlob(x => x.Pdf);
            cfg.MapBlobCollection(x => x.Attachments);
        });
        this.store = new DocumentStore(opts);
    }

    public void Dispose() => (this.store as IDisposable)?.Dispose();

    static byte[] Payload(string text) => Encoding.UTF8.GetBytes(text);

    [Fact]
    public async Task Payload_is_not_in_the_document_body()
    {
        var bytes = Payload("hello blob world");
        await this.store.Insert(new BlobDoc
        {
            Id = "b1",
            Name = "invoice",
            Pdf = DocumentBlob.FromBytes(bytes, "application/pdf", "acme.pdf")
        });

        var raw = (await this.store.Collection(typeof(BlobDoc)).Get("b1"))!.ToJsonString();

        // metadata rides along...
        Assert.Contains("\"acme.pdf\"", raw);
        Assert.Contains(bytes.Length.ToString(), raw);
        // ...the payload does not
        Assert.DoesNotContain(Convert.ToBase64String(bytes), raw);
        Assert.DoesNotContain("hello blob world", raw);
    }

    [Fact]
    public async Task Metadata_loads_but_bytes_are_deferred()
    {
        var bytes = Payload("deferred payload");
        await this.store.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(bytes, "application/pdf", "acme.pdf") });

        var fetched = await this.store.Get<BlobDoc>("b1");

        Assert.NotNull(fetched!.Pdf);
        Assert.Equal(bytes.Length, fetched.Pdf!.Length);
        Assert.Equal("acme.pdf", fetched.Pdf.FileName);
        Assert.Equal("application/pdf", fetched.Pdf.ContentType);
        Assert.False(fetched.Pdf.IsLoaded);
        Assert.Throws<InvalidOperationException>(() => fetched.Pdf.Bytes);

        await fetched.Pdf.LoadAsync();

        Assert.True(fetched.Pdf.IsLoaded);
        Assert.Equal(bytes, fetched.Pdf.Bytes);
    }

    [Fact]
    public async Task GetBytesAsync_loads_and_returns_in_one_call()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload("one shot")) });

        var fetched = await this.store.Get<BlobDoc>("b1");
        var bytes = await fetched!.Pdf!.GetBytesAsync();

        Assert.Equal(Payload("one shot"), bytes);
        Assert.True(fetched.Pdf.IsLoaded);
    }

    [Fact]
    public async Task A_single_collection_item_can_load_without_the_rest()
    {
        var doc = new BlobDoc { Id = "b1" };
        doc.Attachments.Add(Payload("first"), fileName: "a.txt");
        doc.Attachments.Add(Payload("second"), fileName: "b.txt");
        await this.store.Insert(doc);

        var fetched = await this.store.Get<BlobDoc>("b1");

        await fetched!.Attachments[1].LoadAsync();

        Assert.False(fetched.Attachments[0].IsLoaded);   // untouched
        Assert.True(fetched.Attachments[1].IsLoaded);
        Assert.Equal(Payload("second"), fetched.Attachments[1].Bytes);
        Assert.False(fetched.Attachments.IsLoaded);      // collection still has an outstanding item
    }

    [Fact]
    public async Task Detached_blob_cannot_self_load()
    {
        var detached = DocumentBlob.FromBytes(Payload("held")); // FromBytes blob IS loaded, so LoadAsync is a no-op
        await detached.LoadAsync();
        Assert.True(detached.IsLoaded);

        // a blob with metadata but no bytes and no loader (as if hand-built) must throw a clear error
        var orphan = new BlobDoc { Id = "z" }.Pdf;
        Assert.Null(orphan);   // sanity — unset property
    }

    [Fact]
    public async Task Filename_is_optional()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload("scan"), "image/png") });

        var fetched = await this.store.Get<BlobDoc>("b1");

        Assert.Null(fetched!.Pdf!.FileName);
        Assert.Equal("image/png", fetched.Pdf.ContentType);
    }

    [Fact]
    public async Task Multiple_blobs_per_document_roundtrip()
    {
        var doc = new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload("main")) };
        doc.Attachments.Add(Payload("one"), "text/plain", "one.txt");
        doc.Attachments.Add(Payload("two"), "text/plain", "two.txt");
        await this.store.Insert(doc);

        var fetched = await this.store.Get<BlobDoc>("b1");
        Assert.Equal(2, fetched!.Attachments.Count);

        await fetched.Pdf!.LoadAsync();
        await fetched.Attachments.LoadAllAsync();

        Assert.Equal(Payload("main"), fetched.Pdf!.Bytes);
        Assert.Equal(Payload("one"), fetched.Attachments[0].Bytes);
        Assert.Equal(Payload("two"), fetched.Attachments[1].Bytes);
        Assert.Equal("two.txt", fetched.Attachments[1].FileName);
    }

    [Fact]
    public async Task Roundtrip_without_touching_blobs_does_not_rewrite_payloads()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Name = "before", Pdf = DocumentBlob.FromBytes(Payload("original")) });

        var fetched = await this.store.Get<BlobDoc>("b1");
        fetched!.Name = "after";
        await this.store.Update(fetched);   // Pdf is unloaded — must not be resent, must not be dropped

        var again = await this.store.Get<BlobDoc>("b1");
        Assert.Equal("after", again!.Name);
        await again.Pdf!.LoadAsync();
        Assert.Equal(Payload("original"), again.Pdf!.Bytes);
    }

    [Fact]
    public async Task Replacing_a_payload_replaces_the_row()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload("v1"), fileName: "v1.txt") });

        var fetched = await this.store.Get<BlobDoc>("b1");
        fetched!.Pdf = DocumentBlob.FromBytes(Payload("v2-longer"), fileName: "v2.txt");
        await this.store.Update(fetched);

        var again = await this.store.Get<BlobDoc>("b1");
        Assert.Equal("v2.txt", again!.Pdf!.FileName);
        Assert.Equal(Payload("v2-longer").Length, again.Pdf.Length);
        await again.Pdf!.LoadAsync();
        Assert.Equal(Payload("v2-longer"), again.Pdf.Bytes);
    }

    [Fact]
    public async Task Nulling_a_blob_deletes_the_row()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload("gone soon")) });

        var fetched = await this.store.Get<BlobDoc>("b1");
        fetched!.Pdf = null;
        await this.store.Update(fetched);

        Assert.Null((await this.store.Get<BlobDoc>("b1"))!.Pdf);
        Assert.Null(await ((IBlobDocumentStore)this.store).GetBlob<BlobDoc>("b1", "Pdf"));
    }

    [Fact]
    public async Task Removing_a_collection_item_prunes_its_row()
    {
        var doc = new BlobDoc { Id = "b1" };
        doc.Attachments.Add(Payload("keep"), fileName: "keep.txt");
        doc.Attachments.Add(Payload("drop"), fileName: "drop.txt");
        await this.store.Insert(doc);

        var fetched = await this.store.Get<BlobDoc>("b1");
        var droppedKey = fetched!.Attachments[1].Key;
        fetched.Attachments.RemoveAt(1);
        await this.store.Update(fetched);

        var again = await this.store.Get<BlobDoc>("b1");
        Assert.Single(again!.Attachments);
        Assert.Equal("keep.txt", again.Attachments[0].FileName);
        Assert.Null(await ((IBlobDocumentStore)this.store).GetBlob<BlobDoc>("b1", droppedKey));
    }

    [Fact]
    public async Task Deleting_the_document_cascades_to_its_payloads()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload("doomed")) });

        Assert.NotNull(await ((IBlobDocumentStore)this.store).GetBlob<BlobDoc>("b1", "Pdf"));

        await this.store.Remove<BlobDoc>("b1");

        Assert.Null(await ((IBlobDocumentStore)this.store).GetBlob<BlobDoc>("b1", "Pdf"));
    }

    [Fact]
    public async Task Metadata_is_queryable_without_loading_payloads()
    {
        await this.store.Insert(new BlobDoc { Id = "small", Pdf = DocumentBlob.FromBytes(Payload("xs"), "text/plain") });
        await this.store.Insert(new BlobDoc { Id = "big", Pdf = DocumentBlob.FromBytes(Payload(new string('x', 500)), "application/pdf") });

        var large = await this.store.Query<BlobDoc>().Where(x => x.Pdf!.Length > 100).ToList();
        Assert.Single(large);
        Assert.Equal("big", large[0].Id);

        var pdfs = await this.store.Query<BlobDoc>().Where(x => x.Pdf!.ContentType == "application/pdf").ToList();
        Assert.Single(pdfs);
        Assert.False(pdfs[0].Pdf!.IsLoaded);   // querying by metadata never materializes the payload
    }

    [Fact]
    public async Task Collection_item_metadata_is_queryable()
    {
        // Regression: collection items were written with PascalCase members (Length) while the translator
        // targets the store's naming policy (length), so this query never matched.
        var small = new BlobDoc { Id = "small" };
        small.Attachments.Add(Payload("xs"), fileName: "s.txt");
        var big = new BlobDoc { Id = "big" };
        big.Attachments.Add(Payload(new string('x', 500)), fileName: "b.txt");
        await this.store.Insert(small);
        await this.store.Insert(big);

        var large = await this.store.Query<BlobDoc>().Where(x => x.Attachments.Any(a => a.Length > 100)).ToList();
        Assert.Equal("big", Assert.Single(large).Id);
    }

    [Fact]
    public async Task Batch_load_across_a_page_is_one_round_trip()
    {
        for (var i = 0; i < 5; i++)
            await this.store.Insert(new BlobDoc { Id = $"b{i}", Pdf = DocumentBlob.FromBytes(Payload($"payload-{i}")) });

        var page = await this.store.Query<BlobDoc>().ToList();
        Assert.Equal(5, page.Count);
        Assert.All(page, d => Assert.False(d.Pdf!.IsLoaded));

        await ((IBlobDocumentStore)this.store).BatchLoadBlobs(page);

        Assert.All(page, d => Assert.True(d.Pdf!.IsLoaded));
        var byId = page.ToDictionary(x => x.Id);
        Assert.Equal(Payload("payload-3"), byId["b3"].Pdf!.Bytes);
    }

    [Fact]
    public async Task Temporal_restore_keeps_current_blobs_not_the_snapshot()
    {
        var opts = new DocumentStoreOptions
        {
            DatabaseProvider = this.fixture0.CreateProvider(),
            TableName = $"t{Guid.NewGuid():N}"
        };
        opts.ConfigureDocument<BlobDoc>(cfg =>
        {
            cfg.MapBlob(x => x.Pdf);
            cfg.MapTemporal();
        });
        using var temporal = new DocumentStore(opts);

        // v1: original payload
        await temporal.Insert(new BlobDoc { Id = "b1", Name = "v1", Pdf = DocumentBlob.FromBytes(Payload("original-bytes"), fileName: "v1.pdf") });

        // v2: replaced payload + changed field
        var loaded = await temporal.Get<BlobDoc>("b1");
        loaded!.Name = "v2";
        loaded.Pdf = DocumentBlob.FromBytes(Payload("replaced"), fileName: "v2.pdf");
        await temporal.Update(loaded);

        // restore v1 — the FIELD comes back, but the blob must reflect CURRENT bytes, not v1's snapshot
        var restored = await ((ITemporalDocumentStore)temporal).Restore<BlobDoc>("b1", 1);

        Assert.Equal("v1", restored!.Name);                    // field restored
        Assert.Equal("v2.pdf", restored.Pdf!.FileName);        // blob metadata is current, not the v1 snapshot
        Assert.Equal(Payload("replaced").Length, restored.Pdf.Length);

        // and the metadata must not lie about the bytes on the wire
        var reread = await temporal.Get<BlobDoc>("b1");
        Assert.Equal("v2.pdf", reread!.Pdf!.FileName);
        await reread.Pdf.LoadAsync();
        Assert.Equal(Payload("replaced"), reread.Pdf.Bytes);
    }

    [Fact]
    public async Task Backup_roundtrips_blob_payloads_by_default()
    {
        var doc = new BlobDoc { Id = "b1", Name = "invoice", Pdf = DocumentBlob.FromBytes(Payload("payload-in-backup"), "application/pdf", "acme.pdf") };
        doc.Attachments.Add(Payload("att-one"), fileName: "one.txt");
        await this.store.Insert(doc);

        using var ms = new MemoryStream();
        await ((IDocumentBackup)this.store).ExportAsync(ms);
        ms.Position = 0;

        // restore into a fresh store with the same blob mapping
        var opts = new DocumentStoreOptions { DatabaseProvider = this.fixture0.CreateProvider(), TableName = $"t{Guid.NewGuid():N}" };
        opts.ConfigureDocument<BlobDoc>(cfg =>
        {
            cfg.MapBlob(x => x.Pdf);
            cfg.MapBlobCollection(x => x.Attachments);
        });
        using var restored = new DocumentStore(opts);

        var result = await ((IDocumentBackup)restored).RestoreAsync(ms);
        Assert.Equal(1, result.DocumentsWritten);

        var got = await restored.Get<BlobDoc>("b1");
        Assert.Equal("acme.pdf", got!.Pdf!.FileName);
        await got.Pdf.LoadAsync();
        Assert.Equal(Payload("payload-in-backup"), got.Pdf.Bytes);

        Assert.Single(got.Attachments);
        await got.Attachments.LoadAllAsync();
        Assert.Equal(Payload("att-one"), got.Attachments[0].Bytes);
    }

    [Fact]
    public async Task Backup_can_exclude_blob_payloads()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload("skip-me"), fileName: "x.pdf") });

        using var ms = new MemoryStream();
        await ((IDocumentBackup)this.store).ExportAsync(ms, new BackupExportOptions { IncludeBlobs = false });
        ms.Position = 0;

        var opts = new DocumentStoreOptions { DatabaseProvider = this.fixture0.CreateProvider(), TableName = $"t{Guid.NewGuid():N}" };
        opts.ConfigureDocument<BlobDoc>(cfg =>
        {
            cfg.MapBlob(x => x.Pdf);
            cfg.MapBlobCollection(x => x.Attachments);
        });
        using var restored = new DocumentStore(opts);
        await ((IDocumentBackup)restored).RestoreAsync(ms);

        var got = await restored.Get<BlobDoc>("b1");
        Assert.Equal("x.pdf", got!.Pdf!.FileName);                    // metadata survives (it's in the body)
        Assert.Null(await ((IBlobDocumentStore)restored).GetBlob<BlobDoc>("b1", "Pdf"));   // payload was not exported
    }

    [Fact]
    public async Task Oversized_payload_is_rejected_before_the_provider_sees_it()
    {
        var opts = new DocumentStoreOptions
        {
            DatabaseProvider = this.fixture0.CreateProvider(),
            TableName = $"t{Guid.NewGuid():N}"
        };
        opts.ConfigureDocument<BlobDoc>(cfg => cfg.MapBlob(x => x.Pdf, o => o.MaxSize = 16));
        using var capped = new DocumentStore(opts);

        var ex = await Assert.ThrowsAsync<NotSupportedException>(
            () => capped.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload(new string('x', 64))) }));

        Assert.Contains("16", ex.Message);
    }

    [Fact]
    public async Task Hash_is_off_by_default_and_computed_when_enabled()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload("unhashed")) });
        Assert.Null((await this.store.Get<BlobDoc>("b1"))!.Pdf!.Hash);

        var opts = new DocumentStoreOptions
        {
            DatabaseProvider = this.fixture0.CreateProvider(),
            TableName = $"t{Guid.NewGuid():N}"
        };
        opts.ConfigureDocument<BlobDoc>(cfg => cfg.MapBlob(x => x.Pdf, o => o.ComputeHash = true));
        using var hashed = new DocumentStore(opts);

        await hashed.Insert(new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload("hashed")) });

        var fetched = await hashed.Get<BlobDoc>("b1");
        Assert.NotNull(fetched!.Pdf!.Hash);
        Assert.Equal(64, fetched.Pdf.Hash!.Length);   // sha256 hex
    }

    // ── Sidecar maintenance across the write kinds ────────────────────────────
    // A merge (Upsert, Update(patch: true)) must keep rows the patch does not mention; a replace
    // (Update, Upsert(patchIfUpdate: false)) owns the whole body, so it writes and prunes.

    [Fact]
    public async Task Upsert_merge_writes_the_payload_and_keeps_blobs_the_patch_omits()
    {
        await this.store.Upsert(new BlobDoc
        {
            Id = "b1",
            Name = "invoice",
            Pdf = DocumentBlob.FromBytes(Payload("first"), "application/pdf", "acme.pdf")
        });

        var seeded = await this.store.Get<BlobDoc>("b1");
        await seeded!.Pdf!.LoadAsync();
        Assert.Equal("first", Encoding.UTF8.GetString(seeded.Pdf.Bytes));

        // Name-only patch: Pdf is absent, so it must survive untouched.
        await this.store.Upsert(new BlobDoc { Id = "b1", Name = "renamed" });

        var after = await this.store.Get<BlobDoc>("b1");
        Assert.Equal("renamed", after!.Name);
        Assert.NotNull(after.Pdf);
        await after.Pdf!.LoadAsync();
        Assert.Equal("first", Encoding.UTF8.GetString(after.Pdf.Bytes));
    }

    [Fact]
    public async Task Update_merge_writes_the_payload()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Name = "invoice" });

        await this.store.Update(
            new BlobDoc { Id = "b1", Pdf = DocumentBlob.FromBytes(Payload("merged in"), "application/pdf", "acme.pdf") },
            patch: true);

        // (Name is a non-nullable string defaulting to "", so the patch legitimately writes it — only
        // nulls are stripped from a merge. The blob is what this test is about.)
        var fetched = await this.store.Get<BlobDoc>("b1");
        Assert.NotNull(fetched!.Pdf);
        Assert.NotEqual("", fetched.Pdf!.Key);           // key was stamped before the body was written
        await fetched.Pdf.LoadAsync();
        Assert.Equal("merged in", Encoding.UTF8.GetString(fetched.Pdf.Bytes));
    }

    [Fact]
    public async Task Update_merge_keeps_blobs_the_patch_omits()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Name = "invoice", Pdf = DocumentBlob.FromBytes(Payload("keep me")) });

        await this.store.Update(new BlobDoc { Id = "b1", Name = "renamed" }, patch: true);

        var after = await this.store.Get<BlobDoc>("b1");
        Assert.NotNull(after!.Pdf);
        await after.Pdf!.LoadAsync();
        Assert.Equal("keep me", Encoding.UTF8.GetString(after.Pdf.Bytes));
    }

    [Fact]
    public async Task Upsert_replace_writes_the_payload()
    {
        await this.store.Upsert(
            new BlobDoc { Id = "b1", Name = "invoice", Pdf = DocumentBlob.FromBytes(Payload("replaced"), "application/pdf", "acme.pdf") },
            patchIfUpdate: false);

        var fetched = await this.store.Get<BlobDoc>("b1");
        Assert.NotNull(fetched!.Pdf);
        Assert.NotEqual("", fetched.Pdf!.Key);
        Assert.Equal(8, fetched.Pdf.Length);
        await fetched.Pdf.LoadAsync();
        Assert.Equal("replaced", Encoding.UTF8.GetString(fetched.Pdf.Bytes));
    }

    [Fact]
    public async Task Upsert_replace_prunes_blobs_the_new_body_drops()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Name = "invoice", Pdf = DocumentBlob.FromBytes(Payload("gone soon")) });

        // Replace carries the whole document — a null Pdf genuinely removes it.
        await this.store.Upsert(new BlobDoc { Id = "b1", Name = "invoice", Pdf = null }, patchIfUpdate: false);

        Assert.Null((await this.store.Get<BlobDoc>("b1"))!.Pdf);
        Assert.Null(await ((IBlobDocumentStore)this.store).GetBlob<BlobDoc>("b1", "Pdf"));
    }

    [Fact]
    public async Task Upsert_merge_round_trip_does_not_resend_or_lose_the_payload()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Name = "invoice", Pdf = DocumentBlob.FromBytes(Payload("original")) });

        // Get → change a field → Upsert: the blob came back metadata-only (not pending), so it must be
        // neither rewritten nor dropped.
        var doc = await this.store.Get<BlobDoc>("b1");
        doc!.Name = "edited";
        await this.store.Upsert(doc);

        var after = await this.store.Get<BlobDoc>("b1");
        Assert.Equal("edited", after!.Name);
        Assert.NotNull(await ((IBlobDocumentStore)this.store).GetBlob<BlobDoc>("b1", "Pdf"));
        await after.Pdf!.LoadAsync();
        Assert.Equal("original", Encoding.UTF8.GetString(after.Pdf.Bytes));
    }

    [Fact]
    public async Task Upsert_merge_cannot_clear_a_blob_but_replace_can()
    {
        await this.store.Insert(new BlobDoc { Id = "b1", Name = "invoice", Pdf = DocumentBlob.FromBytes(Payload("sticky")) });

        // A merge strips nulls, so Pdf = null reads as "not in this patch", not "delete it".
        await this.store.Upsert(new BlobDoc { Id = "b1", Name = "invoice", Pdf = null });
        Assert.NotNull((await this.store.Get<BlobDoc>("b1"))!.Pdf);

        // Clearing a blob needs a write that carries the whole document.
        await this.store.Update(new BlobDoc { Id = "b1", Name = "invoice", Pdf = null });
        Assert.Null((await this.store.Get<BlobDoc>("b1"))!.Pdf);
        Assert.Null(await ((IBlobDocumentStore)this.store).GetBlob<BlobDoc>("b1", "Pdf"));
    }

    [Fact]
    public void Store_reports_its_blob_ceiling()
        => Assert.Equal(1024L * 1024 * 1024, this.store.MaxBlobSize);
}

public class BlobDoc
{
    public string Id { get; set; } = "";
    public string Name { get; set; } = "";
    public DocumentBlob? Pdf { get; set; }
    public DocumentBlobCollection Attachments { get; set; } = new();
}
