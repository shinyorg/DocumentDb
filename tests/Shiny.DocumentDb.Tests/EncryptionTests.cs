using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Shiny.DocumentDb.Sqlite;
using Xunit;

namespace Shiny.DocumentDb.Tests;

// Field-level encryption is a serialization-level transform, so these run on SQLite: what they assert (envelope in
// the stored JSON, plaintext on materialization, predicate rewriting) is provider-independent by construction.
// The mapping registry is keyed by document type process-wide, so each scenario gets its own type.
public class EncryptionTests
{
    public class Patient
    {
        public string Id { get; set; } = "";
        public string Name { get; set; } = "";
        public string? Ssn { get; set; }
    }

    public class Member
    {
        public string Id { get; set; } = "";
        public string? Email { get; set; }
        public string Region { get; set; } = "";
    }

    public class Reading
    {
        public string Id { get; set; } = "";
        public int? Score { get; set; }
        public DateTime Taken { get; set; }
        public Guid Device { get; set; }
        public decimal Amount { get; set; }
    }

    public class LegacyDoc
    {
        public string Id { get; set; } = "";
        public string? Secret { get; set; }
    }

    public class Rotated
    {
        public string Id { get; set; } = "";
        public string? Secret { get; set; }
    }

    public class Unsupported
    {
        public string Id { get; set; } = "";
        public string[] Tags { get; set; } = [];
    }

    public class Vault
    {
        public string Id { get; set; } = "";
        public string? Secret { get; set; }
    }

    public class Subscriber
    {
        public string Id { get; set; } = "";
        public string? Email { get; set; }
        public string Region { get; set; } = "";
    }

    public class MemberRegion
    {
        public string Region { get; set; } = "";
    }

    public class RegionCount
    {
        public string Region { get; set; } = "";
        public int Count { get; set; }
    }

    static readonly byte[] Key1 = AesGcmDocumentEncryptor.GenerateKey();
    static readonly byte[] Key2 = AesGcmDocumentEncryptor.GenerateKey();
    static readonly IDocumentEncryptor Encryptor = new AesGcmDocumentEncryptor("k1", Key1);

    static JsonTypeInfo<T> TypeInfo<T>() => (JsonTypeInfo<T>)JsonSerializerOptions.Web.GetTypeInfo(typeof(T));

    static DocumentStore CreateStore(Action<DocumentStoreOptions> configure, string? connectionString = null)
    {
        var opts = new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider(connectionString ?? "Data Source=:memory:"),
            TableName = $"t{Guid.NewGuid():N}"
        };
        configure(opts);
        return new DocumentStore(opts);
    }

    // The raw stored JSON, read through the schema-free lane so nothing deserializes (and so nothing decrypts).
    static async Task<string?> RawField(IDocumentStore store, Type documentType, string field)
    {
        var raw = await store.Collection(documentType).Query().ToList();
        return raw[0][field]?.GetValue<string>();
    }

    [Fact]
    public async Task Randomized_StoresCiphertext_AndReadsBackPlaintext()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Patient>(cfg => cfg.MapProperty(x => x.Ssn, p => p.Encrypt()));
        });

        await store.Insert(new Patient { Id = "p1", Name = "Alice", Ssn = "123-45-6789" });

        var stored = await RawField(store, typeof(Patient), "ssn");
        Assert.StartsWith("enc:1:k1:", stored);
        Assert.DoesNotContain("123-45-6789", stored);

        // The unmapped property is untouched.
        Assert.Equal("Alice", await RawField(store, typeof(Patient), "name"));

        var loaded = await store.Get<Patient>("p1");
        Assert.Equal("123-45-6789", loaded!.Ssn);
    }

    [Fact]
    public async Task Randomized_ProducesDifferentCiphertextPerWrite_AndRejectsEqualityFilters()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Patient>(cfg => cfg.MapProperty(x => x.Ssn, p => p.Encrypt()));
        });

        await store.Insert(new Patient { Id = "a", Name = "A", Ssn = "same" });
        await store.Insert(new Patient { Id = "b", Name = "B", Ssn = "same" });

        var raw = await store.Collection(typeof(Patient)).Query().OrderBy("id").ToList();
        Assert.NotEqual(raw[0]["ssn"]!.GetValue<string>(), raw[1]["ssn"]!.GetValue<string>());

        var ex = await Assert.ThrowsAsync<NotSupportedException>(() => store.Query<Patient>().Where(x => x.Ssn == "same").ToList());
        Assert.Contains("Deterministic", ex.Message);
    }

    [Fact]
    public async Task Deterministic_IsQueryableByEquality()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Member>(cfg => cfg.MapProperty(x => x.Email, p => p.Encrypt(EncryptionMode.Deterministic)));
        });

        await store.Insert(new Member { Id = "m1", Email = "a@x.com", Region = "eu" });
        await store.Insert(new Member { Id = "m2", Email = "a@x.com", Region = "us" });
        await store.Insert(new Member { Id = "m3", Email = "b@x.com", Region = "eu" });

        var raw = await store.Collection(typeof(Member)).Query().OrderBy("id").ToList();
        Assert.Equal(raw[0]["email"]!.GetValue<string>(), raw[1]["email"]!.GetValue<string>());
        Assert.NotEqual(raw[0]["email"]!.GetValue<string>(), raw[2]["email"]!.GetValue<string>());

        // Typed LINQ, the string grammar and a combined predicate all lower to the same rewritten expression.
        Assert.Equal(2, await store.Query<Member>().Where(x => x.Email == "a@x.com").Count());
        Assert.Equal(2, await store.Query<Member>().Where("Email == 'a@x.com'").Count());
        Assert.Equal(1, await store.Query<Member>().Where(x => x.Email == "a@x.com" && x.Region == "eu").Count());
        Assert.Equal(1, await store.Query<Member>().Where(x => x.Email != "a@x.com").Count());

        var single = await store.Query<Member>().First(x => x.Email == "b@x.com");
        Assert.Equal("m3", single.Id);
    }

    // A registered predicate rewriter (encryption) must see the bound values, so compiled filters and cached string
    // filters skip the reusable IR and go through the rewritten expression — still matching the ciphertext.
    static readonly CompiledFilter<Member, string> MemberEmailIs = CompiledFilter.Create((Member m, string email) => m.Email == email);

    [Fact]
    public async Task Deterministic_CompiledAndCachedStringFiltersCompareCiphertext()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Member>(cfg => cfg.MapProperty(x => x.Email, p => p.Encrypt(EncryptionMode.Deterministic)));
        });

        await store.Insert(new Member { Id = "m1", Email = "a@x.com", Region = "eu" });
        await store.Insert(new Member { Id = "m2", Email = "a@x.com", Region = "us" });
        await store.Insert(new Member { Id = "m3", Email = "b@x.com", Region = "eu" });

        Assert.Equal(2, await store.Query<Member>().Where(MemberEmailIs, "a@x.com").Count());
        Assert.Equal(1, await store.Query<Member>().Where(MemberEmailIs, "b@x.com").Count());

        foreach (var (email, expected) in new[] { ("a@x.com", 2), ("b@x.com", 1), ("c@x.com", 0) })
            Assert.Equal(expected, await store.Query<Member>().Where($"Email == {email}").Count());
    }

    [Fact]
    public async Task Deterministic_EqualitySurvivesProjectionAndGrouping()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Member>(cfg => cfg.MapProperty(x => x.Email, p => p.Encrypt(EncryptionMode.Deterministic)));
        });

        await store.Insert(new Member { Id = "m1", Email = "a@x.com", Region = "eu" });
        await store.Insert(new Member { Id = "m2", Email = "a@x.com", Region = "us" });
        await store.Insert(new Member { Id = "m3", Email = "b@x.com", Region = "eu" });

        // Each of these builds its WHERE somewhere other than a plain Query<T> terminal; every one of them has to
        // compare against the ciphertext, not the plaintext the caller wrote.
        var projected = await store.Query<Member>()
            .Where(x => x.Email == "a@x.com")
            .Select(x => new MemberRegion { Region = x.Region }, TypeInfo<MemberRegion>())
            .ToList();
        Assert.Equal(new[] { "eu", "us" }, projected.Select(x => x.Region).Order());

        var fields = await store.Query<Member>().Where(x => x.Email == "a@x.com").Project("region").ToList();
        Assert.Equal(2, fields.Count);

        var grouped = await store.Query<Member>()
            .Where(x => x.Email == "a@x.com")
            .GroupBy(x => x.Region)
            .Select(g => new RegionCount { Region = g.Key, Count = g.Count() }, TypeInfo<RegionCount>())
            .ToList();
        Assert.Equal(new[] { "eu", "us" }, grouped.Select(x => x.Region).Order());

        var groupedByName = await store.Query<Member>()
            .Where(x => x.Email == "a@x.com")
            .GroupBy("region")
            .Project("region, count() as count")
            .ToList();
        Assert.Equal(2, groupedByName.Count);
    }

    [Fact]
    public async Task Deterministic_NotifyOnChangeMatchesThePlaintextValue()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Member>(cfg => cfg.MapProperty(x => x.Email, p => p.Encrypt(EncryptionMode.Deterministic)));
        });

        // A change notification is tested against the materialized document, which holds plaintext - so the
        // predicate must not have been rewritten into ciphertext first.
        using var changes = new ChangeCollector<Member>(store.Query<Member>().Where(x => x.Email == "a@x.com").NotifyOnChange());
        await changes.Ready;

        await store.Insert(new Member { Id = "m1", Email = "b@x.com", Region = "eu" });
        await store.Insert(new Member { Id = "m2", Email = "a@x.com", Region = "eu" });

        await changes.WaitForCountAsync(1);
        await changes.SettleAsync();
        Assert.Equal("m2", Assert.Single(changes.Snapshot).Id);
    }

    [Fact]
    public async Task Deterministic_QueryFilterStillGuardsDirectWrites()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Subscriber>(cfg =>
            {
                cfg.MapProperty(x => x.Email, p => p.Encrypt(EncryptionMode.Deterministic));
                cfg.AddQueryFilter("not-blocked", x => x.Email != "blocked@x.com");
            });
        });

        await store.Insert(new Subscriber { Id = "s1", Email = "blocked@x.com", Region = "eu" });
        await store.Insert(new Subscriber { Id = "s2", Email = "ok@x.com", Region = "eu" });

        // A direct write appends the type's query filters to its own WHERE instead of going through a query.
        Assert.False(await store.SetProperty<Subscriber>("s1", x => x.Region, "us"));
        Assert.True(await store.SetProperty<Subscriber>("s2", x => x.Region, "us"));
    }

    [Fact]
    public async Task Deterministic_RejectsAnythingThatIsNotEquality()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Member>(cfg => cfg.MapProperty(x => x.Email, p => p.Encrypt(EncryptionMode.Deterministic)));
        });

        await store.Insert(new Member { Id = "m1", Email = "a@x.com", Region = "eu" });

        await Assert.ThrowsAsync<NotSupportedException>(() => store.Query<Member>().Where(x => x.Email!.StartsWith("a")).ToList());
        await Assert.ThrowsAsync<NotSupportedException>(() => store.Query<Member>().Where(x => x.Email!.Contains("@")).ToList());
        await Assert.ThrowsAsync<NotSupportedException>(() =>
            store.Query<Member>().Where(x => String.Compare(x.Email, "b@x.com", StringComparison.Ordinal) < 0).ToList());
    }

    [Fact]
    public async Task NullValues_StayNullAndRemainQueryable()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Member>(cfg => cfg.MapProperty(x => x.Email, p => p.Encrypt(EncryptionMode.Deterministic)));
        });

        await store.Insert(new Member { Id = "m1", Email = null, Region = "eu" });
        await store.Insert(new Member { Id = "m2", Email = "a@x.com", Region = "eu" });

        var loaded = await store.Get<Member>("m1");
        Assert.Null(loaded!.Email);

        Assert.Equal(1, await store.Query<Member>().Where(x => x.Email == null).Count());
        Assert.Equal(1, await store.Query<Member>().Where(x => x.Email != null).Count());
    }

    [Fact]
    public async Task NonStringProperties_RoundTripUnderRandomizedEncryption()
    {
        var taken = new DateTime(2026, 8, 4, 10, 30, 15, 123, DateTimeKind.Utc);
        var device = Guid.NewGuid();

        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Reading>(cfg =>
            {
                cfg.MapProperty(x => x.Score, p => p.Encrypt());
                cfg.MapProperty(x => x.Taken, p => p.Encrypt());
                cfg.MapProperty(x => x.Device, p => p.Encrypt());
                cfg.MapProperty(x => x.Amount, p => p.Encrypt());
            });
        });

        await store.Insert(new Reading { Id = "r1", Score = 42, Taken = taken, Device = device, Amount = 19.99m });

        Assert.StartsWith("enc:", await RawField(store, typeof(Reading), "score"));
        Assert.StartsWith("enc:", await RawField(store, typeof(Reading), "taken"));

        var loaded = await store.Get<Reading>("r1");
        Assert.Equal(42, loaded!.Score);
        Assert.Equal(taken, loaded.Taken);
        Assert.Equal(device, loaded.Device);
        Assert.Equal(19.99m, loaded.Amount);
    }

    [Fact]
    public void Mapping_RejectsUnsupportedTypesAndNonStringDeterministic()
    {
        var ex = Assert.Throws<ArgumentException>(() => CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Unsupported>(cfg => cfg.MapProperty(x => x.Tags, p => p.Encrypt()));
        }));
        Assert.Contains("does not support", ex.Message);

        var deterministic = Assert.Throws<ArgumentException>(() => CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Reading>(cfg => cfg.MapProperty(x => x.Score, p => p.Encrypt(EncryptionMode.Deterministic)));
        }));
        Assert.Contains("string properties only", deterministic.Message);
    }

    [Fact]
    public async Task PreEncryptionDocuments_StillRead_AndRewrapConvertsThem()
    {
        var file = Path.Combine(Path.GetTempPath(), $"enc{Guid.NewGuid():N}.db");
        var connection = $"Data Source={file}";
        var table = $"t{Guid.NewGuid():N}";
        try
        {
            // Written by a store that has no encryption configured — plaintext on disk.
            var plainOptions = new DocumentStoreOptions
            {
                DatabaseProvider = new SqliteDatabaseProvider(connection),
                TableName = table
            };
            using (var plain = new DocumentStore(plainOptions))
                await plain.Insert(new LegacyDoc { Id = "l1", Secret = "old-value" });

            var encryptedOptions = new DocumentStoreOptions
            {
                DatabaseProvider = new SqliteDatabaseProvider(connection),
                TableName = table
            };
            encryptedOptions.UseEncryptor(Encryptor);
            encryptedOptions.ConfigureDocument<LegacyDoc>(cfg => cfg.MapProperty(x => x.Secret, p => p.Encrypt()));

            using var store = new DocumentStore(encryptedOptions);

            // The pre-encryption row still reads.
            Assert.Equal("old-value", (await store.Get<LegacyDoc>("l1"))!.Secret);

            var rewrapped = await store.RewrapAsync<LegacyDoc>();
            Assert.Equal(1, rewrapped);

            Assert.StartsWith("enc:", await RawField(store, typeof(LegacyDoc), "secret"));
            Assert.Equal("old-value", (await store.Get<LegacyDoc>("l1"))!.Secret);
        }
        finally
        {
            SqliteTestFiles.Delete(file);
        }
    }

    [Fact]
    public async Task KeyRotation_ReadsOldEnvelopes_AndRewrapMovesThemToTheNewKey()
    {
        var encryptor = new RotatingEncryptor(new AesGcmDocumentEncryptor("k1", Key1));

        using var store = CreateStore(o =>
        {
            o.UseEncryptor(encryptor);
            o.ConfigureDocument<Rotated>(cfg => cfg.MapProperty(x => x.Secret, p => p.Encrypt()));
        });

        await store.Insert(new Rotated { Id = "r1", Secret = "value" });
        Assert.StartsWith("enc:1:k1:", await RawField(store, typeof(Rotated), "secret"));

        // Add the new key alongside the old one and make it current — old documents must still read.
        encryptor.Inner = new AesGcmDocumentEncryptor("k2", new Dictionary<string, byte[]>
        {
            ["k1"] = Key1,
            ["k2"] = Key2
        });
        Assert.Equal("value", (await store.Get<Rotated>("r1"))!.Secret);

        await store.RewrapAsync<Rotated>();
        Assert.StartsWith("enc:1:k2:", await RawField(store, typeof(Rotated), "secret"));

        // Only now is retiring the old key safe.
        encryptor.Inner = new AesGcmDocumentEncryptor("k2", Key2);
        Assert.Equal("value", (await store.Get<Rotated>("r1"))!.Secret);
    }

    [Fact]
    public void TamperedEnvelope_ThrowsInsteadOfReturningGarbage()
    {
        var envelope = Encryptor.Encrypt("sensitive"u8, EncryptionMode.Randomized);
        var parts = envelope.Split(':', 4);
        var payload = Convert.FromBase64String(parts[3]);
        payload[^1] ^= 0xFF;
        var tampered = $"{parts[0]}:{parts[1]}:{parts[2]}:{Convert.ToBase64String(payload)}";

        // AES-GCM reports a tag mismatch as a CryptographicException subclass, so match the family.
        Assert.ThrowsAny<CryptographicException>(() => Encryptor.Decrypt(tampered));
    }

    [Fact]
    public async Task PlaintextThatLooksLikeAnEnvelope_IsStillReadAsPlaintext()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Patient>(cfg => cfg.MapProperty(x => x.Ssn, p => p.Encrypt()));
        });

        // Written through the raw lane so it bypasses the converter — a value a legacy row could plausibly hold.
        await store.Collection(typeof(Patient)).Insert(
            System.Text.Json.Nodes.JsonNode.Parse("""{"id":"weird","name":"N","ssn":"enc:not-a-version:x:y"}""")!.AsObject());

        Assert.Equal("enc:not-a-version:x:y", (await store.Get<Patient>("weird"))!.Ssn);
    }

    [Fact]
    public void UnknownKey_ExplainsItselfRatherThanFailingCryptically()
    {
        var written = new AesGcmDocumentEncryptor("retired", Key2).Encrypt("x"u8, EncryptionMode.Randomized);

        var ex = Assert.Throws<InvalidOperationException>(() => Encryptor.Decrypt(written));
        Assert.Contains("'retired'", ex.Message);
    }

    [Fact]
    public void DeterministicEncryption_IsStableAcrossEncryptorInstances()
    {
        var a = new AesGcmDocumentEncryptor("k1", Key1);
        var b = new AesGcmDocumentEncryptor("k1", Key1);

        Assert.Equal(
            a.Encrypt("value"u8, EncryptionMode.Deterministic),
            b.Encrypt("value"u8, EncryptionMode.Deterministic));

        // A different key must not produce the same ciphertext for the same plaintext.
        Assert.NotEqual(
            a.Encrypt("value"u8, EncryptionMode.Deterministic),
            new AesGcmDocumentEncryptor("k2", Key2).Encrypt("value"u8, EncryptionMode.Deterministic));
    }

    [Fact]
    public async Task RawJsonTerminals_RefuseAnEncryptedType()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Vault>(cfg => cfg.MapProperty(x => x.Secret, p => p.Encrypt()));
        });

        await store.Insert(new Vault { Id = "v1", Secret = "hunter2" });

        // Callers for whom the raw lane is an optimization (OData, the AI tools) probe this rather than
        // catching the throw, so they keep working on an encrypted type instead of turning into a 501.
        Assert.False(store.Query<Vault>().SupportsRawJson);

        // Every raw terminal funnels through RawJsonRows, so one guard covers the surface — but the throw has to
        // reach the caller from each of them, and the message has to say which property made it impossible.
        var ex = await Assert.ThrowsAsync<NotSupportedException>(() => store.Query<Vault>().ToJsonList());
        Assert.Contains("Vault.Secret", ex.Message);

        await Assert.ThrowsAsync<NotSupportedException>(() => store.Query<Vault>().FirstOrDefaultRawJson());
        await Assert.ThrowsAsync<NotSupportedException>(() => store.Query<Vault>().FirstOrDefaultJson());
        await Assert.ThrowsAsync<NotSupportedException>(() => store.Query<Vault>().WriteJsonArrayTo(new MemoryStream()));
        await Assert.ThrowsAsync<NotSupportedException>(() => store.Query<Vault>().OrderBy(x => x.Id).ToJsonCursorPage(null, 5));

        // The typed lane is unaffected — it decrypts on read, which is exactly why the raw lane cannot.
        Assert.Equal("hunter2", (await store.Get<Vault>("v1"))!.Secret);
    }

    [Fact]
    public async Task PlaintextView_WritesValues_WhereTheStoresOwnSerializerWouldReEncrypt()
    {
        // The contract every outbound serializer depends on (OData responses, the AI tool results). Asserted
        // directly because those call sites are one line each and the behaviour lives here.
        JsonSerializerOptions storeOptions = null!;
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            // Same property, same mode, same encryptor as the other Patient tests — the registry treats a
            // repeat mapping as a no-op, so this needs no type of its own.
            o.ConfigureDocument<Patient>(cfg => cfg.MapProperty(x => x.Ssn, p => p.Encrypt()));
            storeOptions = o.JsonSerializerOptions!;
        });

        await store.Insert(new Patient { Id = "p1", Name = "Alice", Ssn = "123-45-6789" });
        var loaded = await store.Get<Patient>("p1");
        Assert.Equal("123-45-6789", loaded!.Ssn);

        // Round-tripping a materialized document through the store's own serializer re-encrypts it — the
        // converters are symmetric. This is the trap.
        Assert.Contains("enc:", JsonSerializer.Serialize(loaded, storeOptions));

        // The plaintext view writes what the caller is holding.
        var plaintext = DocumentEncryption.PlaintextView(storeOptions);
        Assert.Contains("123-45-6789", JsonSerializer.Serialize(loaded, plaintext));
        Assert.DoesNotContain("enc:", JsonSerializer.Serialize(loaded, plaintext));

        // Free no-op for a type/serializer with no encryption configured — the overwhelmingly common path.
        var untouched = new JsonSerializerOptions();
        Assert.Same(untouched, DocumentEncryption.PlaintextView(untouched));
    }

    [Fact]
    public async Task GetDiff_ComparesPlaintext_NotCiphertext()
    {
        using var store = CreateStore(o =>
        {
            o.UseEncryptor(Encryptor);
            o.ConfigureDocument<Vault>(cfg => cfg.MapProperty(x => x.Secret, p => p.Encrypt()));
        });

        await store.Insert(new Vault { Id = "v1", Secret = "unchanged" });

        // Randomized encryption produces different ciphertext for the same plaintext on every write, so a diff
        // taken over the stored envelopes reports a change that did not happen.
        var unchanged = await store.GetDiff("v1", new Vault { Id = "v1", Secret = "unchanged" });
        Assert.NotNull(unchanged);
        Assert.Empty(unchanged!.Operations);

        var changed = await store.GetDiff("v1", new Vault { Id = "v1", Secret = "rotated" });
        Assert.NotNull(changed);
        Assert.Single(changed!.Operations);
    }

    // A real deployment holds one encryptor whose key ring changes over time; the mapping pins the instance, not
    // the keys. This is that shape.
    sealed class RotatingEncryptor(IDocumentEncryptor inner) : IDocumentEncryptor
    {
        public IDocumentEncryptor Inner { get; set; } = inner;
        public string CurrentKeyId => this.Inner.CurrentKeyId;
        public string Encrypt(ReadOnlySpan<byte> plaintext, EncryptionMode mode) => this.Inner.Encrypt(plaintext, mode);
        public byte[] Decrypt(string envelope) => this.Inner.Decrypt(envelope);
    }

    static class SqliteTestFiles
    {
        public static void Delete(string file)
        {
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            foreach (var path in new[] { file, file + "-wal", file + "-shm" })
            {
                if (File.Exists(path))
                    File.Delete(path);
            }
        }
    }
}
