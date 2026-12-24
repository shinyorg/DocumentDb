using System.Data.Common;
using System.Globalization;
using System.IO.Pipelines;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using ShinyDocDbMyAdmin.Models;

namespace ShinyDocDbMyAdmin.Services;

public enum ExportFormat
{
    /// <summary>One JSON array of document bodies.</summary>
    Json,

    /// <summary>One document body per line - the format the importer reads back most cheaply.</summary>
    Ndjson,

    /// <summary>Flattened scalar columns, for spreadsheets.</summary>
    Csv,

    /// <summary>Envelope and body together, so a round-trip preserves ids and timestamps.</summary>
    JsonEnvelope
}

public enum ImportMode
{
    /// <summary>Fail on a duplicate id.</summary>
    Insert,

    /// <summary>Overwrite the stored body on a duplicate id.</summary>
    Replace,

    /// <summary>Leave existing documents alone.</summary>
    SkipExisting
}

/// <param name="EncryptionDowngrades">
/// Documents that wrote clear text into a path the type protects with field-level encryption. Reported
/// rather than refused: a bulk import is not a per-document decision, and failing the whole file over rows
/// the operator may well have meant to write would be worse than telling them exactly how many there were.
/// </param>
public sealed record ImportResult(
    int Read,
    int Written,
    int Skipped,
    IReadOnlyList<string> Errors,
    int EncryptionDowngrades = 0)
{
    /// <summary>The downgrade line for the import summary, or null when there is nothing to say.</summary>
    public string? EncryptionWarning => this.EncryptionDowngrades == 0
        ? null
        : $"{this.EncryptionDowngrades:N0} document(s) wrote clear text into an encrypted field. " +
          "Those values are no longer protected - the application will read them back as plaintext.";
}

/// <summary>Bulk movement of documents in and out of a type.</summary>
public sealed class ImportExportService(DocumentAdminService admin, DemoMode demo, ILogger<ImportExportService> logger)
{
    const int BatchSize = 200;

    // ── Export ──────────────────────────────────────────────────────────

    public static string ContentType(ExportFormat format) => format switch
    {
        ExportFormat.Csv => "text/csv",
        ExportFormat.Ndjson => "application/x-ndjson",
        _ => "application/json"
    };

    public static string FileExtension(ExportFormat format) => format switch
    {
        ExportFormat.Csv => "csv",
        ExportFormat.Ndjson => "ndjson",
        _ => "json"
    };

    /// <summary>Streams a type straight to the response so an export is never held in memory.</summary>
    public async Task Export(
        string profileId,
        string table,
        string typeName,
        ExportFormat format,
        BrowseQuery query,
        Stream destination,
        CancellationToken ct = default)
    {
        await using var writer = new StreamWriter(destination, new UTF8Encoding(false), leaveOpen: true);

        if (format == ExportFormat.Csv)
        {
            await this.ExportCsv(profileId, table, typeName, query, writer, ct);
            return;
        }

        var array = format is ExportFormat.Json or ExportFormat.JsonEnvelope;
        var first = true;

        if (array)
            await writer.WriteAsync('[');

        await foreach (var row in admin.StreamAll(profileId, table, typeName, query, ct))
        {
            var payload = format == ExportFormat.JsonEnvelope ? Envelope(row) : row.Json;

            if (array)
            {
                if (!first)
                    await writer.WriteAsync(',');

                await writer.WriteLineAsync();
                await writer.WriteAsync("  ");
                await writer.WriteAsync(payload);
            }
            else
            {
                await writer.WriteLineAsync(payload);
            }

            first = false;
        }

        if (array)
        {
            if (!first)
                await writer.WriteLineAsync();

            await writer.WriteAsync(']');
        }

        await writer.FlushAsync(ct);
    }

    static string Envelope(DocumentRow row)
    {
        var envelope = new JsonObject
        {
            ["id"] = row.Id,
            ["typeName"] = row.TypeName,
            ["createdAt"] = row.CreatedAt?.ToString("O", CultureInfo.InvariantCulture),
            ["updatedAt"] = row.UpdatedAt?.ToString("O", CultureInfo.InvariantCulture),
            ["data"] = row.Body?.DeepClone() ?? JsonValue.Create(row.Json)
        };
        return envelope.ToJsonString();
    }

    async Task ExportCsv(string profileId, string table, string typeName, BrowseQuery query, TextWriter writer, CancellationToken ct)
    {
        // The column set has to be fixed before the first row goes out, so it comes from the same
        // sampled schema the browse grid uses rather than from the rows being streamed.
        var schema = await admin.InferSchema(profileId, table, typeName, ct: ct);
        var paths = schema.Fields
            .Where(f => !f.Types.Contains("object") && !f.Types.Contains("array"))
            .Select(f => f.Path)
            .ToList();

        await writer.WriteLineAsync(string.Join(",", new[] { "Id", "CreatedAt", "UpdatedAt" }.Concat(paths).Select(Csv)));

        await foreach (var row in admin.StreamAll(profileId, table, typeName, query, ct))
        {
            var cells = new List<string>(paths.Count + 3)
            {
                Csv(row.Id),
                Csv(row.CreatedAt?.ToString("O", CultureInfo.InvariantCulture)),
                Csv(row.UpdatedAt?.ToString("O", CultureInfo.InvariantCulture))
            };

            foreach (var path in paths)
            {
                var node = row.Read(path);
                cells.Add(Csv(node switch
                {
                    null => null,
                    JsonValue v when v.GetValueKind() == JsonValueKind.String => v.GetValue<string>(),
                    _ => node.ToJsonString()
                }));
            }

            await writer.WriteLineAsync(string.Join(",", cells));
        }
    }

    static string Csv(string? value)
    {
        if (string.IsNullOrEmpty(value))
            return "";

        return value.Any(c => c is ',' or '"' or '\n' or '\r')
            ? '"' + value.Replace("\"", "\"\"") + '"'
            : value;
    }

    // ── Import ──────────────────────────────────────────────────────────

    /// <summary>
    /// Reads a JSON array or NDJSON stream into a type. Accepts both a bare document body and the
    /// envelope form produced by <see cref="ExportFormat.JsonEnvelope"/>, so an export round-trips -
    /// ids and the envelope's <c>createdAt</c>/<c>updatedAt</c> included.
    /// </summary>
    /// <remarks>
    /// The file is streamed and written <see cref="BatchSize"/> documents at a time, never read whole: an
    /// upload can be hundreds of megabytes, and holding it as text plus a parsed tree costs several times
    /// that. The price is that a file which turns out to be malformed part-way through has already written
    /// the batches before the fault - the result says how many, and the error says where it stopped.
    /// </remarks>
    public async Task<ImportResult> Import(
        string profileId,
        string table,
        string typeName,
        Stream source,
        ImportMode mode,
        CancellationToken ct = default)
    {
        // Before the connection check, not after: a demo instance refuses on principle rather than
        // because a particular connection happens to be read-only. Export has no such guard.
        demo.AssertCanImportData();

        var connection = await admin.Connect(profileId, ct);
        connection.AssertWritable();

        // Read before the write, against the type as it stands: an import that lands plaintext in a
        // protected field is the same silent downgrade a single save is refused for, and the operator has
        // to be told even though blocking the file would be the wrong response.
        var encryptedPaths = await admin.EncryptedPathsFor(profileId, table, typeName, ct);

        var provider = connection.Provider;
        var safeTable = Ado.SafeIdentifier(table);
        var errors = new List<string>();
        int read = 0, written = 0, downgrades = 0;

        // Replace/SkipExisting have a single-round-trip form on most providers; where they do not,
        // fall back to a per-document loop inside the same transaction.
        var bulkCapable = mode == ImportMode.Insert || provider.SupportsBulkReplace;

        try
        {
            await foreach (var batch in Batches(Parse(source, ct), BatchSize, ct))
            {
                read += batch.Count;
                if (encryptedPaths.Count > 0)
                    downgrades += batch.Count(d => DocumentAdminService
                        .FindEncryptionDowngrades(null, JsonNode.Parse(d.Json), encryptedPaths).Count > 0);

                try
                {
                    written += await connection.Execute(async (db, token) =>
                        bulkCapable
                            ? await WriteBatch(db, provider, safeTable, typeName, batch, mode, token)
                            : await WriteIndividually(db, provider, safeTable, typeName, batch, mode, token),
                        ct);
                }
                catch (DbException ex)
                {
                    errors.Add($"Batch starting at '{batch[0].Id}' failed: {ex.Message}");
                }
            }
        }
        catch (JsonException ex)
        {
            errors.Add($"The file is not valid JSON after document {read:N0}: {ex.Message}");
        }

        if (read == 0 && errors.Count == 0)
            return new ImportResult(0, 0, 0, ["No documents found in the file."]);

        logger.LogInformation("Imported {Written}/{Read} {Type} document(s) into {Table} ({Mode})",
            written, read, typeName, table, mode);

        if (downgrades > 0)
        {
            logger.LogWarning(
                "{Count} imported {Type} document(s) wrote clear text into encrypted field(s) {Paths}",
                downgrades, typeName, string.Join(", ", encryptedPaths));
        }

        return new ImportResult(read, written, read - written, errors, downgrades);
    }

    static async IAsyncEnumerable<IReadOnlyList<ParsedDocument>> Batches(
        IAsyncEnumerable<ParsedDocument> documents,
        int size,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var batch = new List<ParsedDocument>(size);
        await foreach (var document in documents.WithCancellation(ct))
        {
            batch.Add(document);
            if (batch.Count == size)
            {
                yield return batch;
                batch = new List<ParsedDocument>(size);
            }
        }

        if (batch.Count > 0)
            yield return batch;
    }

    /// <summary>
    /// One batch in one transaction: the provider's multi-row statement, then the envelope timestamps.
    /// </summary>
    /// <remarks>
    /// The count is worked out rather than taken from the driver's affected-rows figure, which means
    /// different things per dialect: MySQL's <c>ON DUPLICATE KEY UPDATE</c> reports 2 for every row it
    /// updates (and 0 for one it left identical), and some drivers report -1 for any multi-row statement.
    /// A Replace that succeeded wrote every row; a SkipExisting wrote every row that was not already there,
    /// which is asked for up front - the same answer then decides whose timestamps may be restored, since
    /// a skipped row must keep its own.
    /// </remarks>
    static async Task<int> WriteBatch(
        DbConnection db,
        Shiny.DocumentDb.IDatabaseProvider provider,
        string table,
        string typeName,
        IReadOnlyList<ParsedDocument> batch,
        ImportMode mode,
        CancellationToken ct)
    {
        await using var transaction = await db.BeginTransactionAsync(ct);

        var existing = mode == ImportMode.SkipExisting
            ? await ExistingIds(db, transaction, provider, table, typeName, batch, ct)
            : new HashSet<string>(StringComparer.Ordinal);

        var sql = mode switch
        {
            ImportMode.Replace => provider.BuildBatchReplaceSql(table, batch.Count),
            ImportMode.SkipExisting => provider.BuildBatchSkipExistingSql(table, batch.Count),
            _ => provider.BuildBatchInsertSql(table, batch.Count)
        };

        int affected;
        await using (var cmd = Ado.Command(db, sql))
        {
            cmd.Transaction = transaction;
            Ado.Bind(cmd, "@typeName", typeName);
            Ado.Bind(cmd, "@now", provider.NormalizeParameterValue(DateTimeOffset.UtcNow));

            for (var i = 0; i < batch.Count; i++)
            {
                Ado.Bind(cmd, $"@id_{i}", batch[i].Id);
                Ado.Bind(cmd, $"@data_{i}", batch[i].Json);
            }

            affected = await cmd.ExecuteNonQueryAsync(ct);
        }

        var fresh = batch.Where(d => !existing.Contains(d.Id)).ToList();
        foreach (var document in fresh)
            await RestoreTimestamps(db, transaction, provider, table, typeName, document, ct);

        await transaction.CommitAsync(ct);

        return mode switch
        {
            ImportMode.Replace => batch.Count,
            ImportMode.SkipExisting => fresh.Select(d => d.Id).Distinct(StringComparer.Ordinal).Count(),
            // An insert either lands every row or throws; -1 is a driver declining to count.
            _ => affected < 0 ? batch.Count : Math.Min(affected, batch.Count)
        };
    }

    static async Task<int> WriteIndividually(
        DbConnection db,
        Shiny.DocumentDb.IDatabaseProvider provider,
        string table,
        string typeName,
        IReadOnlyList<ParsedDocument> batch,
        ImportMode mode,
        CancellationToken ct)
    {
        var written = 0;
        await using var transaction = await db.BeginTransactionAsync(ct);
        var now = provider.NormalizeParameterValue(DateTimeOffset.UtcNow);

        foreach (var document in batch)
        {
            var skip = mode == ImportMode.SkipExisting
                       && await Exists(db, transaction, provider, table, typeName, document.Id, ct);

            if (!skip && await WriteOne(db, transaction, provider, table, typeName, document, mode, now, ct))
            {
                await RestoreTimestamps(db, transaction, provider, table, typeName, document, ct);
                written++;
            }
        }

        await transaction.CommitAsync(ct);
        return written;
    }

    static async Task<bool> WriteOne(
        DbConnection db,
        DbTransaction transaction,
        Shiny.DocumentDb.IDatabaseProvider provider,
        string table,
        string typeName,
        ParsedDocument document,
        ImportMode mode,
        object? now,
        CancellationToken ct)
    {
        if (mode == ImportMode.Replace && await Execute(provider.BuildUpdateSql(table)) > 0)
            return true;

        // Insert / SkipExisting, or a Replace against a row that does not exist yet.
        return await Execute(provider.BuildInsertSql(table)) > 0;

        async Task<int> Execute(string sql)
        {
            await using var cmd = Ado.Command(db, sql);
            cmd.Transaction = transaction;
            Ado.Bind(cmd, "@id", document.Id);
            Ado.Bind(cmd, "@typeName", typeName);
            Ado.Bind(cmd, "@data", document.Json);
            Ado.Bind(cmd, "@now", now);
            return await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>
    /// Puts an envelope's own timestamps back on the row just written. The providers' write statements
    /// stamp both columns with "now", which is right for a new document and wrong for a restored one.
    /// </summary>
    static async Task RestoreTimestamps(
        DbConnection db,
        DbTransaction transaction,
        Shiny.DocumentDb.IDatabaseProvider provider,
        string table,
        string typeName,
        ParsedDocument document,
        CancellationToken ct)
    {
        var assignments = new List<string>(2);
        if (document.CreatedAt is not null)
            assignments.Add("CreatedAt = @createdAt");
        if (document.UpdatedAt is not null)
            assignments.Add("UpdatedAt = @updatedAt");

        if (assignments.Count == 0)
            return;

        await using var cmd = Ado.Command(db,
            $"UPDATE {provider.QuoteTable(table)} SET {string.Join(", ", assignments)} WHERE Id = @id AND TypeName = @typeName");
        cmd.Transaction = transaction;
        Ado.Bind(cmd, "@id", document.Id);
        Ado.Bind(cmd, "@typeName", typeName);
        if (document.CreatedAt is { } created)
            Ado.Bind(cmd, "@createdAt", provider.NormalizeParameterValue(created));
        if (document.UpdatedAt is { } updated)
            Ado.Bind(cmd, "@updatedAt", provider.NormalizeParameterValue(updated));

        await cmd.ExecuteNonQueryAsync(ct);
    }

    static async Task<HashSet<string>> ExistingIds(
        DbConnection db,
        DbTransaction transaction,
        Shiny.DocumentDb.IDatabaseProvider provider,
        string table,
        string typeName,
        IReadOnlyList<ParsedDocument> batch,
        CancellationToken ct)
    {
        var placeholders = string.Join(", ", batch.Select((_, i) => $"@x_{i}"));
        await using var cmd = Ado.Command(db,
            $"SELECT Id FROM {provider.QuoteTable(table)} WHERE TypeName = @typeName AND Id IN ({placeholders})");
        cmd.Transaction = transaction;
        Ado.Bind(cmd, "@typeName", typeName);
        for (var i = 0; i < batch.Count; i++)
            Ado.Bind(cmd, $"@x_{i}", batch[i].Id);

        var ids = new HashSet<string>(StringComparer.Ordinal);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            ids.Add(Ado.Text(reader, 0));

        return ids;
    }

    static async Task<bool> Exists(
        DbConnection db,
        DbTransaction transaction,
        Shiny.DocumentDb.IDatabaseProvider provider,
        string table,
        string typeName,
        string id,
        CancellationToken ct)
    {
        await using var cmd = Ado.Command(db, $"SELECT COUNT(*) FROM {provider.QuoteTable(table)} WHERE Id = @id AND TypeName = @typeName");
        cmd.Transaction = transaction;
        Ado.Bind(cmd, "@id", id);
        Ado.Bind(cmd, "@typeName", typeName);
        return Ado.Count(await cmd.ExecuteScalarAsync(ct)) > 0;
    }

    sealed record ParsedDocument(string Id, string Json, DateTimeOffset? CreatedAt = null, DateTimeOffset? UpdatedAt = null);

    /// <summary>
    /// Streams documents out of a JSON array or NDJSON. Which one is decided by the first significant
    /// byte, peeked through a <see cref="PipeReader"/> without consuming it; the array form goes through
    /// <see cref="JsonSerializer.DeserializeAsyncEnumerable{TValue}(Stream, JsonSerializerOptions?, CancellationToken)"/>,
    /// which buffers one element at a time.
    /// </summary>
    static async IAsyncEnumerable<ParsedDocument> Parse(
        Stream source,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var pipe = PipeReader.Create(source, new StreamPipeReaderOptions(leaveOpen: true));
        var first = await SkipToFirstSignificant(pipe, ct);
        if (first is null)
        {
            await pipe.CompleteAsync();
            yield break;
        }

        await using var stream = pipe.AsStream();

        if (first == (byte)'[')
        {
            await foreach (var node in JsonSerializer.DeserializeAsyncEnumerable<JsonNode>(stream, cancellationToken: ct))
            {
                if (Collect(node) is { } document)
                    yield return document;
            }

            yield break;
        }

        using var reader = new StreamReader(stream, Encoding.UTF8, detectEncodingFromByteOrderMarks: false);
        while (await reader.ReadLineAsync(ct) is { } line)
        {
            var trimmed = line.Trim().TrimEnd(',');
            if (trimmed.Length > 0 && Collect(JsonNode.Parse(trimmed)) is { } document)
                yield return document;
        }
    }

    /// <summary>
    /// Consumes any leading UTF-8 byte-order mark and whitespace, and returns the first byte after it -
    /// left unconsumed, so the reader that follows sees it - or null when the input is empty.
    /// </summary>
    static async Task<byte?> SkipToFirstSignificant(PipeReader pipe, CancellationToken ct)
    {
        while (true)
        {
            var result = await pipe.ReadAsync(ct);
            var buffer = result.Buffer;
            if (FirstSignificant(buffer) is { } hit)
            {
                pipe.AdvanceTo(buffer.GetPosition(hit.Offset));
                return hit.Value;
            }

            // All of it was whitespace: drop it and wait for more, or stop at the end.
            pipe.AdvanceTo(buffer.End);
            if (result.IsCompleted)
                return null;
        }
    }

    static (byte Value, long Offset)? FirstSignificant(System.Buffers.ReadOnlySequence<byte> buffer)
    {
        long offset = 0;
        foreach (var segment in buffer)
        {
            var index = segment.Span.IndexOfAnyExcept(Insignificant);
            if (index >= 0)
                return (segment.Span[index], offset + index);

            offset += segment.Length;
        }

        return null;
    }

    /// <summary>Whitespace, plus the three bytes of a UTF-8 byte-order mark.</summary>
    static readonly System.Buffers.SearchValues<byte> Insignificant =
        System.Buffers.SearchValues.Create([(byte)' ', (byte)'\t', (byte)'\r', (byte)'\n', 0xEF, 0xBB, 0xBF]);

    /// <summary>The keys a <see cref="ExportFormat.JsonEnvelope"/> export writes, and nothing else.</summary>
    static readonly HashSet<string> EnvelopeKeys = new(StringComparer.Ordinal) { "id", "typeName", "createdAt", "updatedAt", "data" };

    static ParsedDocument? Collect(JsonNode? node)
    {
        if (node is not JsonObject obj)
            return null;

        return IsEnvelope(obj)
            ? Build((JsonObject)obj["data"]!, obj["id"]?.ToString(), Timestamp(obj["createdAt"]), Timestamp(obj["updatedAt"]))
            : Build(obj, null, null, null);
    }

    /// <summary>
    /// The exact shape <see cref="Envelope"/> writes: an object body under <c>data</c>, a string
    /// <c>typeName</c> and an <c>id</c>, and no key the exporter does not write. A plain document that
    /// merely has a <c>data</c> object and a <c>typeName</c> among its own fields is a document, and
    /// unwrapping it would silently throw the rest of it away.
    /// </summary>
    static bool IsEnvelope(JsonObject obj)
        => obj["data"] is JsonObject
           && obj["typeName"] is JsonValue typeName && typeName.GetValueKind() == JsonValueKind.String
           && obj["id"] is JsonValue
           && obj.All(p => EnvelopeKeys.Contains(p.Key));

    static DateTimeOffset? Timestamp(JsonNode? node)
        => node is JsonValue value
           && value.GetValueKind() == JsonValueKind.String
           && DateTimeOffset.TryParse(value.GetValue<string>(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed)
            ? parsed
            : null;

    /// <summary>
    /// Settles on one id and makes sure the body carries it. DocumentDb mirrors the Id into the JSON,
    /// so a document imported without one would be invisible to any LINQ predicate on Id.
    /// </summary>
    static ParsedDocument Build(JsonObject body, string? envelopeId, DateTimeOffset? createdAt, DateTimeOffset? updatedAt)
    {
        var key = body.ContainsKey("Id") ? "Id" : "id";
        var existing = ReadId(body);

        var id = envelopeId ?? existing
                 // Nothing to go on: mint one rather than rejecting the row, matching Insert's
                 // behaviour for Guid-keyed types.
                 ?? Guid.NewGuid().ToString();

        // Keep a numeric id numeric - an int-keyed type stores it as a number, and rewriting it to a
        // string would stop predicates on Id from matching.
        var wasNumber = body.TryGetPropertyValue(key, out var current)
                        && current is JsonValue value
                        && value.GetValueKind() == JsonValueKind.Number;

        body[key] = wasNumber && long.TryParse(id, out var numeric)
            ? JsonValue.Create(numeric)
            : JsonValue.Create(id);

        return new ParsedDocument(id, body.ToJsonString(), createdAt, updatedAt);
    }

    static string? ReadId(JsonObject body)
    {
        foreach (var key in (string[])["id", "Id"])
        {
            if (body.TryGetPropertyValue(key, out var value) && value is not null)
            {
                var text = value.GetValueKind() == JsonValueKind.String ? value.GetValue<string>() : value.ToJsonString();
                if (!string.IsNullOrWhiteSpace(text))
                    return text;
            }
        }

        return null;
    }
}
