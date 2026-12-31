using System.Globalization;
using System.Net.WebSockets;
using System.Text.Json;
using System.Runtime.CompilerServices;

namespace Volts;

public sealed partial class VoltsSession
{
    /// <summary>Offer application read and query extensions on a new session.</summary>
    public static Task<VoltsSession> ConnectDxAsync(Uri uri, TimeSpan timeout,
        string? token = null, CancellationToken cancellationToken = default) =>
        ConnectAsync(uri, timeout, token, cancellationToken, 1, 0, true);

    /// <summary>Negotiate a new session at the first reachable configured address.</summary>
    /// <remarks>Pass trusted endpoints in order. A transport failure permits the next
    /// attempt. Authentication and protocol errors are terminal. Use minimum positions
    /// on subsequent reads to verify continuity after a handoff.</remarks>
    public static async Task<VoltsSession> ConnectAnyDxAsync(IReadOnlyList<Uri> endpoints, TimeSpan timeout,
        string? token = null, CancellationToken cancellationToken = default)
    {
        if (endpoints.Count is < 1 or > 16) throw new ArgumentOutOfRangeException(nameof(endpoints));
        var failures = new List<Exception>();
        foreach (var endpoint in endpoints)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                return await ConnectDxAsync(endpoint, timeout, token, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException error) when (!cancellationToken.IsCancellationRequested)
            {
                failures.Add(new TimeoutException("Volts connection deadline", error));
            }
            catch (Exception error) when (error is WebSocketException or EndOfStreamException)
            {
                failures.Add(error);
            }
        }
        cancellationToken.ThrowIfCancellationRequested();
        throw new AggregateException("No reachable Volts endpoint", failures);
    }

    /// <summary>Close the old socket and renegotiate without repeating prior writes.</summary>
    public Task<VoltsSession> ReconnectDxAsync(IReadOnlyList<Uri> endpoints,
        string? token = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Dispose();
        return ConnectAnyDxAsync(endpoints, timeout, token, cancellationToken);
    }

    internal bool IsClosed => disposed;

    public bool Supports(string capability) =>
        Welcome.ValueKind == JsonValueKind.Object &&
        Welcome.TryGetProperty("extensions", out var registry) &&
        registry.ValueKind == JsonValueKind.Object &&
        registry.TryGetProperty(capability, out var entry) &&
        entry.ValueKind == JsonValueKind.Object &&
        entry.TryGetProperty("version", out var version) &&
        version.ValueKind == JsonValueKind.Number && version.TryGetInt32(out var value) && value == 1;

    public Topic<T> Topic<T>(string name, JsonSerializerOptions? options = null) =>
        new(this, name, options);

    internal Task<JsonElement> ReadAsync(string extension, string operation,
        Dictionary<string, object> args, string expected, CancellationToken cancel)
    {
        if (!Supports(extension)) throw new NotSupportedException(extension);
        args["op"] = operation;
        return RequestAsync(args, expected, cancel);
    }
}

/// <summary>Canonical schema numbers carried as JSON strings.</summary>
public static class WireNumbers
{
    public static ulong UInt64(string raw)
    {
        if (!ulong.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out var n)
            || n.ToString(CultureInfo.InvariantCulture) != raw) throw new InvalidDataException("Invalid uint64");
        return n;
    }

    private static decimal PowerOfTen(int digits)
    {
        decimal limit = 1;
        for (int i = 0; i < digits; ++i) limit *= 10;
        return limit;
    }

    public static decimal FixedDecimal(string raw, int precision, int scale)
    {
        // System.Decimal can represent every coefficient up to 28 digits.
        if (precision is < 1 or > 28 || scale < 0 || scale > precision)
            throw new ArgumentOutOfRangeException(nameof(precision));
        var style = NumberStyles.AllowDecimalPoint | NumberStyles.AllowLeadingSign;
        if (raw.Length > precision + 3 ||
            !decimal.TryParse(raw, style, CultureInfo.InvariantCulture, out var value) ||
            value.ToString("F" + scale, CultureInfo.InvariantCulture) != raw ||
            Math.Abs(value) >= PowerOfTen(precision - scale))
            throw new InvalidDataException("Invalid decimal");
        return value;
    }
}

public sealed record Position(string Topic, string Generation, ulong Offset);
public sealed record Row<T>(string Key, ulong Version, T Data);
public sealed record Read<T>(Position Cut, T Value);

/// <summary>Typed application handle. Use one operation at a time on this session.</summary>
public sealed class Topic<T>
{
    private const string ReadCap = "dx_read_v1";
    private const string QueryCap = "dx_query_v1";
    private readonly VoltsSession session;
    private readonly string name;
    private readonly JsonSerializerOptions? options;

    internal Topic(VoltsSession session, string name, JsonSerializerOptions? options)
        => (this.session, this.name, this.options) = (session, name, options);

    private Dictionary<string, object> Fields() => new() { ["topic"] = name };

    private static string Id(JsonElement frame, string key) =>
        frame.GetProperty(key).GetString() is string { Length: > 0 } id ? id : throw new InvalidDataException(key);

    private static ulong Number(JsonElement frame, string key) => WireNumbers.UInt64(Id(frame, key));

    private Position Cut(JsonElement reply)
    {
        var cut = reply.GetProperty("cut");
        if (Id(cut, "topic") != name || Id(cut, "partition") != "0") throw new InvalidDataException("Cut mismatch");
        return new(name, Id(cut, "generation"), Number(cut, "offset"));
    }

    private Row<T> Decode(JsonElement row, Position cut)
    {
        ulong version = Number(row, "version");
        var data = row.GetProperty("data");
        if (version > cut.Offset || data.ValueKind != JsonValueKind.Object) throw new InvalidDataException("Row image");
        var value = data.Deserialize<T>(options);
        if (value is null) throw new InvalidDataException("Expected row data");
        return new(Id(row, "key"), version, value);
    }

    private Row<T>? Item(JsonElement frame, string key, Position cut)
    {
        if (Id(frame, "key") != key || frame.GetProperty("found").GetBoolean() != frame.TryGetProperty("row", out var image))
            throw new InvalidDataException("Invalid lookup");
        if (image.ValueKind == JsonValueKind.Undefined) return null;
        if (Id(image, "key") != key) throw new InvalidDataException("Wrong lookup key");
        return Decode(image, cut);
    }

    public async Task<Read<Row<T>?>> GetAsync(string key, Position? minimum = null,
        CancellationToken cancel = default)
    {
        var fields = Fields();
        fields["key"] = key;
        if (minimum != null)
        {
            if (minimum.Topic != name) throw new ArgumentException("Position belongs to another topic", nameof(minimum));
            fields["minPosition"] = new { topic = name, generation = minimum.Generation, partition = "0",
                offset = minimum.Offset.ToString(CultureInfo.InvariantCulture) };
        }
        var reply = await session.ReadAsync(ReadCap, "GET", fields, "GET_RESULT", cancel).ConfigureAwait(false);
        var cut = Cut(reply);
        if (minimum != null && (minimum.Generation != cut.Generation || minimum.Offset > cut.Offset))
            throw new InvalidDataException("Stale cut");
        return new(cut, Item(reply, key, cut));
    }

    public async Task<Read<IReadOnlyList<Row<T>?>>> GetManyAsync(IEnumerable<string> keys,
        CancellationToken cancel = default)
    {
        var ordered = keys.Take(257).ToArray();
        if (ordered.Length is < 1 or > 256) throw new ArgumentOutOfRangeException(nameof(keys));
        var fields = Fields();
        fields["keys"] = ordered;
        var reply = await session.ReadAsync(ReadCap, "GET_MANY", fields, "GET_MANY_RESULT", cancel).ConfigureAwait(false);
        var cut = Cut(reply);
        var items = reply.GetProperty("items");
        if (items.GetArrayLength() != ordered.Length) throw new InvalidDataException("Incomplete batch");
        return new(cut, Array.AsReadOnly(ordered.Select((k, i) => Item(items[i], k, cut)).ToArray()));
    }

    public async Task<Read<ulong>> CountAsync(object? filter = null, object? parameters = null,
        CancellationToken cancel = default)
    {
        var fields = Fields();
        if (filter != null) fields["filter"] = filter;
        if (parameters != null) fields["params"] = parameters;
        var reply = await session.ReadAsync(ReadCap, "COUNT", fields, "COUNT_RESULT", cancel).ConfigureAwait(false);
        if (!reply.GetProperty("exact").GetBoolean()) throw new InvalidDataException("Expected exact count");
        return new(Cut(reply), Number(reply, "count"));
    }

    public Task<JsonElement> DescribeAsync(CancellationToken cancel = default) =>
        session.ReadAsync(ReadCap, "DESCRIBE_TOPIC", Fields(), "TOPIC_DESCRIPTION", cancel);

    public async IAsyncEnumerable<Read<IReadOnlyList<Row<T>>>> PagesAsync(object plan, object? parameters = null,
        int pageSize = 128, [EnumeratorCancellation] CancellationToken cancel = default)
    {
        if (pageSize is < 1 or > 256) throw new ArgumentOutOfRangeException(nameof(pageSize));
        var fields = Fields();
        fields["plan"] = plan;
        if (parameters != null) fields["params"] = parameters;
        fields["pageSize"] = pageSize;
        var page = await session.ReadAsync(QueryCap, "QUERY", fields, "QUERY_PAGE", cancel).ConfigureAwait(false);
        var queryId = Id(page, "queryId");
        var cut = Cut(page);
        var done = false;
        try
        {
            while (true)
            {
                if (Cut(page) != cut || Id(page, "queryId") != queryId) throw new InvalidDataException("Query cut changed");
                done = page.GetProperty("done").GetBoolean();
                if (done == page.TryGetProperty("cursor", out _)) throw new InvalidDataException("Invalid cursor");
                var rows = page.GetProperty("rows");
                if (rows.GetArrayLength() > pageSize) throw new InvalidDataException("Excess rows");
                yield return new(cut, Array.AsReadOnly(rows.EnumerateArray().Select(r => Decode(r, cut)).ToArray()));
                if (done) yield break;
                cancel.ThrowIfCancellationRequested();
                page = await session.ReadAsync(QueryCap, "QUERY_NEXT", new() { ["cursor"] = Id(page,"cursor") },
                    "QUERY_PAGE", cancel).ConfigureAwait(false);
            }
        }
        finally
        {
            if (!done && !session.IsClosed) {
                await session.ReadAsync(QueryCap, "QUERY_CANCEL", new() { ["queryId"] = queryId },
                    "ACK", CancellationToken.None).ConfigureAwait(false);
            }
        }
    }
}
