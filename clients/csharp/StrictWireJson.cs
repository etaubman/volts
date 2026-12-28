using System;
using System.Collections.Generic;
using System.Text.Json;

public static class StrictWireJson
{
    public static JsonElement ParseTopObject(ReadOnlySpan<byte> utf8)
    {
        ReadOnlySpan<byte> t = TrimWs(utf8);
        CheckDuplicateKeys(t);
        var reader = new Utf8JsonReader(t, new JsonReaderOptions
        {
            AllowTrailingCommas = false,
            CommentHandling = JsonCommentHandling.Disallow,
        });
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            throw new JsonException("expected object");
        JsonElement root = JsonElement.ParseValue(ref reader);
        if (reader.Read())
            throw new JsonException("trailing token");
        if (root.ValueKind != JsonValueKind.Object)
            throw new JsonException("top level must be object");
        return root;
    }

    static ReadOnlySpan<byte> TrimWs(ReadOnlySpan<byte> s)
    {
        int a = 0, b = s.Length;
        while (a < b && IsWs(s[a])) a++;
        while (b > a && IsWs(s[b - 1])) b--;
        return s.Slice(a, b - a);
    }

    static bool IsWs(byte b) => b is (byte)' ' or (byte)'\t' or (byte)'\n' or (byte)'\r';

    static void CheckDuplicateKeys(ReadOnlySpan<byte> utf8)
    {
        var reader = new Utf8JsonReader(utf8);
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            throw new JsonException("expected object");
        WalkObject(ref reader);
    }

    static void WalkObject(ref Utf8JsonReader r)
    {
        if (r.TokenType != JsonTokenType.StartObject)
            throw new JsonException("expected object");
        var keys = new HashSet<string>();
        while (r.Read())
        {
            if (r.TokenType == JsonTokenType.EndObject)
                return;
            if (r.TokenType != JsonTokenType.PropertyName)
                throw new JsonException("bad object");
            string name = r.GetString()!;
            if (!keys.Add(name))
                throw new JsonException("duplicate key");
            if (!r.Read())
                throw new JsonException("unexpected end");
            SkipValue(ref r);
        }
        throw new JsonException("unexpected end");
    }

    static void SkipValue(ref Utf8JsonReader r)
    {
        switch (r.TokenType)
        {
            case JsonTokenType.StartObject:
                WalkObject(ref r);
                break;
            case JsonTokenType.StartArray:
                while (r.Read())
                {
                    if (r.TokenType == JsonTokenType.EndArray)
                        return;
                    SkipValue(ref r);
                }
                throw new JsonException("unexpected end");
            case JsonTokenType.String:
            case JsonTokenType.Number:
            case JsonTokenType.True:
            case JsonTokenType.False:
            case JsonTokenType.Null:
                break;
            default:
                throw new JsonException("bad token");
        }
    }
}