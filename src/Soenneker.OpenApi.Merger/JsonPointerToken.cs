using System;
using System.Runtime.CompilerServices;

namespace Soenneker.OpenApi.Merger;

internal static class JsonPointerToken
{
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    internal static string Append(string prefix, string name)
    {
        ReadOnlySpan<char> token = name;
        int first = token.IndexOfAny('~', '/');
        if (first < 0)
            return prefix + name;

        ReadOnlySpan<char> tail = token[(first + 1)..];
        int extra = tail.Count('~') + tail.Count('/');
        if (extra == 0)
            return string.Concat(prefix, token[..first], token[first] == '~' ? "~0" : "~1", tail);

        int length = checked(prefix.Length + name.Length + extra + 1);
        return string.Create(length, (prefix, name, first), Write);

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        static void Write(Span<char> output, (string prefix, string name, int first) state)
        {
            state.prefix.CopyTo(output);
            Span<char> target = output[state.prefix.Length..];
            ReadOnlySpan<char> source = state.name;
            source[..state.first].CopyTo(target);
            int written = state.first;
            for (int i = state.first; i < source.Length; i++)
            {
                char c = source[i];
                if (c is '~' or '/')
                {
                    target[written++] = '~';
                    c = c == '~' ? '0' : '1';
                }
                else if (source.Length - i >= 32)
                {
                    int next = source[i..].IndexOfAny('~', '/');
                    int count = next < 0 ? source.Length - i : next;
                    source.Slice(i, count).CopyTo(target[written..]);
                    written += count;
                    i += count - 1;
                    continue;
                }

                target[written++] = c;
            }
        }
    }
}
