using Microsoft.Extensions.Options;

namespace AzDocDBProxy_DualWrt.UnitTests;

/// <summary>
/// Minimal <see cref="IOptionsMonitor{T}"/> over a fixed value for tests. Mirrors what
/// <see cref="Options.Create{T}(T)"/> does for <see cref="IOptions{T}"/>: no reload, no change
/// notifications — <see cref="CurrentValue"/> always returns the value supplied at construction.
/// </summary>
internal sealed class StaticOptionsMonitor<T> : IOptionsMonitor<T>
{
    private readonly T _value;

    public StaticOptionsMonitor(T value) => _value = value;

    public T CurrentValue => _value;

    public T Get(string? name) => _value;

    public IDisposable? OnChange(Action<T, string?> listener) => null;
}

internal static class StaticOptionsMonitor
{
    public static StaticOptionsMonitor<T> Create<T>(T value) => new(value);
}
