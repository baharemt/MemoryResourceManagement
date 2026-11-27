using Microsoft.Extensions.DependencyInjection;

var bus = new Publisher();
var calls = 0;
var subscriber = new Subscription(bus, () => calls++);
bus.Publish();
subscriber.Dispose();
subscriber.Dispose();
bus.Publish();
Check("M01 unsubscribe and idempotence", calls == 1);
using var provider = new ServiceCollection()
    .AddScoped<ScopedJob>()
    .AddSingleton<ScopedRunner>()
    .BuildServiceProvider(new ServiceProviderOptions
    { ValidateScopes = true, ValidateOnBuild = true });
await provider.GetRequiredService<ScopedRunner>().RunAsync(job =>
{
    Check("M02 scoped resource live", !job.Disposed);
    return Task.CompletedTask;
});
var owned = new ScopedJob();
try { await Lifetime.WithAsync(owned, () => throw new IOException()); }
catch (IOException) { }
Check("M03 async cleanup on error", owned.Disposed);
var ticked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
var tickCount = 0;
var pulse = new Pulse(TimeSpan.FromMilliseconds(10), async () =>
{
    Interlocked.Increment(ref tickCount);
    ticked.TrySetResult();
    await release.Task;
});
await ticked.Task.WaitAsync(TimeSpan.FromSeconds(5));
var stopping = pulse.DisposeAsync().AsTask();
Check("M04 dispose drains callback", !stopping.IsCompleted);
release.SetResult();
await stopping.WaitAsync(TimeSpan.FromSeconds(5));
await pulse.DisposeAsync();
Check("M05 no additional callback", tickCount == 1);

static void Check(string name, bool ok)
{
    if (!ok) throw new InvalidOperationException(name);
    Console.WriteLine($"PASS {name}");
}

sealed class Publisher
{
    public event Action? Changed;
    public void Publish() => Changed?.Invoke();
}
sealed class Subscription : IDisposable
{
    private readonly object gate = new();
    private readonly Action handler;
    private readonly Publisher publisher;
    private bool disposed;

    public Subscription(Publisher publisher, Action work)
    {
        this.publisher = publisher;
        handler = () =>
        {
            lock (gate)
            {
                if (!disposed) work();
            }
        };
        publisher.Changed += handler;
    }

    public void Dispose()
    {
        lock (gate)
        {
            if (disposed) return;
            disposed = true;
            publisher.Changed -= handler;
        }
    }
}
sealed class Pulse : IAsyncDisposable
{
    private readonly PeriodicTimer timer;
    private readonly Task loop;

    public Pulse(TimeSpan period, Func<Task> callback)
    {
        timer = new(period);
        loop = RunAsync(callback);
    }
    private async Task RunAsync(Func<Task> callback)
    {
        while (await timer.WaitForNextTickAsync())
            await callback();
    }
    public async ValueTask DisposeAsync()
    {
        timer.Dispose();
        await loop;
    }
}
sealed class ScopedJob : IAsyncDisposable
{
    public bool Disposed { get; private set; }
    public ValueTask DisposeAsync()
    {
        Disposed = true;
        return ValueTask.CompletedTask;
    }
}
sealed class ScopedRunner(IServiceScopeFactory scopeFactory)
{
    public async Task RunAsync(Func<ScopedJob, Task> work)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        await work(scope.ServiceProvider.GetRequiredService<ScopedJob>());
    }
}
static class Lifetime
{
    public static async Task WithAsync<T>(T owned, Func<Task> work)
        where T : IAsyncDisposable
    {
        await using (owned)
            await work();
    }
}
