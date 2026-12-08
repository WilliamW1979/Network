using System.Net;
namespace Network;

public delegate Task ConnectedHandler(Connection connection);
public delegate Task MessageHandler(Connection connection, ReadOnlyMemory<byte> message);
public delegate Task DisconnectedHandler(Connection connection, Exception? reason);
public delegate Task ErrorHandler(Connection? connection, Exception exception);
public delegate Task RejectedHandler(EndPoint? endPoint, string reason);
public delegate Task HeartbeatHandler(Connection connection, TimeSpan? roundTrip);
public delegate Task HeartbeatTimeoutHandler(Connection connection, TimeSpan silence);
public sealed class Events
{
    public event ConnectedHandler? Connected;
    public event MessageHandler? MessageReceived;
    public event DisconnectedHandler? Disconnected;
    public event ErrorHandler? Error;
    public event RejectedHandler? ConnectionRejected;
    public event HeartbeatHandler? Heartbeat;
    public event HeartbeatTimeoutHandler? HeartbeatTimeout;
    internal Task ConnectedAsync(Connection connection) => RaiseAsync(Connected, handler => handler(connection));
    internal Task MessageAsync(Connection connection, ReadOnlyMemory<byte> message) => RaiseAsync(MessageReceived, handler => handler(connection, message));
    internal Task DisconnectedAsync(Connection connection, Exception? reason) => RaiseAsync(Disconnected, handler => handler(connection, reason));
    internal Task RejectedAsync(EndPoint? endPoint, string reason) => RaiseAsync(ConnectionRejected, handler => handler(endPoint, reason));
    internal Task HeartbeatAsync(Connection connection, TimeSpan? roundTrip) => RaiseAsync(Heartbeat, handler => handler(connection, roundTrip));
    internal Task HeartbeatTimeoutAsync(Connection connection, TimeSpan silence) => RaiseAsync(HeartbeatTimeout, handler => handler(connection, silence));
    internal async Task<bool> GuardAsync(Func<Task> action, Connection? connection, Action<string, Exception?> log)
    {
        try
        {
            await action();
            return true;
        }
        catch (Exception ex)
        {
            log("Event handler failed.", ex);
            await ErrorAsync(connection, ex, log);
            return false;
        }
    }

    internal async Task ErrorAsync(Connection? connection, Exception exception, Action<string, Exception?> log)
    {
        try { await RaiseAsync(Error, handler => handler(connection, exception)); }
        catch (Exception ex) { log("Error handler failed.", ex); }
    }

    internal static async Task RaiseAsync<T>(T? handlers, Func<T, Task> invoke) where T : Delegate
    {
        foreach (T handler in Delegate.EnumerateInvocationList(handlers)) await invoke(handler);
    }
}