namespace Network;

public delegate Task ClientConnectedHandler();
public delegate Task ClientMessageHandler(ReadOnlyMemory<byte> message);
public delegate Task ClientDisconnectedHandler(Exception? reason);
public delegate Task ClientErrorHandler(Exception exception);
public delegate Task ClientHeartbeatHandler(TimeSpan? roundTrip);
public delegate Task ClientHeartbeatTimeoutHandler(TimeSpan silence);
public sealed class ClientEvents
{
    internal ClientEvents(Events source)
    {
        source.Connected += _ => Events.RaiseAsync(Connected, handler => handler());
        source.MessageReceived += (_, message) => Events.RaiseAsync(MessageReceived, handler => handler(message));
        source.Disconnected += (_, reason) => Events.RaiseAsync(Disconnected, handler => handler(reason));
        source.Error += (_, exception) => Events.RaiseAsync(Error, handler => handler(exception));
        source.ConnectionRejected += (endPoint, reason) => Events.RaiseAsync(ConnectionRejected, handler => handler(endPoint, reason));
        source.Heartbeat += (_, roundTrip) => Events.RaiseAsync(Heartbeat, handler => handler(roundTrip));
        source.HeartbeatTimeout += (_, silence) => Events.RaiseAsync(HeartbeatTimeout, handler => handler(silence));
    }

    public event ClientConnectedHandler? Connected;
    public event ClientMessageHandler? MessageReceived;
    public event ClientDisconnectedHandler? Disconnected;
    public event ClientErrorHandler? Error;
    public event RejectedHandler? ConnectionRejected;
    public event ClientHeartbeatHandler? Heartbeat;
    public event ClientHeartbeatTimeoutHandler? HeartbeatTimeout;
}