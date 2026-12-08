using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
namespace Network;

public sealed class Server : IAsyncDisposable
{
    private readonly ConcurrentDictionary<Guid, Connection> sessions = new();
    private readonly ConcurrentDictionary<Guid, Connection> connections = new();
    private TcpListener? listener;
    private CancellationTokenSource? stopping;
    private Task background = Task.CompletedTask;
    public bool Heartbeat { get; set => field = Idle(value); } = true;
    public TimeSpan HeartbeatRate { get; set => field = value >= TimeSpan.FromMilliseconds(100) && value <= TimeSpan.FromHours(1) ? Idle(value) : throw new ArgumentOutOfRangeException(nameof(value)); } = TimeSpan.FromSeconds(5);
    public int MaxPacketSize { get; set => field = value > 0 && value <= Array.MaxLength - 5 ? Idle(value) : throw new ArgumentOutOfRangeException(nameof(value)); } = 1024 * 1024;
    public PacketLength LengthSize { get; set => field = Enum.IsDefined(value) ? Idle(value) : throw new ArgumentOutOfRangeException(nameof(value)); } = PacketLength.Bits32;
    public int MaxConnections { get; set => field = value > 0 ? Idle(value) : throw new ArgumentOutOfRangeException(nameof(value)); } = 20000;
    public int MaxHandlers { get; set => field = value >= 0 ? Idle(value) : throw new ArgumentOutOfRangeException(nameof(value)); } = 100;
    public TimeSpan SendTimeout { get; set => field = value > TimeSpan.Zero && value <= TimeSpan.FromHours(1) ? Idle(value) : throw new ArgumentOutOfRangeException(nameof(value)); } = TimeSpan.FromSeconds(10);
    public Func<EndPoint?, string?>? AcceptCheck { get; set => field = Idle(value); }
    public Action<string, Exception?> Log { get; set => field = Idle(value ?? throw new ArgumentNullException(nameof(value))); } = (message, exception) => Console.Error.WriteLine($"{message} {exception}");
    public Events Events { get; } = new();
    public ICollection<Connection> Connections => connections.Values;
    public int Port => listener?.LocalEndpoint is IPEndPoint endPoint ? endPoint.Port : throw new InvalidOperationException("Server is not running.");
    public bool TryGetConnection(Guid id, out Connection? connection) => connections.TryGetValue(id, out connection);
    public Task SendAsync(Guid id, ReadOnlyMemory<byte> message, CancellationToken token = default) => connections.TryGetValue(id, out Connection? connection) ? connection.SendAsync(message, token) : throw new KeyNotFoundException($"No connection {id}.");
    public Task BroadcastAsync(ReadOnlyMemory<byte> message, CancellationToken token = default) => Task.WhenAll(connections.Values.Select(connection => TrySendAsync(connection, message, token)));
    public void Disconnect(Guid id)
    {
        if (connections.TryGetValue(id, out Connection? connection)) connection.Close();
    }

    public ValueTask DisposeAsync() => new(StopAsync());
    public void Start(IPAddress address, int port)
    {
        ArgumentNullException.ThrowIfNull(address);
        ArgumentOutOfRangeException.ThrowIfLessThan(port, IPEndPoint.MinPort);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(port, IPEndPoint.MaxPort);
        if (listener is not null) throw new InvalidOperationException("Server is already running.");
        TcpListener started = new(address, port);
        started.Start();
        listener = started;
        stopping = new CancellationTokenSource();
        background = Task.WhenAll(AcceptAsync(started, stopping.Token), Heartbeat ? MonitorAsync(stopping.Token) : Task.CompletedTask);
    }

    public async Task StopAsync()
    {
        if (listener is null || stopping is null) return;
        await stopping.CancelAsync();
        await background;
        listener.Stop();
        Connection[] open = [.. sessions.Values];
        foreach (Connection connection in open) connection.Close();
        await Task.WhenAll(open.Select(connection => connection.Completion));
        stopping.Dispose();
        stopping = null;
        listener = null;
    }

    private T Idle<T>(T value) => listener is null ? value : throw new InvalidOperationException("Settings cannot change while the server is running.");
    private async Task AcceptAsync(TcpListener active, CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            try { Accept(await active.AcceptTcpClientAsync(token)); }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { Log("Server stopped accepting.", null); }
            catch (SocketException ex)
            {
                Log("Accept failed.", ex);
                await Events.ErrorAsync(null, ex, Log);
                await Task.Delay(100, CancellationToken.None);
            }
        }
    }

    private async Task MonitorAsync(CancellationToken token)
    {
        using PeriodicTimer timer = new(HeartbeatRate);
        try
        {
            while (await timer.WaitForNextTickAsync(token))
                foreach (Connection connection in connections.Values) connection.CheckHeartbeat(HeartbeatRate * 3);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { Log("Heartbeat monitor stopped.", null); }
    }

    private void Accept(TcpClient tcp)
    {
        Connection connection;
        string? refusal;
        try
        {
            connection = new Connection(tcp, new Settings((int)LengthSize, MaxPacketSize, MaxHandlers, SendTimeout, Log), Events);
            refusal = sessions.Count >= MaxConnections ? "Server is full." : AcceptCheck?.Invoke(connection.RemoteEndPoint);
        }
        catch (Exception ex)
        {
            Log("Could not accept connection.", ex);
            tcp.Dispose();
            _ = Events.ErrorAsync(null, ex, Log);
            return;
        }
        if (refusal is not null)
        {
            _ = Task.Run(() => RejectAsync(tcp, connection, refusal));
            return;
        }
        sessions[connection.Id] = connection;
        connection.Start(() => WelcomeAsync(tcp, connection), () => connections[connection.Id] = connection, () =>
        {
            connections.TryRemove(connection.Id, out _);
            sessions.TryRemove(connection.Id, out _);
        }, null);
    }

    private async Task WelcomeAsync(TcpClient tcp, Connection connection)
    {
        await SendLengthSizeAsync(tcp);
        byte[] accept = new byte[9];
        accept[0] = Heartbeat ? (byte)1 : (byte)0;
        BinaryPrimitives.WriteInt32BigEndian(accept.AsSpan(1), (int)HeartbeatRate.TotalMilliseconds);
        BinaryPrimitives.WriteInt32BigEndian(accept.AsSpan(5), MaxPacketSize);
        await connection.SendPacketAsync(PacketType.Accept, accept);
    }

    private async Task SendLengthSizeAsync(TcpClient tcp)
    {
        using CancellationTokenSource timeout = new(SendTimeout);
        await tcp.GetStream().WriteAsync(new[] { (byte)LengthSize }, timeout.Token);
    }

    private async Task RejectAsync(TcpClient tcp, Connection connection, string reason)
    {
        using TcpClient owned = tcp;
        string text = reason;
        while (Encoding.UTF8.GetByteCount(text) > 255) text = text[..^1];
        try
        {
            await SendLengthSizeAsync(tcp);
            await connection.SendPacketAsync(PacketType.Reject, Encoding.UTF8.GetBytes(text));
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException) { Log("Could not send rejection.", ex); }
        await Events.GuardAsync(() => Events.RejectedAsync(connection.RemoteEndPoint, reason), null, Log);
    }

    private async Task TrySendAsync(Connection connection, ReadOnlyMemory<byte> message, CancellationToken token)
    {
        try { await connection.SendAsync(message, token); }
        catch (IOException ex) { Log($"Broadcast skipped {connection.Id}.", ex); }
    }
}