using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Text;
namespace Network;

public sealed class Client : IAsyncDisposable
{
    private readonly Events source = new();
    private int connecting;
    public Client() => Events = new ClientEvents(source);
    public Connection? Connection { get; private set; }
    public int MaxPacketSize { get; set => field = value > 0 && value <= Array.MaxLength - 5 ? value : throw new ArgumentOutOfRangeException(nameof(value)); } = 16 * 1024 * 1024;
    public int MaxHandlers { get; set => field = value >= 0 ? value : throw new ArgumentOutOfRangeException(nameof(value)); } = 100;
    public TimeSpan SendTimeout { get; set => field = value > TimeSpan.Zero && value <= TimeSpan.FromHours(1) ? value : throw new ArgumentOutOfRangeException(nameof(value)); } = TimeSpan.FromSeconds(10);
    public TimeSpan ConnectTimeout { get; set => field = value > TimeSpan.Zero && value <= TimeSpan.FromHours(1) ? value : throw new ArgumentOutOfRangeException(nameof(value)); } = TimeSpan.FromSeconds(10);
    public Action<string, Exception?> Log { get; set => field = value ?? throw new ArgumentNullException(nameof(value)); } = (message, exception) => Console.Error.WriteLine($"{message} {exception}");
    public ClientEvents Events { get; }
    public bool IsConnected => Connection is { IsOpen: true };
    public Task SendAsync(ReadOnlyMemory<byte> message, CancellationToken token = default) => Connection is { IsOpen: true } open ? open.SendAsync(message, token) : throw new InvalidOperationException("Client is not connected.");
    public ValueTask DisposeAsync() => new(DisconnectAsync());
    public async Task DisconnectAsync()
    {
        Connection?.Close();
        await (Connection?.Completion ?? Task.CompletedTask);
    }

    public async Task<bool> ConnectAsync(string host, int port, CancellationToken token = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(host);
        ArgumentOutOfRangeException.ThrowIfLessThan(port, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(port, IPEndPoint.MaxPort);
        if (Interlocked.Exchange(ref connecting, 1) == 1) throw new InvalidOperationException("A connect is already in progress.");
        TcpClient tcp = new();
        bool owned = true;
        using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(ConnectTimeout);
        try
        {
            if (IsConnected) throw new InvalidOperationException("Client is already connected.");
            await tcp.ConnectAsync(host, port, timeout.Token);
            byte[] size = new byte[1];
            await tcp.GetStream().ReadExactlyAsync(size, timeout.Token);
            PacketLength length = Enum.IsDefined((PacketLength)size[0]) ? (PacketLength)size[0] : throw new InvalidDataException($"Invalid length size {size[0]}.");
            Connection pending = new(tcp, new Settings((int)length, MaxPacketSize, MaxHandlers, SendTimeout, Log), source);
            (PacketType type, byte[] payload) = await pending.ReadPacketAsync(timeout.Token) ?? throw new EndOfStreamException("Server closed during connect.");
            if (type == PacketType.Reject)
            {
                await source.GuardAsync(() => source.RejectedAsync(pending.RemoteEndPoint, Encoding.UTF8.GetString(payload)), null, Log);
                return false;
            }
            if (type != PacketType.Accept || payload.Length != 9 || payload[0] > 1) throw new InvalidDataException("Invalid accept packet.");
            int rate = BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(1));
            int max = BinaryPrimitives.ReadInt32BigEndian(payload.AsSpan(5));
            if (rate < 100 || rate > 3600000 || max <= 0) throw new InvalidDataException("Invalid server settings.");
            Connection = new Connection(tcp, new Settings((int)length, Math.Min(max, MaxPacketSize), MaxHandlers, SendTimeout, Log), source);
            owned = false;
            Connection.Start(() => Task.CompletedTask, () => { }, () => { }, payload[0] == 1 ? TimeSpan.FromMilliseconds(rate) : null);
            return true;
        }
        catch (Exception ex) when (ex is IOException or SocketException or InvalidDataException or OperationCanceledException)
        {
            Exception error = ex is OperationCanceledException && !token.IsCancellationRequested ? new TimeoutException("Connect timed out.", ex) : ex;
            Log($"Connect to {host}:{port} failed.", error);
            await source.ErrorAsync(null, error, Log);
            if (ReferenceEquals(error, ex)) throw;
            throw error;
        }
        finally
        {
            if (owned) tcp.Dispose();
            Volatile.Write(ref connecting, 0);
        }
    }
}