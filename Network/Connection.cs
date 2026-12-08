using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
namespace Network;

public sealed class Connection
{
    private const int ControlLimit = 255;
    private readonly TcpClient tcp;
    private readonly NetworkStream stream;
    private readonly Settings settings;
    private readonly Events events;
    private readonly SemaphoreSlim sendGate = new(1, 1);
    private readonly CancellationTokenSource closed = new();
    private Exception? failure;
    private long lastReceived = Stopwatch.GetTimestamp();
    private int running;
    private int controlPending;
    private volatile bool reading;
    private TimeSpan silence;
    internal Connection(TcpClient tcp, Settings settings, Events events)
    {
        this.tcp = tcp;
        this.settings = settings;
        this.events = events;
        tcp.NoDelay = true;
        stream = tcp.GetStream();
        RemoteEndPoint = tcp.Client.RemoteEndPoint;
    }

    public Guid Id { get; } = Guid.NewGuid();
    public EndPoint? RemoteEndPoint { get; }
    public ConcurrentDictionary<string, object> Items { get; } = new();
    public bool IsOpen => !closed.IsCancellationRequested;
    public int MaxPacketSize => settings.LengthSize == 4 ? settings.MaxPacketSize : Math.Min(settings.MaxPacketSize, (1 << (settings.LengthSize * 8)) - 1);
    internal Task Completion { get; private set; } = Task.CompletedTask;
    public void Close() => closed.Cancel();
    public Task SendAsync(ReadOnlyMemory<byte> message, CancellationToken token = default) => message.Length <= MaxPacketSize ? SendPacketAsync(PacketType.Message, message, token) : throw new ArgumentOutOfRangeException(nameof(message), $"Packet is {message.Length} bytes, limit is {MaxPacketSize}.");
    internal void Start(Func<Task> handshake, Action onReady, Action onClosed, TimeSpan? pingRate) => Completion = Task.Run(() => RunAsync(handshake, onReady, onClosed, pingRate));
    internal void CheckHeartbeat(TimeSpan timeout)
    {
        TimeSpan elapsed = Stopwatch.GetElapsedTime(Interlocked.Read(ref lastReceived));
        if (!reading || !IsOpen || elapsed <= timeout) return;
        silence = elapsed;
        Fail(new TimeoutException("Heartbeat timed out."));
    }

    internal async Task SendPacketAsync(PacketType type, ReadOnlyMemory<byte> payload, CancellationToken token = default)
    {
        int size = settings.LengthSize;
        byte[] frame = new byte[size + 1 + payload.Length];
        if (size == 1) frame[0] = checked((byte)payload.Length);
        else if (size == 2) BinaryPrimitives.WriteUInt16BigEndian(frame, checked((ushort)payload.Length));
        else BinaryPrimitives.WriteUInt32BigEndian(frame, (uint)payload.Length);
        frame[size] = (byte)type;
        payload.CopyTo(frame.AsMemory(size + 1));
        await sendGate.WaitAsync(token);
        try
        {
            if (!IsOpen) throw new IOException($"Connection {Id} is closed.");
            using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(closed.Token);
            timeout.CancelAfter(settings.SendTimeout);
            await stream.WriteAsync(frame, timeout.Token);
        }
        catch (Exception ex) when (ex is OperationCanceledException or ObjectDisposedException or IOException)
        {
            IOException error = new($"Send to {Id} failed.", ex);
            Fail(error);
            throw error;
        }
        finally { sendGate.Release(); }
    }

    internal async Task<(PacketType Type, byte[] Payload)?> ReadPacketAsync(CancellationToken token)
    {
        byte[] header = new byte[settings.LengthSize + 1];
        if (!await FillAsync(header, token)) return null;
        long length = settings.LengthSize == 1 ? header[0] : settings.LengthSize == 2 ? BinaryPrimitives.ReadUInt16BigEndian(header) : BinaryPrimitives.ReadUInt32BigEndian(header);
        PacketType type = (PacketType)header[^1];
        if (!Enum.IsDefined(type) || length > (type == PacketType.Message ? MaxPacketSize : ControlLimit)) throw new InvalidDataException($"Invalid packet: type {type}, length {length}.");
        byte[] payload = new byte[length];
        return await FillAsync(payload, token) || length == 0 ? (type, payload) : throw new EndOfStreamException();
    }

    private async Task<bool> FillAsync(Memory<byte> buffer, CancellationToken token)
    {
        int total = 0;
        while (total < buffer.Length)
        {
            int read = await stream.ReadAsync(buffer[total..], token);
            if (read == 0) return total == 0 ? false : throw new EndOfStreamException("Connection ended inside a packet.");
            total += read;
            Interlocked.Exchange(ref lastReceived, Stopwatch.GetTimestamp());
        }
        return total > 0;
    }

    private async Task RunAsync(Func<Task> handshake, Action onReady, Action onClosed, TimeSpan? pingRate)
    {
        Task<bool>? connected = null;
        Task pinging = Task.CompletedTask;
        try
        {
            await handshake();
            onReady();
            Interlocked.Exchange(ref lastReceived, Stopwatch.GetTimestamp());
            reading = true;
            if (pingRate is TimeSpan rate) pinging = PingAsync(rate);
            connected = Task.Run(() => events.GuardAsync(() => events.ConnectedAsync(this), this, settings.Log));
            while (IsOpen && await ReadPacketAsync(closed.Token) is (PacketType type, byte[] payload)) Handle(type, payload, connected, pingRate is not null);
        }
        catch (OperationCanceledException) when (!IsOpen) { settings.Log($"Connection {Id} closed.", null); }
        catch (Exception ex) when (ex is IOException or InvalidDataException or ObjectDisposedException)
        {
            settings.Log($"Connection {Id} failed.", ex);
            Fail(ex);
        }
        finally
        {
            Close();
            tcp.Dispose();
            onClosed();
            await pinging;
            if (connected is not null) await connected;
            if (failure is TimeoutException) await events.GuardAsync(() => events.HeartbeatTimeoutAsync(this, silence), this, settings.Log);
            else if (failure is not null) await events.ErrorAsync(this, failure, settings.Log);
            if (connected is not null) await events.GuardAsync(() => events.DisconnectedAsync(this, failure), this, settings.Log);
        }
    }

    private void Handle(PacketType type, byte[] payload, Task<bool> connected, bool isClient)
    {
        if (type == PacketType.Message) Dispatch(payload, connected);
        else if (payload.Length == sizeof(long) && type == (isClient ? PacketType.Pong : PacketType.Ping))
        {
            if (!isClient) SendControl(PacketType.Pong, payload);
            TimeSpan? roundTrip = isClient ? Stopwatch.GetElapsedTime(BinaryPrimitives.ReadInt64BigEndian(payload)) : null;
            _ = Task.Run(() => events.GuardAsync(() => events.HeartbeatAsync(this, roundTrip), this, settings.Log));
        }
        else throw new InvalidDataException($"Unexpected {type} packet.");
    }

    private void Dispatch(byte[] payload, Task<bool> connected)
    {
        if (Interlocked.Increment(ref running) > settings.MaxHandlers && settings.MaxHandlers > 0)
        {
            Interlocked.Decrement(ref running);
            Fail(new InvalidOperationException("Handler limit reached."));
            return;
        }
        _ = Task.Run(async () =>
        {
            if (await connected) await events.GuardAsync(() => events.MessageAsync(this, payload), this, settings.Log);
            Interlocked.Decrement(ref running);
        });
    }

    private async Task PingAsync(TimeSpan rate)
    {
        using PeriodicTimer timer = new(rate);
        try
        {
            while (await timer.WaitForNextTickAsync(closed.Token))
            {
                CheckHeartbeat(rate * 3);
                byte[] stamp = new byte[sizeof(long)];
                BinaryPrimitives.WriteInt64BigEndian(stamp, Stopwatch.GetTimestamp());
                SendControl(PacketType.Ping, stamp);
            }
        }
        catch (OperationCanceledException) when (!IsOpen) { settings.Log($"Heartbeat stopped for {Id}.", null); }
    }

    private void SendControl(PacketType type, byte[] payload)
    {
        if (!IsOpen || Interlocked.Exchange(ref controlPending, 1) == 1) return;
        _ = Task.Run(async () =>
        {
            try { await SendPacketAsync(type, payload); }
            catch (IOException ex) { settings.Log($"{type} to {Id} failed.", ex); }
            finally { Volatile.Write(ref controlPending, 0); }
        });
    }

    private void Fail(Exception exception)
    {
        if (!IsOpen) return;
        Interlocked.CompareExchange(ref failure, exception, null);
        Close();
    }
}