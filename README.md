# Network

A small, event-based TCP library for .NET 10. It has a `Server` that manages many connections and a `Client` that manages one. Messages are raw bytes, so your program decides what they mean.

> **Security:** TLS is off by default. Enable it before sending passwords, tokens or personal data over an untrusted network.

## Features

- Whole-message delivery over TCP using a length prefix
- Fire-and-forget message handlers
- Heartbeats with timeout detection (on by default)
- Optional TLS
- Connection rejection with a reason
- Configurable packet size and length field
- No NuGet dependencies

## Installation

Clone the repository and add a project reference:

```bash
dotnet add YourApp.csproj reference path/to/Network/Network.csproj
```

## Quick start

### Server

```csharp
using System.Net;
using Network;

await using Server server = new();
server.Events.MessageReceived += (connection, message) => connection.SendAsync(message);
server.Start(IPAddress.Any, 5000);
Console.ReadLine();
```

### Client

```csharp
using System.Text;
using Network;

await using Client client = new();
client.Events.MessageReceived += message =>
{
    Console.WriteLine(Encoding.UTF8.GetString(message.Span));
    return Task.CompletedTask;
};
if (await client.ConnectAsync("127.0.0.1", 5000)) await client.SendAsync(Encoding.UTF8.GetBytes("Hello"));
Console.ReadLine();
```

Register event handlers before calling `Start` or `ConnectAsync`.

## TLS

```csharp
using System.Security.Cryptography.X509Certificates;

X509Certificate2 certificate = X509CertificateLoader.LoadPkcs12FromFile("server.pfx", password);
server.Certificate = () => certificate;
client.Tls = true;
await client.ConnectAsync("game.example.com", 5000);
```

Set these before `Start` and `ConnectAsync`. The server is encrypted when `Certificate` is set. The function is called for each new connection, so it can return a renewed certificate without a restart.

| Client setting | Default | Description |
|---|---|---|
| `Tls` | `false` | Encrypt the connection |
| `TargetHost` | The `host` you connect to | Name the certificate must match |
| `PinnedCertificate` | `null` | Accept only this exact certificate, replacing normal validation (including expiry and name checks) |

Both sides must agree: a TLS client cannot connect to a plain server, or the reverse. Client certificates are not supported.

## Server

| Setting | Default | Description |
|---|---|---|
| `Heartbeat` | `true` | Enables heartbeats and timeouts |
| `HeartbeatRate` | 5 seconds | Ping interval (100 ms to 1 hour). Timeout is 3 times this |
| `MaxPacketSize` | 1 MB | Largest message in bytes |
| `LengthSize` | `PacketLength.Bits32` | `Bits8`, `Bits16` or `Bits32`. Smaller sizes also limit message size |
| `MaxConnections` | 20000 | Further connections are rejected |
| `MaxHandlers` | 100 | Running message handlers per connection before it is closed. 0 disables |
| `SendTimeout` | 10 seconds | A send that takes longer closes the connection |
| `AcceptCheck` | `null` | Return a reason to reject an endpoint, or `null` to accept |
| `Log` | Console error | `Action<string, Exception?>` |

Settings cannot change while the server is running.

Members: `Start`, `StopAsync`, `SendAsync(id, message)`, `BroadcastAsync`, `Disconnect(id)`, `TryGetConnection`, `Connections`, `Port`, `Events`.

## Client

| Setting | Default | Description |
|---|---|---|
| `MaxPacketSize` | 16 MB | Safety ceiling. The lower of this and the server's limit applies |
| `MaxHandlers` | 100 | Running message handlers before disconnecting. 0 disables |
| `SendTimeout` | 10 seconds | A send that takes longer closes the connection |
| `ConnectTimeout` | 10 seconds | Time allowed to connect and be accepted |
| `Log` | Console error | `Action<string, Exception?>` |

The server tells the client the length size, heartbeat settings and packet limit.

Members: `ConnectAsync`, `SendAsync`, `DisconnectAsync`, `IsConnected`, `Connection`, `Events`.

`ConnectAsync` returns `false` if the server rejects the client, and throws if the connection fails.

## Connection

Each connection has `Id`, `RemoteEndPoint`, `Items` (your own per-connection data), `IsOpen`, `MaxPacketSize`, `SendAsync` and `Close`.

An `Id` is generated locally, so the client and server have different IDs for the same link.

## Events

| Event | Server arguments | Client arguments |
|---|---|---|
| `Connected` | `connection` | none |
| `MessageReceived` | `connection, message` | `message` |
| `Disconnected` | `connection, reason` | `reason` |
| `Error` | `connection?, exception` | `exception` |
| `ConnectionRejected` | `endPoint, reason` | `endPoint, reason` |
| `Heartbeat` | `connection, roundTrip` (always `null`) | `roundTrip` |
| `HeartbeatTimeout` | `connection, silence` | `silence` |

All handlers return a `Task`.

## Behavior to know about

- Message handlers run concurrently. Messages arrive whole, but handlers may start or finish out of order.
- An exception in an event handler raises `Error`. The connection stays open.
- `Disconnected` can fire while message handlers are still running.
- Do not await `StopAsync` or `DisconnectAsync` inside `Connected`, `Disconnected`, `Error` or `HeartbeatTimeout`, as this can deadlock. Use `connection.Close()` (client: `client.Connection?.Close()`).
- `SendAsync` throws `ArgumentOutOfRangeException` for oversized messages and `IOException` when sending fails. `Client.SendAsync` throws `InvalidOperationException` when not connected.

## Wire protocol

All numbers are big-endian. On connect (after the TLS handshake, if enabled), the server sends one byte giving the length field size in bytes (1, 2 or 4). Every packet after that is:

| Length (1, 2 or 4 bytes) | Type (1 byte) | Payload |
|---|---|---|

Length counts only the payload.

| Type | Meaning | Payload |
|---|---|---|
| 0 | Message | Your bytes |
| 1 | Ping | 8 bytes |
| 2 | Pong | The 8 bytes from the ping |
| 3 | Accept | Heartbeat flag (1), rate in ms (4), max packet size (4) |
| 4 | Reject | UTF-8 reason, up to 255 bytes |

## Not yet supported

- Client certificates
- Automatic reconnect
- Ordered message handling
- UDP
- A limit on bytes waiting to be sent per connection
- Limits on heartbeat event tasks and rejection tasks
