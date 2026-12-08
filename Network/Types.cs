namespace Network;

public enum PacketLength { Bits8 = 1, Bits16 = 2, Bits32 = 4 }
internal enum PacketType : byte { Message, Ping, Pong, Accept, Reject }
internal sealed record Settings(int LengthSize, int MaxPacketSize, int MaxHandlers, TimeSpan SendTimeout, Action<string, Exception?> Log);