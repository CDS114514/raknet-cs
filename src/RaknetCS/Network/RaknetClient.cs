using System;
using System.Net.Sockets;
using System.Net;
using RaknetCS.Protocol;
using System.Threading;
using RaknetCS.Protocol.Raknet;
using RaknetCS.Protocol.Packets;

namespace RaknetCS.Network
{
    public class RaknetClient
    {
        public AsyncUdpClient Socket { get; private set; }
        public RaknetSession Session { get; private set; }
        private ulong guid;
        private readonly byte rak_version; // RakNet 协议版本（可自由指定；默认 0x8 网易）

        public delegate void SessionEstablishedDelegate(RaknetSession session);
        public SessionEstablishedDelegate SessionEstablished = delegate { };

        /// <summary>
        /// 创建 RakNet 客户端。
        /// </summary>
        /// <param name="rakVersion">RakNet 协议版本号（OpenConnectionRequest1 的 protocol_version）。
        /// 默认 0x8（网易国服）；Bedrock 原版为 0xB（11），可通过此参数指定。</param>
        public RaknetClient(byte rakVersion = 0x8)
        {
            Socket = new AsyncUdpClient();
            Socket.PacketReceived += OnPacketReceived;
            guid = (ulong)(new Random().NextDouble() * ulong.MaxValue);
            rak_version = rakVersion;
        }

        private void OnPacketReceived(IPEndPoint peer_addr, byte[] data)
        {
            switch ((PacketID)data[0]) {
                case PacketID.OpenConnectionReply1:
                    HandleOpenConnectionReply1(peer_addr, data);
                    break;
                case PacketID.OpenConnectionReply2:
                    HandleOpenConnectionReply2(peer_addr, data);
                    break;
                case PacketID.IncompatibleProtocolVersion:
                    throw new RaknetError("NotSupportVersion");
                default: {
                    if (Session == null) break;

                    lock (Session)
                    {
                        Session.HandleFrameSet(peer_addr, data);
                    }

                    break;
                }
            }
        }

        private void HandleOpenConnectionReply1(IPEndPoint peer_addr, byte[] data)
        {
            OpenConnectionReply1 reply1Packet = new OpenConnectionReply1(data);
            reply1Packet.Deserialize();
            OpenConnectionRequest2 request2packet = new OpenConnectionRequest2(true, reply1Packet.use_encryption != 0, reply1Packet.cookie, false, peer_addr, reply1Packet.mtu_size, guid);
            byte[] request2Buf = request2packet.Serialize();
            Socket.Send(peer_addr, request2Buf);
        }

        private void HandleOpenConnectionReply2(IPEndPoint peer_addr, byte[] data)
        {
            OpenConnectionReply2 reply2Packet = new OpenConnectionReply2(data);
            reply2Packet.Deserialize();

            Session = new RaknetSession(Socket, peer_addr, guid, rak_version, new RecvQ(), new SendQ(reply2Packet.mtu));
            bool establishedFired = false;
            // 等 ConnectionRequest -> ConnectionRequestAccepted -> NewIncomingConnection 握手完成后才视为已连接，
            // 避免在对端尚未建立会话时就发送业务数据导致首包被丢弃
            Session.HandshakeCompleted = () =>
            {
                if (!establishedFired)
                {
                    establishedFired = true;
                    SessionEstablished(Session);
                }
            };
            Session.HandleConnect();
        }

        public void Send(IPEndPoint peer_addr, byte[] packet)
        {
            Socket.Send(peer_addr, packet);
        }

        public void Subscribe<T>(Action<T> action) where T : Packet
        {
            if(Session == null) throw new Exception("Session not yet connected, cannot subscribe before a session is established...");

            Session.Subscribe(action);
        }

        public void BeginConnection(IPEndPoint address)
        {
            OpenConnectionRequest1 request1Packet = new OpenConnectionRequest1(true, rak_version, Common.RAKNET_CLIENT_MTU);
            byte[] request1Buf = request1Packet.Serialize();
            Send(address, request1Buf);
            Socket.Run();
        }

        public void EndConnection()
        {
            Socket.Stop();
        }
    }
}
