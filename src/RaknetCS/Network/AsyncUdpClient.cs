using RaknetCS.Protocol.Raknet;

using System.Net.Sockets;
using System.Net;
using System;

namespace RaknetCS.Network
{
    public class AsyncUdpClient
    {
        public UdpClient Socket;

        public delegate void PacketReceivedDelegate(IPEndPoint address, byte[] packet);
        public PacketReceivedDelegate PacketReceived = delegate { };
        private AsyncCallback recv = null;
        private bool _closed = false;

        public AsyncUdpClient()
        {
            Socket = Common.CreateListener(new IPEndPoint(IPAddress.Any, 0));
        }

        public AsyncUdpClient(IPEndPoint address)
        {
            Socket = Common.CreateListener(address);
        }

        public void Send(IPEndPoint address, byte[] packet)
        {
            try
            {
                Socket?.BeginSend(packet, packet.Length, address, (ar) =>
                {
                    if (_closed) return;
                    
                    UdpClient client = (UdpClient)ar.AsyncState;
                    client.EndSend(ar);
                }, Socket);
            } catch {};
        }

        /// <summary>同步发送（ACK/NACK 用，避免异步发送排队导致 ACK 延迟）</summary>
        public void SendSync(IPEndPoint address, byte[] packet)
        {
            try
            {
                Socket?.Send(packet, packet.Length, address);
            }
            catch { }
        }

        public void Run()
        {
            IPEndPoint source = new IPEndPoint(0, 0);
            Socket?.BeginReceive(recv = (ar) =>
            {
                if (_closed) return;

                try
                {
                    Socket = (UdpClient)ar.AsyncState;
                    byte[] receivedData = Socket.EndReceive(ar, ref source);
                    Socket.BeginReceive(recv, Socket);

                    PacketReceived(source, receivedData);
                }
                catch (ObjectDisposedException)
                {
                    // 连接已关闭
                }
                catch (SocketException)
                {
                    // 对端不可达/套接字中断：丢弃这一包，不杀接收循环
                }
                catch (Exception)
                {
                    // 单包处理异常不能冒泡到线程池（会直接崩进程）
                }
            }, Socket);
        }

        public void Stop()
        {
            _closed = true;
            Socket?.Close();
        }
    }

}
