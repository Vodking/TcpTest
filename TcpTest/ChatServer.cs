using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace TcpTest
{
    internal class ChatServer
    {
        public const int DefaultPort = 5001;

        private sealed class Participant(string name, NetworkStream stream)
        {
            public string Name { get; } = name;
            public NetworkStream Stream { get; } = stream;
            public SemaphoreSlim WriteLock { get; } = new(1, 1);
        }

        public static async Task Server(int port = DefaultPort, CancellationToken ct = default)
        {
            var listener = new TcpListener(IPAddress.Any, port);
            listener.Start();

            var clients = new ConcurrentDictionary<Guid, Participant>();
            Console.WriteLine($"Chat-сервер слушает TCP {port}.");

            try
            {
                while (!ct.IsCancellationRequested)
                {
                    TcpClient tcp;
                    try
                    {
                        tcp = await listener.AcceptTcpClientAsync(ct);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }

                    _ = HandleClientAsync(tcp, clients, ct);
                }
            }
            finally
            {
                listener.Stop();
            }
        }

        private static async Task HandleClientAsync(
            TcpClient tcp,
            ConcurrentDictionary<Guid, Participant> clients,
            CancellationToken ct)
        {
            Guid id = Guid.NewGuid();
            Participant? me = null;

            try
            {
                using (tcp)
                await using (NetworkStream stream = tcp.GetStream())
                {
                    string? rawName = await FrameIO.ReadFrameAsync(stream, ct);
                    string name = rawName?.Trim() ?? "";
                    if (name.Length == 0)
                        return;

                    me = new Participant(name, stream);
                    clients[id] = me;

                    Console.WriteLine($"[+] {name} вошёл в чат");
                    await BroadcastAsync(clients, $"* {name} вошёл в чат", excludeId: id, ct);

                    while (!ct.IsCancellationRequested)
                    {
                        string? text = await FrameIO.ReadFrameAsync(stream, ct);
                        if (text is null)
                            break;

                        await BroadcastAsync(clients, $"{name}: {text}", excludeId: id, ct);
                    }
                }
            }
            catch (Exception ex) when (ex is IOException or SocketException or InvalidDataException or OperationCanceledException)
            {
            }
            finally
            {
                if (me is not null && clients.TryRemove(id, out _))
                {
                    Console.WriteLine($"[-] {me.Name} вышел из чата");
                    await BroadcastAsync(clients, $"* {me.Name} вышел из чата", excludeId: id, CancellationToken.None);
                }
            }
        }

        private static async Task BroadcastAsync(
            ConcurrentDictionary<Guid, Participant> clients,
            string message,
            Guid excludeId,
            CancellationToken ct)
        {
            foreach (var (id, target) in clients)
            {
                if (id == excludeId)
                    continue;

                await target.WriteLock.WaitAsync(ct);
                try
                {
                    await FrameIO.WriteFrameAsync(target.Stream, message, ct);
                }
                catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException)
                {
                }
                finally
                {
                    target.WriteLock.Release();
                }
            }
        }
    }
}
