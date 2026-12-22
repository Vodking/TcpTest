using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace TcpTest
{
    internal class ChatServer
    {
        public const int DefaultPort = 5001;
        public static readonly TimeSpan IdleTimeout = TimeSpan.FromMinutes(2);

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
                    string? rawName = await ReadWithTimeoutAsync(stream, ct);
                    string name = rawName?.Trim() ?? "";
                    if (name.Length == 0)
                        return;

                    if (clients.Values.Any(p => string.Equals(p.Name, name, StringComparison.Ordinal)))
                    {
                        await FrameIO.WriteFrameAsync(stream, $"Ошибка: имя '{name}' уже занято.", ct);
                        Console.WriteLine($"[!] Отклонён дубль имени '{name}'");
                        return;
                    }

                    me = new Participant(name, stream);
                    clients[id] = me;

                    Console.WriteLine($"[+] {name} вошёл в чат");
                    await BroadcastAsync(clients, $"* {name} вошёл в чат", excludeId: id, ct);

                    while (!ct.IsCancellationRequested)
                    {
                        string? text = await ReadWithTimeoutAsync(stream, ct);
                        if (text is null)
                            break;

                        if (text.Length == 0)
                            continue;

                        if (text.StartsWith("/list", StringComparison.Ordinal))
                        {
                            await SendListAsync(me, clients, ct);
                        }
                        else if (text.StartsWith("/w ", StringComparison.Ordinal))
                        {
                            await HandlePrivateMessageAsync(me, text, clients, ct);
                        }
                        else
                        {
                            await BroadcastAsync(clients, $"{name}: {text}", excludeId: id, ct);
                        }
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

        private static async Task<string?> ReadWithTimeoutAsync(NetworkStream stream, CancellationToken ct)
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
            linked.CancelAfter(IdleTimeout);
            try
            {
                return await FrameIO.ReadFrameAsync(stream, linked.Token);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new TimeoutException("Клиент бездействует слишком долго.");
            }
        }

        private static async Task SendListAsync(
            Participant requester,
            ConcurrentDictionary<Guid, Participant> clients,
            CancellationToken ct)
        {
            string list = string.Join(", ", clients.Values.Select(p => p.Name).OrderBy(n => n));
            string response = $"Участники ({clients.Count}): {list}";

            await requester.WriteLock.WaitAsync(ct);
            try
            {
                await FrameIO.WriteFrameAsync(requester.Stream, response, ct);
            }
            catch (Exception ex) when (ex is IOException or SocketException or ObjectDisposedException)
            {
            }
            finally
            {
                requester.WriteLock.Release();
            }
        }

        private static async Task HandlePrivateMessageAsync(
            Participant sender,
            string text,
            ConcurrentDictionary<Guid, Participant> clients,
            CancellationToken ct)
        {
            // Формат: "/w Имя текст"
            string body = text.Substring(3); // после "/w "
            int spaceIdx = body.IndexOf(' ');
            if (spaceIdx <= 0 || spaceIdx == body.Length - 1)
            {
                await SendToParticipantAsync(sender, "Ошибка: формат команды /w Имя текст", ct);
                return;
            }

            string targetName = body.Substring(0, spaceIdx).Trim();
            string message = body.Substring(spaceIdx + 1);

            if (string.Equals(targetName, sender.Name, StringComparison.Ordinal))
            {
                await SendToParticipantAsync(sender, "Ошибка: нельзя отправить личное сообщение самому себе.", ct);
                return;
            }

            Participant? target = clients.Values.FirstOrDefault(
                p => string.Equals(p.Name, targetName, StringComparison.Ordinal));

            if (target is null)
            {
                await SendToParticipantAsync(sender, $"Ошибка: участник '{targetName}' не найден.", ct);
                return;
            }

            string privateMsg = $"[личное от {sender.Name}]: {message}";
            await SendToParticipantAsync(target, privateMsg, ct);
            await SendToParticipantAsync(sender, $"[личное для {target.Name}]: {message}", ct);
        }

        private static async Task SendToParticipantAsync(
            Participant target,
            string message,
            CancellationToken ct)
        {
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